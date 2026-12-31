"""CostManager 测试（CFAP-03 §9 / CFAP-05 §7.3）。

覆盖：模型用量记录、成本计算（默认每百万 token / 显式 pricing_unit / 价格缺失记
unknown）、Cost Ledger 幂等落账、执行/任务成本查询与刷新、历史成本对账（缺失/
孤儿/未知定价）、多维度报表（单任务/单执行/单模型/单 Agent/日/周/月）、
成本异常告警、EventWorker 用量事件自动落账集成。
全部使用本地 PostgreSQL 测试事务与内存 fake，不联网。
"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.cost_manager import CostManager
from cfap.errors import NotFoundError, ValidationError
from cfap.event_worker import EventWorker
from cfap.repo import cost as cost_repo
from cfap.repo import executions as executions_repo
from cfap.repo import models as models_repo
from cfap.repo import tasks as tasks_repo


class CostManagerTestBase(CfapDBTestCase):
    def setUp(self):
        super().setUp()
        self._saved_env = {}
        for key in list(os.environ):
            if key.startswith(("CFAP_COST_ALERT", "CFAP_APPROVAL_TIMEOUT")):
                self._saved_env[key] = os.environ.pop(key)
        self.addCleanup(lambda: os.environ.update(self._saved_env))

    def _task_execution(self, **task_overrides):
        task = self.create_queued_task(**task_overrides)
        execution = self.executions.create_execution(task.id)
        return task, execution

    def _priceless_model(self):
        return self.conn.execute(
            "INSERT INTO models (name, provider, model_name, enabled) "
            "VALUES (%s, 'test-provider', 'no-price', TRUE) RETURNING id",
            (f"no-price-model-{uuid.uuid4().hex[:8]}",),
        ).fetchone()["id"]

    def _record(self, execution, *, input_tokens=0, output_tokens=0, **extra):
        payload = {
            "execution_id": execution.id,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "usage_source": "runtime_reported",
        }
        payload.update(extra)
        return CostManager(self.conn).record_usage(payload)

    def _ledger(self, task_id=None, execution_id=None):
        return cost_repo.list_cost_entries(
            self.conn, task_id=task_id, execution_id=execution_id, limit=100000
        )


class CostCalculationTests(CostManagerTestBase):
    def test_calculate_cost_uses_per_million_prices(self):
        manager = CostManager(self.conn)
        cost = manager.calculate_cost(
            {
                "model_id": self.model_id,
                "input_tokens": 1_000_000,
                "output_tokens": 500_000,
            }
        )
        self.assertTrue(cost["known"])
        self.assertEqual(cost["reason"], "ok")
        self.assertEqual(cost["input_cost"], "0.010000000000")
        self.assertEqual(cost["output_cost"], "0.010000000000")
        self.assertEqual(cost["amount"], "0.020000000000")
        self.assertEqual(cost["pricing_version"], "v1")
        self.assertEqual(cost["currency"], "USD")
        self.assertEqual(cost["pricing_unit"], "per_1m_tokens")

    def test_calculate_cost_honours_explicit_pricing_unit(self):
        models_repo.update_model_config(
            self.conn,
            self.model_id,
            {"pricing_unit": "per_1k_tokens", "pricing_version": "v9"},
            actor="test",
            reason="unit",
        )
        cost = CostManager(self.conn).calculate_cost(
            {"model_id": self.model_id, "input_tokens": 1000, "output_tokens": 0}
        )
        self.assertEqual(cost["pricing_unit"], "per_1k_tokens")
        self.assertEqual(cost["pricing_version"], "v9")
        self.assertEqual(cost["amount"], "0.010000000000")

    def test_calculate_cost_unknown_when_prices_missing(self):
        model_id = self._priceless_model()
        cost = CostManager(self.conn).calculate_cost(
            {"model_id": model_id, "input_tokens": 100, "output_tokens": 10}
        )
        self.assertFalse(cost["known"])
        self.assertIsNone(cost["amount"])
        self.assertEqual(cost["reason"], "pricing_missing")

    def test_calculate_cost_unknown_when_only_needed_price_missing(self):
        model_id = self.conn.execute(
            "INSERT INTO models (name, input_price, output_price, enabled) "
            "VALUES (%s, NULL, 0.02, TRUE) RETURNING id",
            (f"half-price-model-{uuid.uuid4().hex[:8]}",),
        ).fetchone()["id"]
        manager = CostManager(self.conn)
        unknown = manager.calculate_cost(
            {"model_id": model_id, "input_tokens": 10, "output_tokens": 0}
        )
        self.assertFalse(unknown["known"])
        self.assertEqual(unknown["reason"], "input_price_missing")
        known = manager.calculate_cost(
            {"model_id": model_id, "input_tokens": 0, "output_tokens": 1_000_000}
        )
        self.assertTrue(known["known"])
        self.assertEqual(known["amount"], "0.020000000000")

    def test_pricing_override_and_version(self):
        manager = CostManager(
            self.conn,
            pricing={
                "version": "p9",
                "models": {
                    str(self.model_id): {
                        "input_price": "1",
                        "output_price": "2",
                        "currency": "CNY",
                    }
                },
            },
        )
        cost = manager.calculate_cost(
            {"model_id": self.model_id, "input_tokens": 1_000_000, "output_tokens": 0}
        )
        self.assertEqual(cost["amount"], "1.000000000000")
        self.assertEqual(cost["pricing_version"], "p9")
        self.assertEqual(cost["currency"], "CNY")

    def test_zero_tokens_cost_is_zero_and_known(self):
        cost = CostManager(self.conn).calculate_cost(
            {"model_id": self.model_id, "input_tokens": 0, "output_tokens": 0}
        )
        self.assertTrue(cost["known"])
        self.assertEqual(cost["amount"], "0.000000000000")

    def test_negative_tokens_rejected(self):
        manager = CostManager(self.conn)
        with self.assertRaises(ValidationError):
            manager.calculate_cost(
                {"model_id": self.model_id, "input_tokens": -1, "output_tokens": 0}
            )
        with self.assertRaises(ValidationError):
            manager.calculate_cost("bad-usage")


class UsageAndLedgerTests(CostManagerTestBase):
    def test_record_usage_inserts_usage_and_writes_ledger(self):
        task, execution = self._task_execution()
        usage = self._record(
            execution,
            input_tokens=1_000_000,
            output_tokens=0,
            provider="test-provider",
            provider_request_id="req-1",
        )
        self.assertEqual(usage.execution_id, execution.id)
        self.assertEqual(usage.model_id, self.model_id)
        self.assertEqual(usage.input_tokens, 1_000_000)
        self.assertEqual(usage.usage_source, "runtime_reported")
        entries = self._ledger(execution_id=execution.id)
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry.cost_type, "llm_usage")
        self.assertEqual(entry.usage_id, usage.id)
        self.assertEqual(entry.task_id, task.id)
        self.assertEqual(entry.amount, Decimal("0.010000000000"))
        self.assertEqual(entry.quantity, Decimal("1000000.00000000"))
        self.assertEqual(entry.pricing_version, "v1")
        self.assertEqual(
            entry.idempotency_key,
            cost_repo.derive_idempotency_key(usage.id, "llm_usage", "v1"),
        )
        self.assertEqual(
            executions_repo.get(self.conn, execution.id).actual_cost,
            Decimal("0.01"),
        )
        self.assertEqual(
            tasks_repo.get(self.conn, task.id).actual_cost, Decimal("0.01")
        )

    def test_record_usage_idempotent_by_provider_request_id(self):
        _task, execution = self._task_execution()
        first = self._record(
            execution, input_tokens=1_000_000, provider_request_id="req-dup"
        )
        second = self._record(
            execution, input_tokens=9_999_999, provider_request_id="req-dup"
        )
        self.assertEqual(first.id, second.id)
        self.assertEqual(
            len(cost_repo.list_model_usages(self.conn, execution_id=execution.id)), 1
        )
        self.assertEqual(len(self._ledger(execution_id=execution.id)), 1)

    def test_record_usage_unknown_pricing_skips_ledger_then_backfills(self):
        model_id = self._priceless_model()
        task, execution = self._task_execution(model_id=model_id)
        usage = self._record(execution, input_tokens=1_000_000)
        self.assertEqual(self._ledger(execution_id=execution.id), [])
        self.assertEqual(
            tasks_repo.get(self.conn, task.id).actual_cost, Decimal(0)
        )
        # 补定价后再核算：process_usage 幂等补写 ledger
        models_repo.update_model_config(
            self.conn,
            model_id,
            {"input_price": "1", "output_price": "0"},
            actor="test",
            reason="price backfill",
        )
        result = CostManager(self.conn).process_usage(usage)
        self.assertEqual(result["cost"]["amount"], "1.000000000000")
        self.assertIsNotNone(result["ledger_entry_id"])
        entries = self._ledger(execution_id=execution.id)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].amount, Decimal("1.000000000000"))
        # 再次处理幂等
        again = CostManager(self.conn).process_usage(usage)
        self.assertEqual(again["ledger_entry_id"], result["ledger_entry_id"])
        self.assertEqual(len(self._ledger(execution_id=execution.id)), 1)

    def test_write_ledger_idempotent_with_usage_key(self):
        task, execution = self._task_execution()
        usage = self._record(execution, input_tokens=1_000_000)
        manager = CostManager(self.conn)
        cost = manager.calculate_cost(usage)
        entry1 = manager.write_ledger(
            cost, task_id=task.id, execution_id=execution.id, usage_id=usage.id
        )
        entry2 = manager.write_ledger(
            cost, task_id=task.id, execution_id=execution.id, usage_id=usage.id
        )
        self.assertEqual(entry1.id, entry2.id)
        self.assertEqual(len(self._ledger(execution_id=execution.id)), 1)

    def test_write_ledger_requires_usage_or_idempotency_key(self):
        task, execution = self._task_execution()
        with self.assertRaises(ValidationError):
            CostManager(self.conn).write_ledger(
                {"amount": "1", "known": True},
                task_id=task.id,
                execution_id=execution.id,
            )

    def test_write_ledger_rejects_unknown_cost(self):
        task, execution = self._task_execution()
        with self.assertRaises(ValidationError):
            CostManager(self.conn).write_ledger(
                {"known": False, "amount": None, "reason": "pricing_missing"},
                task_id=task.id,
                execution_id=execution.id,
                idempotency_key="unknown-cost",
            )

    def test_write_ledger_validates_task_and_execution(self):
        _task, execution = self._task_execution()
        other_task, _ = self._task_execution()
        manager = CostManager(self.conn)
        with self.assertRaises(NotFoundError):
            manager.write_ledger(
                {"amount": "1", "known": True},
                task_id=uuid.uuid4(),
                idempotency_key="missing-task",
            )
        with self.assertRaises(ValidationError):
            manager.write_ledger(
                {"amount": "1", "known": True},
                task_id=other_task.id,
                execution_id=execution.id,
                idempotency_key="wrong-owner",
            )

    def test_record_usage_validates_execution_exists(self):
        with self.assertRaises(NotFoundError):
            CostManager(self.conn).record_usage(
                {"execution_id": uuid.uuid4(), "input_tokens": 1}
            )


class CostReconciliationTests(CostManagerTestBase):
    def test_reconcile_ok_after_record_usage(self):
        _task, execution = self._task_execution()
        self._record(execution, input_tokens=1_000_000, output_tokens=0)
        result = CostManager(self.conn).reconcile_execution_cost(execution.id)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["usage_count"], 1)
        self.assertEqual(result["expected_cost"], "0.010000000000")
        self.assertEqual(result["ledger_cost"], "0.010000000000")
        self.assertEqual(result["difference"], "0.000000000000")
        self.assertEqual(result["missing_ledger_usage_ids"], [])
        self.assertEqual(result["unknown_pricing_usage_ids"], [])
        self.assertEqual(result["execution_actual_cost"], "0.01000000")
        self.assertEqual(result["task_actual_cost"], "0.01000000")
        self.assertEqual(result["task_ledger_cost"], "0.010000000000")
        self.assertEqual(result["task_difference"], "0.000000000000")

    def test_reconcile_detects_missing_ledger_and_backfill(self):
        _task, execution = self._task_execution()
        usage = cost_repo.insert_model_usage(
            self.conn,
            execution.id,
            model_id=self.model_id,
            input_tokens=1_000_000,
            output_tokens=0,
            usage_source="runtime_reported",
        )
        manager = CostManager(self.conn)
        result = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(result["status"], "mismatch")
        self.assertEqual(result["missing_ledger_usage_ids"], [str(usage.id)])
        self.assertEqual(result["difference"], "0.010000000000")
        self.assertEqual(result["execution_actual_cost"], "0.00000000")
        # 补记成本后对账通过
        manager.process_usage(usage)
        again = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(again["status"], "ok")
        self.assertEqual(again["difference"], "0.000000000000")

    def test_reconcile_detects_orphan_ledger_entries(self):
        task, execution = self._task_execution()
        manager = CostManager(self.conn)
        entry = manager.write_ledger(
            {"amount": "5", "known": True, "cost_type": "llm_usage"},
            task_id=task.id,
            execution_id=execution.id,
            idempotency_key=f"orphan-{uuid.uuid4().hex}",
        )
        result = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(result["status"], "mismatch")
        self.assertEqual(result["usage_count"], 0)
        self.assertEqual(result["ledger_cost"], "5.000000000000")
        self.assertEqual(result["difference"], "-5.000000000000")
        self.assertEqual(result["orphan_ledger_ids"], [str(entry.id)])
        self.assertEqual(result["execution_actual_cost"], "5.00000000")

    def test_reconcile_marks_unknown_pricing_usage(self):
        model_id = self._priceless_model()
        _task, execution = self._task_execution(model_id=model_id)
        usage = cost_repo.insert_model_usage(
            self.conn,
            execution.id,
            model_id=model_id,
            input_tokens=100,
            output_tokens=0,
            usage_source="runtime_reported",
        )
        result = CostManager(self.conn).reconcile_execution_cost(execution.id)
        self.assertEqual(result["status"], "mismatch")
        self.assertEqual(result["unknown_pricing_usage_ids"], [str(usage.id)])
        self.assertEqual(result["expected_cost"], "0.000000000000")
        self.assertEqual(result["ledger_cost"], "0.000000000000")

    def test_reconcile_sums_multiple_executions_into_task_cost(self):
        task, exec_a = self._task_execution()
        second = self.executions.create_execution(task.id)
        self._record(exec_a, input_tokens=1_000_000, output_tokens=0)
        self._record(second, input_tokens=0, output_tokens=1_000_000)
        manager = CostManager(self.conn)
        first_result = manager.reconcile_execution_cost(exec_a.id)
        second_result = manager.reconcile_execution_cost(second.id)
        self.assertEqual(first_result["execution_actual_cost"], "0.01000000")
        self.assertEqual(second_result["execution_actual_cost"], "0.02000000")
        self.assertEqual(second_result["task_actual_cost"], "0.03000000")
        self.assertEqual(second_result["task_ledger_cost"], "0.030000000000")
        self.assertEqual(
            executions_repo.get(self.conn, exec_a.id).actual_cost, Decimal("0.01")
        )

    def test_reconcile_missing_execution_raises(self):
        with self.assertRaises(NotFoundError):
            CostManager(self.conn).reconcile_execution_cost(uuid.uuid4())


class TaskCostQueryAndReportTests(CostManagerTestBase):
    def test_get_task_cost_fields_and_breakdowns(self):
        task, exec_a = self._task_execution(budget_limit="1")
        exec_b = self.executions.create_execution(task.id)
        self._record(exec_a, input_tokens=1_000_000, output_tokens=0)
        self._record(exec_b, input_tokens=0, output_tokens=500_000)
        result = CostManager(self.conn).get_task_cost(task.id)
        self.assertEqual(result["task_id"], str(task.id))
        self.assertEqual(result["budget_limit"], "1.00000000")
        self.assertEqual(result["actual_cost"], "0.02000000")
        self.assertEqual(result["ledger_cost"], "0.020000000000")
        self.assertEqual(result["difference"], "0.000000000000")
        self.assertEqual(result["remaining_budget"], "0.98000000")
        self.assertFalse(result["budget_exceeded"])
        self.assertEqual(result["execution_count"], 2)
        self.assertEqual(result["usage_count"], 2)
        self.assertEqual(result["input_tokens"], 1_000_000)
        self.assertEqual(result["output_tokens"], 500_000)
        self.assertEqual(len(result["by_execution"]), 2)
        self.assertEqual(len(result["by_model"]), 1)
        self.assertEqual(result["by_model"][0]["amount"], "0.020000000000")
        self.assertEqual(
            [row["bucket"] for row in result["by_cost_type"]], ["llm_usage"]
        )

    def test_get_execution_cost_query(self):
        task, execution = self._task_execution()
        self._record(execution, input_tokens=1_000_000, output_tokens=500_000)
        result = CostManager(self.conn).get_execution_cost(execution.id)
        self.assertEqual(result["execution_id"], str(execution.id))
        self.assertEqual(result["task_id"], str(task.id))
        self.assertEqual(result["model_id"], str(self.model_id))
        self.assertEqual(result["actual_cost"], "0.02000000")
        self.assertEqual(result["ledger_cost"], "0.020000000000")
        self.assertEqual(result["difference"], "0.000000000000")
        self.assertEqual(result["usage_count"], 1)
        self.assertEqual(result["ledger_entry_count"], 1)
        self.assertEqual(result["input_tokens"], 1_000_000)
        self.assertEqual(result["output_tokens"], 500_000)
        self.assertEqual(result["by_cost_type"][0]["bucket"], "llm_usage")
        self.assertEqual(result["by_cost_type"][0]["amount"], "0.020000000000")
        with self.assertRaises(NotFoundError):
            CostManager(self.conn).get_execution_cost(uuid.uuid4())

    def test_get_task_cost_budget_exceeded_alert(self):
        task, execution = self._task_execution(budget_limit="0.001")
        with self.assertLogs("cfap.cost_manager", level="WARNING"):
            self._record(execution, input_tokens=1_000_000, output_tokens=0)
            result = CostManager(self.conn).get_task_cost(task.id)
        self.assertTrue(result["budget_exceeded"])
        self.assertEqual(result["remaining_budget"], "-0.00900000")
        self.assertTrue(
            any(a["type"] == "task_budget_exceeded" for a in result["alerts"])
        )

    def test_get_task_cost_missing_task_raises(self):
        with self.assertRaises(NotFoundError):
            CostManager(self.conn).get_task_cost(uuid.uuid4())

    def test_reports_single_task_execution_model_agent(self):
        task, execution = self._task_execution()
        self._record(execution, input_tokens=1_000_000, output_tokens=0)
        manager = CostManager(self.conn)

        by_task = manager.generate_cost_report({"task_id": task.id})
        self.assertEqual(by_task["report_type"], "single_task")
        self.assertEqual(by_task["group_by"], "task")
        self.assertEqual(len(by_task["rows"]), 1)
        self.assertEqual(by_task["rows"][0]["bucket"], str(task.id))
        self.assertEqual(by_task["totals"]["amount"], "0.010000000000")

        by_execution = manager.generate_cost_report({"execution_id": execution.id})
        self.assertEqual(by_execution["report_type"], "single_execution")
        self.assertEqual(by_execution["rows"][0]["bucket"], str(execution.id))

        by_model = manager.generate_cost_report({"model_id": self.model_id})
        self.assertEqual(by_model["report_type"], "single_model")
        self.assertEqual(by_model["rows"][0]["bucket"], str(self.model_id))

        by_agent = manager.generate_cost_report({"agent_id": self.agent_id})
        self.assertEqual(by_agent["report_type"], "single_agent")
        self.assertEqual(by_agent["rows"][0]["bucket"], str(self.agent_id))

    def test_reports_daily_weekly_monthly(self):
        _task, execution = self._task_execution()
        self._record(execution, input_tokens=1_000_000, output_tokens=0)
        manager = CostManager(self.conn)
        for period, expected_type in (
            ("day", "daily"),
            ("week", "weekly"),
            ("month", "monthly"),
        ):
            with self.subTest(period=period):
                report = manager.generate_cost_report({"period": period})
                self.assertEqual(report["report_type"], expected_type)
                self.assertEqual(report["group_by"], period)
                self.assertEqual(len(report["rows"]), 1)
                self.assertRegex(report["rows"][0]["bucket"], r"^\d{4}-\d{2}-\d{2}$")
                self.assertEqual(report["rows"][0]["amount"], "0.010000000000")

    def test_reports_time_filters_and_unknown_combinations(self):
        _task, execution = self._task_execution()
        self._record(execution, input_tokens=1_000_000, output_tokens=0)
        manager = CostManager(self.conn)
        future = manager.generate_cost_report(
            {"start_at": "2999-01-01T00:00:00Z"}
        )
        self.assertEqual(future["totals"]["entry_count"], 0)
        self.assertEqual(future["totals"]["amount"], "0.000000000000")
        past = manager.generate_cost_report({"end_at": "2000-01-01T00:00:00Z"})
        self.assertEqual(past["totals"]["entry_count"], 0)
        grouped = manager.generate_cost_report({"group_by": "cost_type"})
        self.assertEqual(grouped["rows"][0]["bucket"], "llm_usage")

    def test_report_invalid_filters_raise(self):
        manager = CostManager(self.conn)
        for bad_filter in (
            {"unknown_key": 1},
            {"period": "hour"},
            {"group_by": "project"},
            {"limit": -1},
            {"start_at": "not-a-time"},
            {"start_at": "2026-01-02T00:00:00Z", "end_at": "2026-01-01T00:00:00Z"},
        ):
            with self.subTest(bad_filter=bad_filter), self.assertRaises(ValidationError):
                manager.generate_cost_report(bad_filter)
        with self.assertRaises(ValidationError):
            manager.generate_cost_report("not-a-mapping")


class CostAlertTests(CostManagerTestBase):
    def test_execution_cost_alert_threshold_triggers(self):
        _task, execution = self._task_execution(budget_limit=None)
        manager = CostManager(
            self.conn, pricing={"execution_alert_threshold": "0.005"}
        )
        manager.record_usage(
            {"execution_id": execution.id, "input_tokens": 1_000_000}
        )
        with self.assertLogs("cfap.cost_manager", level="WARNING"):
            alerts = manager.check_cost_alerts(execution_id=execution.id)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["type"], "execution_cost_exceeded")
        self.assertEqual(alerts[0]["threshold"], "0.00500000")
        self.assertEqual(alerts[0]["amount"], "0.01000000")
        with self.assertLogs("cfap.cost_manager", level="WARNING"):
            reconciled = manager.reconcile_execution_cost(execution.id)
        self.assertTrue(
            any(a["type"] == "execution_cost_exceeded" for a in reconciled["alerts"])
        )

    def test_execution_alert_threshold_from_env(self):
        _task, execution = self._task_execution(budget_limit=None)
        CostManager(self.conn).record_usage(
            {"execution_id": execution.id, "input_tokens": 1_000_000}
        )
        with mock.patch.dict(
            os.environ, {"CFAP_COST_ALERT_EXECUTION": "0.001"}
        ), self.assertLogs("cfap.cost_manager", level="WARNING"):
            alerts = CostManager(self.conn).check_cost_alerts(
                execution_id=execution.id
            )
        self.assertTrue(
            any(a["type"] == "execution_cost_exceeded" for a in alerts)
        )

    def test_no_alert_within_threshold(self):
        _task, execution = self._task_execution(budget_limit="10")
        manager = CostManager(
            self.conn, pricing={"execution_alert_threshold": "5"}
        )
        manager.record_usage(
            {"execution_id": execution.id, "input_tokens": 1_000_000}
        )
        self.assertEqual(manager.check_cost_alerts(execution_id=execution.id), [])


class EventWorkerCostIntegrationTests(CostManagerTestBase):
    def _running_execution(self):
        task = self.create_queued_task(timeout_seconds=600)
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        execution = self.executions.update_execution_status(execution.id, "running")
        return task, execution

    def test_usage_event_writes_ledger_and_updates_task_cost(self):
        task, execution = self._running_execution()
        worker = EventWorker(self.conn)
        stored = worker.receive_event(
            execution.id,
            {
                "type": "span.model_request_end",
                "id": "evt-cost-1",
                "processed_at": "2026-12-30T00:00:01Z",
                "model_usage": {
                    "input_tokens": 1_000_000,
                    "output_tokens": 0,
                },
            },
        )
        result = worker.process_event(stored.id)
        self.assertEqual(result["status"], "processed")
        self.assertTrue(
            any(a.get("action") == "cost_recorded" for a in result["actions"])
        )
        entries = self._ledger(execution_id=execution.id)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].amount, Decimal("0.01"))
        self.assertEqual(
            executions_repo.get(self.conn, execution.id).actual_cost,
            Decimal("0.01"),
        )
        self.assertEqual(
            tasks_repo.get(self.conn, task.id).actual_cost, Decimal("0.01")
        )
        self.assertEqual(
            CostManager(self.conn).reconcile_execution_cost(execution.id)["status"],
            "ok",
        )

    def test_duplicate_usage_event_does_not_double_ledger(self):
        _task, execution = self._running_execution()
        worker = EventWorker(self.conn)
        event = {
            "type": "span.model_request_end",
            "id": "evt-cost-dup",
            "processed_at": "2026-12-30T00:00:01Z",
            "model_usage": {"input_tokens": 1_000_000, "output_tokens": 0},
        }
        stored = worker.receive_event(execution.id, event)
        worker.process_event(stored.id)
        again = worker.process_event(stored.id)
        self.assertEqual(again["status"], "already_processed")
        duplicate = worker.receive_event(execution.id, event)
        self.assertIsNone(duplicate)
        self.assertEqual(len(self._ledger(execution_id=execution.id)), 1)


if __name__ == "__main__":
    unittest.main()
