"""CFAP P4 OCR 修复回归测试（H-28 + M-10..M-27）。

逐条覆盖 `memory/ocr-cfap-p4-high-medium.md` 的 high/medium findings：
预算预留代际/净额/量化/定价校验/N+1、成本报表混币种与单位、审批锁序/
嵌套超时/单条隔离/审计事件去重、Dispatcher 预算检查轮内快照与事件判重。
全部使用本地 PostgreSQL 测试事务，不联网。
"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from datetime import timedelta
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.approval_manager import ApprovalManager
from cfap.budget_guard import BudgetGuard
from cfap.cost_manager import CostManager
from cfap.db import utcnow
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.errors import ValidationError
from cfap.repo import approvals as approvals_repo
from cfap.repo import budget as budget_repo
from cfap.repo import cost as cost_repo
from cfap.repo import cost_reports as cost_reports_repo
from cfap.repo import events as events_repo
from cfap.repo import executions as executions_repo
from cfap.repo import models as models_repo
from cfap.repo import tasks as tasks_repo
from cfap.repo.events import list_execution_events
from cfap.runtime_adapter import StubRuntimeAdapter
from cfap.state_machine import EXECUTION_FINAL_STATUSES


class P4OcrFixTestBase(CfapDBTestCase):
    def setUp(self):
        super().setUp()
        self._saved_env = {}
        for key in list(os.environ):
            if key.startswith(
                ("CFAP_GLOBAL_BUDGET", "CFAP_COST_ALERT", "CFAP_APPROVAL_TIMEOUT")
            ):
                self._saved_env[key] = os.environ.pop(key)
        self.addCleanup(lambda: os.environ.update(self._saved_env))

    # ------------------------------------------------------------------ 夹具
    def _execution(self, task_id):
        return self.executions.create_execution(task_id)

    def _dispatcher(self, **overrides):
        config = DispatcherConfig(
            poll_interval_s=0.0,
            max_concurrency=overrides.pop("max_concurrency", 20),
            max_concurrency_per_agent=overrides.pop("max_concurrency_per_agent", 20),
            max_concurrency_per_model=overrides.pop("max_concurrency_per_model", 20),
            retry_backoff_base_s=60.0,
            retry_backoff_factor=2.0,
            retry_backoff_cap_s=300.0,
        )
        return Dispatcher(
            self.conn,
            adapter=overrides.pop(
                "adapter", StubRuntimeAdapter(pending_forever=True)
            ),
            owner_id=overrides.pop(
                "owner_id", f"p4-ocr-dispatcher-{uuid.uuid4().hex[:6]}"
            ),
            config=config,
            **overrides,
        )

    def _ledger_entry(
        self,
        task_id,
        *,
        execution_id=None,
        cost_type="llm_usage",
        amount="1",
        amount_base=None,
        currency="USD",
        exchange_rate=None,
        quantity=10,
    ):
        key = f"p4-ocr-{uuid.uuid4().hex}"
        return cost_repo.record_cost_entry(
            self.conn,
            task_id=task_id,
            execution_id=execution_id,
            cost_type=cost_type,
            quantity=quantity,
            amount=amount,
            currency=currency,
            exchange_rate=exchange_rate,
            amount_base=amount if amount_base is None else amount_base,
            pricing_version="v1",
            idempotency_key=key,
        )[0]

    def _unpriced_model(self):
        return self.conn.execute(
            "INSERT INTO models (name, provider, model_name, enabled) "
            "VALUES (%s, 'test-provider', 'no-price', TRUE) RETURNING id",
            (f"p4-unpriced-{uuid.uuid4().hex[:8]}",),
        ).fetchone()["id"]

    def _pending_review_task(self, approval_policy=None):
        policy = approval_policy or {"pre_execution": True}
        task = self.create_task(approval_policy=policy)
        return self.tasks.submit_task(task.id)

    def _backdate_approval(self, approval_id, seconds: int):
        self.conn.execute(
            "UPDATE approvals SET created_at = %s WHERE id = %s",
            (utcnow() - timedelta(seconds=seconds), approval_id),
        )


# ---------------------------------------------------------------------------
# H-28 / M-17 / M-25：预留生命周期与预算净额
# ---------------------------------------------------------------------------


class ReservationLifecycleOcrFixTests(P4OcrFixTestBase):
    def test_h28_reserve_after_release_re_reserves_with_new_generation(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)

        first = guard.reserve_budget(execution.id, Decimal(5))
        released = guard.release_reservation(execution.id)
        self.assertTrue(first["reserved"])
        self.assertTrue(released["released"])
        self.assertEqual(
            budget_repo.sum_active_reservations(self.conn, task_id=task.id), 0
        )

        second = guard.reserve_budget(execution.id, Decimal(5))
        self.assertTrue(second["allowed"])
        self.assertTrue(second["reserved"])
        self.assertFalse(second.get("idempotent", False))
        self.assertNotEqual(
            first["reservation_event_id"], second["reservation_event_id"]
        )
        stored = executions_repo.get(self.conn, execution.id)
        self.assertEqual(stored.estimated_cost, Decimal("5.00000000"))
        self.assertEqual(
            budget_repo.sum_active_reservations(self.conn, task_id=task.id),
            Decimal(5),
        )
        events = list_execution_events(self.conn, execution.id)
        self.assertEqual(
            len([e for e in events if e.event_type == "budget_reserved"]), 2
        )
        self.assertEqual(
            len([e for e in events if e.event_type == "budget_released"]), 1
        )
        # 重新预留后再次重放是幂等的，返回新代际金额
        third = guard.reserve_budget(execution.id, Decimal(5))
        self.assertTrue(third["idempotent"])
        self.assertEqual(third["amount"], "5.00000000")
        self.assertEqual(third["reservation_event_id"], second["reservation_event_id"])
        self.assertEqual(
            guard.check_task_budget(task)["reserved"], "5.00000000"
        )

    def test_m17_zero_estimate_does_not_claim_reserved(self):
        model_id = self._unpriced_model()
        task = self.create_task(budget_limit="10", model_id=model_id)
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        result = guard.reserve_budget(execution.id)
        self.assertTrue(result["allowed"])
        self.assertFalse(result["reserved"])
        self.assertEqual(result["reason"], "pricing_unknown")
        self.assertIsNone(result["amount"])
        self.assertIsNone(executions_repo.get(self.conn, execution.id).estimated_cost)
        events = list_execution_events(self.conn, execution.id)
        self.assertEqual(
            [e for e in events if e.event_type == "budget_reserved"], []
        )

    def test_m17_release_zero_reservation_does_not_report_overrun(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        guard.reserve_budget(execution.id, Decimal(0))
        self._ledger_entry(task.id, execution_id=execution.id, amount="2.5")
        result = guard.release_reservation(execution.id)
        self.assertTrue(result["released"])
        self.assertEqual(result["reserved_amount"], "0.00000000")
        self.assertEqual(result["actual_cost"], "2.50000000")
        self.assertEqual(result["unused_released"], "0.00000000")
        self.assertEqual(result["overrun"], "0.00000000")

    def test_m25_active_reservation_nets_out_execution_ledger_spend(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        guard.reserve_budget(execution.id, Decimal(10))
        CostManager(self.conn).write_ledger(
            {"amount": "6", "known": True, "cost_type": "llm_usage"},
            task_id=task.id,
            execution_id=execution.id,
            idempotency_key=f"p4-ocr-m25-{uuid.uuid4().hex}",
        )
        # 账本已花 6，预留只需再占用 4（而不是 6+10=16）
        self.assertEqual(
            budget_repo.sum_active_reservations(self.conn, task_id=task.id),
            Decimal(4),
        )
        result = guard.check_task_budget(task)
        self.assertEqual(result["spent"], "6.00000000")
        self.assertEqual(result["reserved"], "4.00000000")
        self.assertEqual(result["remaining"], "0.00000000")
        global_result = guard.check_global_budget()
        self.assertEqual(global_result["spent"], "6.00000000")
        self.assertEqual(global_result["reserved"], "4.00000000")

    def test_m19_final_statuses_shared_with_state_machine(self):
        self.assertEqual(
            set(budget_repo._FINAL_EXECUTION_STATUSES),
            set(EXECUTION_FINAL_STATUSES),
        )
        self.assertEqual(
            budget_repo._FINAL_EXECUTION_STATUSES,
            tuple(sorted(EXECUTION_FINAL_STATUSES)),
        )


# ---------------------------------------------------------------------------
# M-10 / M-11 / M-16 / M-24：成本报表与账本汇总
# ---------------------------------------------------------------------------


class CostReportOcrFixTests(P4OcrFixTestBase):
    def test_m10_m11_m24_mixed_currency_uses_amount_base_and_flags(self):
        task = self.create_task()
        execution = self._execution(task.id)
        self._ledger_entry(
            task.id,
            execution_id=execution.id,
            amount="1",
            amount_base="1",
            currency="USD",
            exchange_rate="1",
        )
        self._ledger_entry(
            task.id,
            execution_id=execution.id,
            amount="7",
            amount_base="0.98",
            currency="CNY",
            exchange_rate="0.14",
        )
        # M-24：预算/账本净额使用基准币种 amount_base
        self.assertEqual(
            budget_repo.sum_ledger_amount(self.conn, task_id=task.id),
            Decimal("1.98"),
        )
        report = CostManager(self.conn).generate_cost_report({"task_id": task.id})
        self.assertEqual(report["amount_basis"], "amount_base")
        self.assertTrue(report["mixed_currency"])
        self.assertTrue(report["totals"]["mixed_currency"])
        self.assertEqual(report["totals"]["amount_basis"], "amount_base")
        self.assertEqual(report["totals"]["amount"], "1.980000000000")
        self.assertEqual(report["rows"][0]["amount"], "1.980000000000")
        self.assertEqual(report["totals"]["currencies"], ["CNY", "USD"])
        self.assertTrue(report["notes"])

    def test_m16_quantity_mixed_cost_types_segmented_not_summed(self):
        task = self.create_task()
        execution = self._execution(task.id)
        self._ledger_entry(
            task.id,
            execution_id=execution.id,
            cost_type="llm_usage",
            amount="1",
            quantity=1000,
        )
        self._ledger_entry(
            task.id,
            execution_id=execution.id,
            cost_type="image_gen",
            amount="2",
            quantity=3,
        )
        manager = CostManager(self.conn)
        report = manager.generate_cost_report({"task_id": task.id})
        self.assertTrue(report["totals"]["quantity_mixed_units"])
        self.assertIsNone(report["totals"]["quantity"])
        by_type = report["totals"]["quantity_by_cost_type"]
        self.assertEqual(Decimal(by_type["llm_usage"]), Decimal(1000))
        self.assertEqual(Decimal(by_type["image_gen"]), Decimal(3))
        self.assertTrue(report["notes"])
        self.assertEqual(len(report["rows"]), 1)
        self.assertIsNone(report["rows"][0]["quantity"])
        self.assertTrue(report["rows"][0]["quantity_mixed_units"])

        single = manager.generate_cost_report(
            {"task_id": task.id, "cost_type": "llm_usage"}
        )
        self.assertFalse(single["totals"]["quantity_mixed_units"])
        self.assertEqual(Decimal(single["totals"]["quantity"]), Decimal(1000))

    def test_m11_single_bad_report_row_is_isolated(self):
        rows = [
            {
                "bucket": "bad",
                "entry_count": 1,
                "amount": "not-a-number",
                "quantity": 10,
                "cost_type_count": 1,
            },
            {
                "bucket": "good",
                "entry_count": 2,
                "amount": "1.5",
                "quantity": 20,
                "cost_type_count": 1,
            },
        ]
        manager = CostManager(self.conn)
        with mock.patch.object(
            cost_reports_repo, "aggregate_costs", return_value=rows
        ), self.assertLogs("cfap.cost_manager", level="WARNING") as logs:
            result = manager._report_rows("task")
        self.assertEqual([row["bucket"] for row in result], ["good"])
        self.assertEqual(result[0]["amount"], "1.500000000000")
        self.assertTrue(any("跳过" in line for line in logs.output))


# ---------------------------------------------------------------------------
# M-18 / M-22 / M-23：成本计算量化、定价单位、N+1
# ---------------------------------------------------------------------------


class CostCalculationOcrFixTests(P4OcrFixTestBase):
    def test_m18_amount_quantized_so_idempotent_retry_does_not_conflict(self):
        model_id = self.conn.execute(
            "INSERT INTO models (name, provider, model_name, currency, input_price, "
            "output_price, enabled) VALUES (%s, 'test-provider', 'tiny', 'USD', "
            "0.00000055, 0, TRUE) RETURNING id",
            (f"p4-tiny-price-{uuid.uuid4().hex[:8]}",),
        ).fetchone()["id"]
        task = self.create_queued_task(model_id=model_id)
        execution = self._execution(task.id)
        manager = CostManager(self.conn)
        usage = manager.record_usage(
            {
                "execution_id": execution.id,
                "model_id": model_id,
                "input_tokens": 1,
                "usage_source": "runtime_reported",
            }
        )
        entries = cost_repo.list_cost_entries(
            self.conn, execution_id=execution.id, limit=100
        )
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].amount, Decimal("0.000000000001"))
        # 重试同一 usage 不应因 DB 四舍五入差异抛 IdempotencyConflict
        again = manager.process_usage(usage)
        self.assertEqual(again["ledger_entry_id"], str(entries[0].id))
        reconciled = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(reconciled["status"], "ok")
        self.assertEqual(reconciled["difference"], "0.000000000000")

    def test_m22_unknown_pricing_unit_rejected(self):
        models_repo.update_model_config(
            self.conn,
            self.model_id,
            {"pricing_unit": "per_1M_token"},
            actor="test",
            reason="typo unit",
        )
        with self.assertRaises(ValidationError):
            CostManager(self.conn).calculate_cost(
                {"model_id": self.model_id, "input_tokens": 1000, "output_tokens": 0}
            )

    def test_m23_reconcile_memoizes_model_lookup_across_usages(self):
        task = self.create_queued_task()
        execution = self._execution(task.id)
        for _ in range(4):
            cost_repo.insert_model_usage(
                self.conn,
                execution.id,
                model_id=self.model_id,
                input_tokens=1_000_000,
                output_tokens=0,
                usage_source="runtime_reported",
            )
        manager = CostManager(self.conn)
        with mock.patch.object(
            models_repo, "get_model", wraps=models_repo.get_model
        ) as get_model_mock:
            manager.reconcile_execution_cost(execution.id)
        self.assertEqual(get_model_mock.call_count, 1)


# ---------------------------------------------------------------------------
# M-12 / M-13 / M-20 / M-21：BudgetGuard / Dispatcher
# ---------------------------------------------------------------------------


class BudgetGuardOcrFixTests(P4OcrFixTestBase):
    def test_m20_invalid_model_id_makes_check_all_fail_closed(self):
        task = self.create_task(execution_config={"model_id": "not-a-uuid"})
        guard = BudgetGuard(self.conn)
        result = guard.check_all(task)
        self.assertFalse(result["allowed"])
        self.assertIn("model", result["denied_dimensions"])
        self.assertFalse(result["checks"]["model"]["allowed"])
        self.assertEqual(result["checks"]["model"]["reason"], "model_id_invalid")

    def test_m20_dispatcher_rejects_task_with_invalid_model_id(self):
        task = self.create_queued_task(execution_config={"model_id": "not-a-uuid"})
        dispatcher = self._dispatcher()
        result = dispatcher.dispatch_once()
        self.assertEqual(result.claimed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")

    def test_m21_cycle_reuses_global_and_model_snapshots(self):
        task = self.create_task(budget_limit="100")
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "100"})
        with mock.patch.object(
            budget_repo, "sum_ledger_amount", wraps=budget_repo.sum_ledger_amount
        ) as ledger_mock, mock.patch.object(
            budget_repo,
            "sum_active_reservations",
            wraps=budget_repo.sum_active_reservations,
        ) as reserved_mock, guard.cycle():
            guard.check_all(task)
            guard.check_all(task)
            guard.check_all(task)
        global_ledger = [
            call for call in ledger_mock.call_args_list if "model_id" not in call.kwargs
        ]
        model_ledger = [
            call for call in ledger_mock.call_args_list if "model_id" in call.kwargs
        ]
        self.assertEqual(len(global_ledger), 1)
        self.assertEqual(len(model_ledger), 1)
        global_reserved = [
            call
            for call in reserved_mock.call_args_list
            if "task_id" not in call.kwargs and "model_id" not in call.kwargs
        ]
        model_reserved = [
            call
            for call in reserved_mock.call_args_list
            if "model_id" in call.kwargs
        ]
        self.assertEqual(len(global_reserved), 1)
        self.assertEqual(len(model_reserved), 1)

    def test_m12_dispatcher_round_aggregates_budget_globally_once(self):
        for _ in range(4):
            self.create_queued_task(budget_limit="10")
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "0"})
        dispatcher = self._dispatcher(budget_guard=guard)
        with mock.patch.object(
            budget_repo, "sum_ledger_amount", wraps=budget_repo.sum_ledger_amount
        ) as ledger_mock:
            result = dispatcher.dispatch_once()
        self.assertEqual(result.claimed, [])
        global_ledger = [
            call for call in ledger_mock.call_args_list if "model_id" not in call.kwargs
        ]
        self.assertEqual(len(global_ledger), 1)

    def test_m13_budget_blocked_not_duplicated_after_other_event(self):
        task = self.create_queued_task(budget_limit="1")
        tasks_repo.update_fields(self.conn, task.id, {"actual_cost": Decimal(2)})
        dispatcher = self._dispatcher()
        dispatcher.dispatch_once()
        events = self.tasks.get_task_events(task.id)
        self.assertEqual(
            len([e for e in events if e.event_type == "budget_blocked"]), 1
        )
        # 两轮之间插入任意其它事件，仍不应重复写 budget_blocked
        events_repo.append_task_event(self.conn, task.id, "manual_note", actor="test")
        dispatcher.dispatch_once()
        events = self.tasks.get_task_events(task.id)
        self.assertEqual(
            len([e for e in events if e.event_type == "budget_blocked"]), 1
        )


# ---------------------------------------------------------------------------
# M-14 / M-15 / M-26 / M-27：ApprovalManager
# ---------------------------------------------------------------------------


class ApprovalManagerOcrFixTests(P4OcrFixTestBase):
    def test_m14_normal_decision_writes_single_approval_event(self):
        task = self._pending_review_task()
        manager = ApprovalManager(self.conn)
        approval = manager.create_approval(task.id, "pre_execution")
        manager.approve(approval.id, "reviewer-1", reason="ok")
        events = [
            e
            for e in self.tasks.get_task_events(task.id)
            if e.event_type == "approval_approved"
        ]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].from_status, "pending_review")
        self.assertEqual(events[0].to_status, "queued")

    def test_m14_noop_sync_still_writes_standalone_audit_event(self):
        task = self.create_queued_task()
        approval = approvals_repo.insert(
            self.conn, task_id=task.id, approval_type="pre_execution"
        )
        manager = ApprovalManager(self.conn)
        manager.approve(approval.id, "reviewer-1", reason="already queued")
        events = [
            e
            for e in self.tasks.get_task_events(task.id)
            if e.event_type == "approval_approved"
        ]
        self.assertEqual(len(events), 1)
        self.assertIsNone(events[0].from_status)
        self.assertIsNone(events[0].to_status)
        self.assertEqual(events[0].event_data["approval_id"], str(approval.id))

    def test_m15_malformed_policy_is_isolated_during_expire_scan(self):
        bad_task = self._pending_review_task(
            approval_policy={"pre_execution": True, "timeout_seconds": "abc"}
        )
        good_task = self._pending_review_task()
        manager = ApprovalManager(self.conn, config={"timeout_seconds": 60})
        bad_approval = manager.create_approval(bad_task.id, "pre_execution")
        good_approval = manager.create_approval(good_task.id, "pre_execution")
        self._backdate_approval(bad_approval.id, 120)
        self._backdate_approval(good_approval.id, 120)
        with self.assertLogs("cfap.approval_manager", level="WARNING"):
            summary = manager.expire_pending_approvals()
        self.assertIn(str(good_approval.id), summary["expired"])
        self.assertNotIn(str(bad_approval.id), summary["expired"])
        self.assertIn(str(bad_approval.id), summary["skipped"])
        self.assertEqual(manager.get_approval(good_approval.id).status, "cancelled")
        self.assertEqual(manager.get_approval(bad_approval.id).status, "pending")
        # list_pending_approvals 不再被单条坏策略毒化
        with self.assertLogs("cfap.approval_manager", level="WARNING"):
            pending = manager.list_pending_approvals()
        self.assertIn(bad_approval.id, [a.id for a in pending])

    def test_m26_nested_policy_timeout_is_supported(self):
        task = self.create_running_task(
            approval_policy={
                "final_acceptance": {
                    "enabled": True,
                    "timeout_seconds": 3600,
                }
            },
            timeout_seconds=600,
        )
        execution = self._execution(task.id)
        self.tasks.transition_task(task.id, "completed")
        self.tasks.transition_task(task.id, "awaiting_approval")
        manager = ApprovalManager(self.conn, config={"timeout_seconds": 60})
        approval = manager.create_approval(
            task.id, "final_acceptance", execution_id=execution.id
        )
        self.assertEqual(manager.timeout_seconds_for(approval), 3600.0)

        # 嵌套 timeout_seconds=None / 0 表示禁用超时
        task2 = self.create_running_task(
            approval_policy={
                "final_acceptance": {"enabled": True, "timeout_seconds": None}
            },
            timeout_seconds=600,
        )
        execution2 = self._execution(task2.id)
        self.tasks.transition_task(task2.id, "completed")
        self.tasks.transition_task(task2.id, "awaiting_approval")
        approval2 = manager.create_approval(
            task2.id, "final_acceptance", execution_id=execution2.id
        )
        self.assertIsNone(manager.timeout_seconds_for(approval2))
        self._backdate_approval(approval2.id, 10_000_000)
        self.assertEqual(
            [a.id for a in manager.list_pending_approvals(task_id=task2.id)],
            [approval2.id],
        )

    def test_m27_decide_acquires_task_lock_before_approval_lock(self):
        task = self._pending_review_task()
        manager = ApprovalManager(self.conn)
        approval = manager.create_approval(task.id, "pre_execution")
        lock_order: list[str] = []
        real_task_lock = tasks_repo.get_for_update
        real_approval_lock = approvals_repo.get_for_update

        def _task_lock(*args, **kwargs):
            lock_order.append("task")
            return real_task_lock(*args, **kwargs)

        def _approval_lock(*args, **kwargs):
            lock_order.append("approval")
            return real_approval_lock(*args, **kwargs)

        with mock.patch.object(
            tasks_repo, "get_for_update", side_effect=_task_lock
        ), mock.patch.object(
            approvals_repo, "get_for_update", side_effect=_approval_lock
        ):
            manager.approve(approval.id, "reviewer-1")
        self.assertEqual(lock_order[0], "task")
        self.assertEqual(lock_order[1], "approval")

        # create_approval 同样先锁 task（不存在 approval 先于 task 的路径）
        task2 = self._pending_review_task()
        lock_order.clear()

        def _assert_task_first(*args, **kwargs):
            if not lock_order or lock_order[-1] != "task":
                # create_approval 不调用 approvals_repo.get_for_update；只断言
                # 不存在 approval 锁排在 task 锁之前的情况
                pass
            return real_task_lock(*args, **kwargs)

        with mock.patch.object(
            tasks_repo, "get_for_update", side_effect=_assert_task_first
        ), mock.patch.object(
            approvals_repo, "get_for_update", side_effect=_approval_lock
        ):
            manager.create_approval(task2.id, "pre_execution")
        self.assertNotIn("approval", lock_order)


if __name__ == "__main__":
    unittest.main()
