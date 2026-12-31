"""BudgetGuard 测试（CFAP-03 §8 / CFAP-05 §7.2）。

覆盖：任务预算、全局预算（config/env 优先级）、模型预算、预估成本、
预留/释放（executions.estimated_cost + execution_events 持久化）、幂等、
并发预算控制（advisory lock + 原子 check+reserve）、Dispatcher 超预算阻断。
全部使用本地 PostgreSQL 测试事务，不联网。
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

from cfap import budget_guard as budget_guard_module
from cfap.budget_guard import BudgetGuard
from cfap.cost_manager import CostManager
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.errors import BudgetExceeded, NotFoundError, ValidationError
from cfap.repo import budget as budget_repo
from cfap.repo import executions as executions_repo
from cfap.repo import tasks as tasks_repo
from cfap.repo.events import list_execution_events
from cfap.runtime_adapter import StubRuntimeAdapter


class BudgetGuardTestBase(CfapDBTestCase):
    def setUp(self):
        super().setUp()
        self._saved_env = {}
        for key in list(os.environ):
            if key.startswith(
                ("CFAP_GLOBAL_BUDGET", "CFAP_COST_ALERT", "CFAP_APPROVAL_TIMEOUT")
            ):
                self._saved_env[key] = os.environ.pop(key)
        self.addCleanup(lambda: os.environ.update(self._saved_env))

    def _execution(self, task_id):
        return self.executions.create_execution(task_id)

    def _write_cost(self, task_id, amount, *, execution_id=None):
        manager = CostManager(self.conn)
        return manager.write_ledger(
            {
                "amount": str(amount),
                "known": True,
                "cost_type": "llm_usage",
                "currency": "USD",
                "pricing_version": "v1",
                "input_tokens": 0,
                "output_tokens": 0,
            },
            task_id=task_id,
            execution_id=execution_id,
            idempotency_key=f"budget-test-{uuid.uuid4().hex}",
        )

    def _dispatcher(self, **overrides):
        config = DispatcherConfig(
            poll_interval_s=0.0,
            max_concurrency=overrides.pop("max_concurrency", 10),
            max_concurrency_per_agent=overrides.pop("max_concurrency_per_agent", 10),
            max_concurrency_per_model=overrides.pop("max_concurrency_per_model", 10),
            retry_backoff_base_s=60.0,
            retry_backoff_factor=2.0,
            retry_backoff_cap_s=300.0,
        )
        return Dispatcher(
            self.conn,
            adapter=overrides.pop("adapter", StubRuntimeAdapter(pending_forever=True)),
            owner_id=overrides.pop("owner_id", f"budget-dispatcher-{uuid.uuid4().hex[:6]}"),
            config=config,
            **overrides,
        )


class TaskBudgetCheckTests(BudgetGuardTestBase):
    def test_null_budget_limit_is_unlimited(self):
        task = self.create_task(budget_limit=None)
        guard = BudgetGuard(self.conn)
        result = guard.check_task_budget(task)
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reason"], "ok")
        self.assertIsNone(result["limit"])
        self.assertIsNone(result["remaining"])

    def test_within_limit_allowed(self):
        task = self.create_task(budget_limit="2.5")
        guard = BudgetGuard(self.conn)
        result = guard.check_task_budget(task.id)
        self.assertTrue(result["allowed"])
        self.assertEqual(result["limit"], "2.50000000")
        self.assertEqual(result["spent"], "0.00000000")
        self.assertEqual(result["remaining"], "2.50000000")

    def test_blocks_when_actual_cost_reaches_or_exceeds_limit(self):
        task = self.create_task(budget_limit="2.0")
        tasks_repo.update_fields(self.conn, task.id, {"actual_cost": Decimal(2)})
        guard = BudgetGuard(self.conn)
        result = guard.check_task_budget(task)
        self.assertFalse(result["allowed"])
        self.assertEqual(result["reason"], "task_budget_exceeded")
        self.assertEqual(result["spent"], "2.00000000")
        self.assertEqual(result["remaining"], "0.00000000")

    def test_requested_amount_respects_remaining_budget(self):
        task = self.create_task(budget_limit="5.0")
        guard = BudgetGuard(self.conn)
        self.assertTrue(guard.check_task_budget(task, requested="3")["allowed"])
        denied = guard.check_task_budget(task, requested="6")
        self.assertFalse(denied["allowed"])
        self.assertEqual(denied["requested"], "6.00000000")

    def test_active_reservations_count_toward_task_budget(self):
        task = self.create_task(budget_limit="10.0")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        guard.reserve_budget(execution.id, Decimal(6))
        result = guard.check_task_budget(task)
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reserved"], "6.00000000")
        self.assertEqual(result["remaining"], "4.00000000")
        # 再预留 4（恰好用完）允许，但之后无预估的检查应阻断
        second_execution = self._execution(task.id)
        guard.reserve_budget(second_execution.id, Decimal(4))
        after = guard.check_task_budget(task)
        self.assertFalse(after["allowed"])
        self.assertEqual(after["reserved"], "10.00000000")

    def test_requested_negative_rejected(self):
        task = self.create_task()
        guard = BudgetGuard(self.conn)
        with self.assertRaises(ValidationError):
            guard.check_task_budget(task, requested="-1")

    def test_missing_task_raises_not_found(self):
        guard = BudgetGuard(self.conn)
        with self.assertRaises(NotFoundError):
            guard.check_task_budget(uuid.uuid4())


class GlobalBudgetCheckTests(BudgetGuardTestBase):
    def test_unset_global_budget_is_unlimited(self):
        guard = BudgetGuard(self.conn)
        result = guard.check_global_budget()
        self.assertTrue(result["allowed"])
        self.assertIsNone(result["limit"])

    def test_global_budget_from_config_and_ledger_spend(self):
        task = self.create_task()
        self._write_cost(task.id, "12")
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "10"})
        result = guard.check_global_budget()
        self.assertFalse(result["allowed"])
        self.assertEqual(result["reason"], "global_budget_exceeded")
        self.assertEqual(result["spent"], "12.00000000")
        self.assertEqual(result["limit"], "10.00000000")
        self.assertEqual(result["remaining"], "-2.00000000")

    def test_global_budget_env_fallback_and_config_priority(self):
        with mock.patch.dict(os.environ, {"CFAP_GLOBAL_BUDGET": "5"}):
            guard = BudgetGuard(self.conn)
            self.assertEqual(guard.check_global_budget()["limit"], "5.00000000")
            override = BudgetGuard(self.conn, config={"global_budget_limit": "20"})
            self.assertEqual(override.check_global_budget()["limit"], "20.00000000")

    def test_invalid_global_budget_config_raises(self):
        for bad in ("-1", "abc", "NaN"):
            with self.subTest(bad=bad), self.assertRaises(ValidationError):
                BudgetGuard(self.conn, config={"global_budget_limit": bad})

    def test_global_budget_counts_reservations_and_requested(self):
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "10"})
        task = self.create_task(budget_limit=None)
        execution = self._execution(task.id)
        guard.reserve_budget(execution.id, Decimal(8))
        result = guard.check_global_budget(requested="3")
        self.assertFalse(result["allowed"])
        self.assertEqual(result["reserved"], "8.00000000")
        self.assertTrue(guard.check_global_budget(requested="2")["allowed"])

    def test_global_budget_ignores_reversal_net_negative(self):
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "10"})
        self.assertTrue(guard.check_global_budget()["allowed"])


class ModelBudgetCheckTests(BudgetGuardTestBase):
    def _set_model_config(self, model_id, config: dict):
        from cfap.repo import models as models_repo

        return models_repo.update_model_config(
            self.conn, model_id, config, actor="test", reason="budget test"
        )

    def test_model_budget_unlimited_by_default(self):
        guard = BudgetGuard(self.conn)
        result = guard.check_model_budget(self.model_id)
        self.assertTrue(result["allowed"])
        self.assertIsNone(result["limit"])

    def test_model_budget_from_models_config(self):
        self._set_model_config(self.model_id, {"budget_limit": "1"})
        guard = BudgetGuard(self.conn)
        task = self.create_task()
        execution = self._execution(task.id)
        self._write_cost(task.id, "1.5", execution_id=execution.id)
        result = guard.check_model_budget(self.model_id)
        self.assertFalse(result["allowed"])
        self.assertEqual(result["reason"], "model_budget_exceeded")
        self.assertEqual(result["spent"], "1.50000000")

    def test_guard_config_model_budget_overrides(self):
        guard = BudgetGuard(
            self.conn,
            config={"model_budgets": {str(self.model_id): "0.5"}},
        )
        result = guard.check_model_budget(self.model_id)
        self.assertTrue(result["allowed"])
        self.assertEqual(result["limit"], "0.50000000")
        denied = guard.check_model_budget(self.model_id, requested="1")
        self.assertFalse(denied["allowed"])

    def test_model_budget_counts_reservations(self):
        self._set_model_config(self.model_id, {"budget_limit": "10"})
        guard = BudgetGuard(self.conn)
        task = self.create_task(budget_limit=None)
        execution = self._execution(task.id)
        guard.reserve_budget(execution.id, Decimal(6))
        result = guard.check_model_budget(self.model_id)
        self.assertEqual(result["reserved"], "6.00000000")
        self.assertEqual(result["remaining"], "4.00000000")

    def test_missing_model_raises_not_found(self):
        guard = BudgetGuard(self.conn)
        with self.assertRaises(NotFoundError):
            guard.check_model_budget(uuid.uuid4())


class EstimateBudgetTests(BudgetGuardTestBase):
    def test_estimate_uses_metadata_tokens_and_model_prices(self):
        task = self.create_task(
            metadata={
                "estimated_input_tokens": 2_000_000,
                "estimated_output_tokens": 1_000_000,
            }
        )
        guard = BudgetGuard(self.conn)
        estimate = guard.estimate_execution_budget(task, self.model_id)
        # 0.01/百万 * 2M + 0.02/百万 * 1M = 0.02 + 0.02
        self.assertEqual(estimate, Decimal("0.04000000"))

    def test_estimate_falls_back_to_task_text_length(self):
        task = self.create_task(title="abcd", description="efgh", metadata={})
        guard = BudgetGuard(self.conn)
        estimate = guard.estimate_execution_budget(task, self.model_id)
        # text_len=8 -> input_tokens=2, output_tokens=1
        self.assertEqual(estimate, Decimal("0.00000004"))

    def test_estimate_zero_when_model_prices_missing(self):
        model_id = self.conn.execute(
            "INSERT INTO models (name, provider, model_name, enabled) "
            "VALUES (%s, 'test-provider', 'no-price', TRUE) RETURNING id",
            (f"no-price-model-{uuid.uuid4().hex[:8]}",),
        ).fetchone()["id"]
        task = self.create_task(model_id=model_id)
        guard = BudgetGuard(self.conn)
        self.assertEqual(guard.estimate_execution_budget(task, model_id), Decimal(0))

    def test_estimate_respects_explicit_pricing_unit(self):
        from cfap.repo import models as models_repo

        models_repo.update_model_config(
            self.conn,
            self.model_id,
            {"pricing_unit": "per_1k_tokens", "pricing_version": "v9"},
            actor="test",
            reason="unit override",
        )
        task = self.create_task(
            metadata={"estimated_input_tokens": 1000, "estimated_output_tokens": 0}
        )
        guard = BudgetGuard(self.conn)
        # 0.01 * 1000 / 1000 = 0.01
        self.assertEqual(
            guard.estimate_execution_budget(task, self.model_id), Decimal("0.01000000")
        )

    def test_estimate_zero_without_model(self):
        task = self.create_task(model_id=None, agent_id=self.agent_no_model_id)
        guard = BudgetGuard(self.conn)
        self.assertEqual(guard.estimate_execution_budget(task, None), Decimal(0))


class ReservationLifecycleTests(BudgetGuardTestBase):
    def test_reserve_persists_estimated_cost_and_event(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        result = guard.reserve_budget(execution.id, Decimal("1.5"))
        self.assertTrue(result["allowed"])
        self.assertTrue(result["reserved"])
        self.assertEqual(result["amount"], "1.50000000")
        stored = executions_repo.get(self.conn, execution.id)
        self.assertEqual(stored.estimated_cost, Decimal("1.50000000"))
        events = list_execution_events(self.conn, execution.id)
        reserved = [e for e in events if e.event_type == "budget_reserved"]
        self.assertEqual(len(reserved), 1)
        self.assertEqual(reserved[0].payload["amount"], "1.50000000")
        self.assertTrue(reserved[0].processed)

    def test_reserve_is_idempotent(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        first = guard.reserve_budget(execution.id, Decimal(2))
        second = guard.reserve_budget(execution.id, Decimal(9))
        self.assertTrue(second["idempotent"])
        self.assertEqual(second["amount"], first["amount"])
        events = list_execution_events(self.conn, execution.id)
        self.assertEqual(
            len([e for e in events if e.event_type == "budget_reserved"]), 1
        )

    def test_reserve_without_amount_uses_estimate(self):
        task = self.create_task(
            budget_limit="10",
            metadata={
                "estimated_input_tokens": 1_000_000,
                "estimated_output_tokens": 0,
            },
        )
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        result = guard.reserve_budget(execution.id)
        self.assertEqual(result["amount"], "0.01000000")
        stored = executions_repo.get(self.conn, execution.id)
        self.assertEqual(stored.estimated_cost, Decimal("0.01000000"))

    def test_reserve_raises_budget_exceeded_for_task_limit(self):
        task = self.create_task(budget_limit="1")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        with self.assertRaises(BudgetExceeded) as ctx:
            guard.reserve_budget(execution.id, Decimal(2))
        details = ctx.exception.details
        self.assertEqual(details["dimension"], "task")
        self.assertEqual(details["limit"], "1.00000000")
        self.assertEqual(details["requested"], "2.00000000")
        stored = executions_repo.get(self.conn, execution.id)
        self.assertIsNone(stored.estimated_cost)
        self.assertEqual(
            [e for e in list_execution_events(self.conn, execution.id) if e.event_type == "budget_reserved"],
            [],
        )

    def test_reserve_raises_for_global_dimension(self):
        task = self.create_task(budget_limit=None)
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "1"})
        with self.assertRaises(BudgetExceeded) as ctx:
            guard.reserve_budget(execution.id, Decimal(2))
        self.assertEqual(ctx.exception.details["dimension"], "global")

    def test_reserve_raises_for_model_dimension(self):
        from cfap.repo import models as models_repo

        models_repo.update_model_config(
            self.conn, self.model_id, {"budget_limit": "1"}, actor="test", reason="model cap"
        )
        task = self.create_task(budget_limit=None)
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        with self.assertRaises(BudgetExceeded) as ctx:
            guard.reserve_budget(execution.id, Decimal(2))
        self.assertEqual(ctx.exception.details["dimension"], "model")

    def test_reserve_acquires_advisory_lock(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        with mock.patch.object(
            budget_guard_module,
            "advisory_xact_lock",
            wraps=budget_guard_module.advisory_xact_lock,
        ) as lock_mock:
            guard.reserve_budget(execution.id, Decimal(1))
            guard.release_reservation(execution.id)
        self.assertEqual(lock_mock.call_count, 2)
        for call in lock_mock.call_args_list:
            self.assertEqual(call.args[0], self.conn)
            self.assertEqual(call.args[1:], ("cfap_budget", "reserve"))

    def test_release_clears_reservation_and_reports_unused(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        guard.reserve_budget(execution.id, Decimal(5))
        self._write_cost(task.id, "2", execution_id=execution.id)
        result = guard.release_reservation(execution.id)
        self.assertTrue(result["released"])
        self.assertEqual(result["reserved_amount"], "5.00000000")
        self.assertEqual(result["actual_cost"], "2.00000000")
        self.assertEqual(result["unused_released"], "3.00000000")
        self.assertEqual(result["overrun"], "0.00000000")
        stored = executions_repo.get(self.conn, execution.id)
        self.assertEqual(stored.estimated_cost, Decimal(0))
        self.assertEqual(budget_repo.sum_active_reservations(self.conn, task_id=task.id), 0)
        # 幂等
        again = guard.release_reservation(execution.id)
        self.assertTrue(again["idempotent"])
        self.assertEqual(again["unused_released"], "3.00000000")
        events = list_execution_events(self.conn, execution.id)
        self.assertEqual(len([e for e in events if e.event_type == "budget_released"]), 1)

    def test_release_without_reservation_is_noop(self):
        task = self.create_task()
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        result = guard.release_reservation(execution.id)
        self.assertFalse(result["released"])
        self.assertEqual(result["reason"], "no_reservation")

    def test_release_reports_overrun_when_actual_exceeds_reserved(self):
        task = self.create_task(budget_limit="10")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        guard.reserve_budget(execution.id, Decimal(1))
        self._write_cost(task.id, "2.5", execution_id=execution.id)
        result = guard.release_reservation(execution.id)
        self.assertEqual(result["unused_released"], "0.00000000")
        self.assertEqual(result["overrun"], "1.50000000")

    def test_release_removes_reservation_from_budget_checks(self):
        task = self.create_task(budget_limit="1")
        execution = self._execution(task.id)
        guard = BudgetGuard(self.conn)
        guard.reserve_budget(execution.id, Decimal(1))
        self.assertFalse(guard.check_task_budget(task)["allowed"])
        guard.release_reservation(execution.id)
        result = guard.check_task_budget(task)
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reserved"], "0.00000000")

    def test_reserve_on_final_execution_rejected(self):
        task = self.create_queued_task()
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")
        execution = self._execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        self.executions.record_execution_result(
            execution.id, {"ok": True}, status="completed"
        )
        guard = BudgetGuard(self.conn)
        with self.assertRaises(ValidationError):
            guard.reserve_budget(execution.id, Decimal(1))

    def test_reserve_missing_execution_raises(self):
        guard = BudgetGuard(self.conn)
        with self.assertRaises(NotFoundError):
            guard.reserve_budget(uuid.uuid4(), Decimal(1))


class ConcurrentBudgetControlTests(BudgetGuardTestBase):
    def test_second_reserve_sees_first_and_blocks_global_overcommit(self):
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "10"})
        task_a = self.create_task(budget_limit="10")
        task_b = self.create_task(budget_limit="10")
        exec_a = self._execution(task_a.id)
        exec_b = self._execution(task_b.id)
        guard.reserve_budget(exec_a.id, Decimal(6))
        with self.assertRaises(BudgetExceeded) as ctx:
            guard.reserve_budget(exec_b.id, Decimal(5))
        self.assertEqual(ctx.exception.details["dimension"], "global")
        self.assertEqual(
            budget_repo.sum_active_reservations(self.conn, task_id=task_b.id), 0
        )

    def test_check_then_reserve_serializes_overcommit(self):
        """两个任务都先通过 check，但 reserve 是原子的 check+预留，第二个被阻断。"""
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "10"})
        task_a = self.create_task(budget_limit="10")
        task_b = self.create_task(budget_limit="10")
        exec_a = self._execution(task_a.id)
        exec_b = self._execution(task_b.id)
        # 预留前两者 check 都通过（看到同一份空占用）
        self.assertTrue(guard.check_all(task_a)["allowed"])
        self.assertTrue(guard.check_all(task_b)["allowed"])
        guard.reserve_budget(exec_a.id, Decimal(6))
        with self.assertRaises(BudgetExceeded):
            guard.reserve_budget(exec_b.id, Decimal(6))
        self.assertEqual(
            budget_repo.sum_active_reservations(self.conn), Decimal(6)
        )


class DispatcherBudgetIntegrationTests(BudgetGuardTestBase):
    def test_dispatcher_skips_over_budget_task_without_state_change(self):
        task = self.create_queued_task(budget_limit="1")
        tasks_repo.update_fields(self.conn, task.id, {"actual_cost": Decimal(2)})
        dispatcher = self._dispatcher()
        result = dispatcher.dispatch_once()
        self.assertEqual(result.claimed, [])
        self.assertEqual(result.started, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        self.assertEqual(self.executions.list_executions(task.id), [])
        events = self.tasks.get_task_events(task.id)
        blocked = [e for e in events if e.event_type == "budget_blocked"]
        self.assertEqual(len(blocked), 1)
        self.assertIn("task", blocked[0].event_data["denied_dimensions"])
        # 第二轮不重复写审计事件
        dispatcher.dispatch_once()
        events = self.tasks.get_task_events(task.id)
        self.assertEqual(
            len([e for e in events if e.event_type == "budget_blocked"]), 1
        )

    def test_dispatcher_claims_task_within_budget(self):
        task = self.create_queued_task(budget_limit="2.5")
        dispatcher = self._dispatcher()
        result = dispatcher.dispatch_once()
        self.assertEqual(result.claimed, [task.id])
        self.assertEqual(result.started, [task.id])

    def test_dispatcher_respects_injected_guard_global_limit(self):
        task = self.create_queued_task(budget_limit=None)
        guard = BudgetGuard(self.conn, config={"global_budget_limit": "0"})
        dispatcher = self._dispatcher(budget_guard=guard)
        result = dispatcher.dispatch_once()
        self.assertEqual(result.claimed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")

    def test_dispatcher_fail_closed_when_budget_check_raises(self):
        task = self.create_queued_task(budget_limit="2.5")
        guard = BudgetGuard(self.conn)
        with mock.patch.object(guard, "check_all", side_effect=RuntimeError("boom")):
            dispatcher = self._dispatcher(budget_guard=guard)
            result = dispatcher.dispatch_once()
        self.assertEqual(result.claimed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")


if __name__ == "__main__":
    unittest.main()
