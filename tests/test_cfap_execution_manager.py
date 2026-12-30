"""ExecutionManager 测试（CFAP-03 §3 / CFAP-02 §3.2 §4.4）。"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.errors import (
    ConflictError,
    ExecutionClosed,
    IdempotencyConflict,
    InvalidTransition,
    LeaseLost,
    NotFoundError,
    ValidationError,
)
from cfap.repo import events as events_repo


class ExecutionCreateTests(CfapDBTestCase):
    def test_create_execution_fields_and_snapshot(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)

        self.assertEqual(execution.task_id, task.id)
        self.assertEqual(execution.execution_no, 1)
        self.assertEqual(execution.status, "created")
        self.assertRegex(execution.execution_code, r"^CFAP-EXEC-\d{6}$")
        self.assertEqual(execution.runtime_type, "openma")
        self.assertEqual(execution.agent_id, self.agent_id)
        self.assertEqual(execution.model_id, self.model_id)
        self.assertEqual(execution.executor_id, self.executor_id)
        self.assertEqual(execution.idempotency_key, f"{task.id}:1")
        self.assertIsNone(execution.retry_of)
        self.assertIsNone(execution.output)
        self.assertIsNone(execution.error_code)
        self.assertIsNone(execution.started_at)
        self.assertIsNone(execution.finished_at)
        self.assertIsNotNone(execution.created_at)

        snapshot = execution.input_snapshot
        self.assertEqual(snapshot["task_id"], str(task.id))
        self.assertEqual(snapshot["task_code"], task.task_code)
        self.assertEqual(snapshot["title"], task.title)
        self.assertEqual(snapshot["task_type"], "coding")
        self.assertEqual(snapshot["budget_limit"], "2.50000000")
        self.assertEqual(snapshot["execution_config"], {"workspace": "/tmp/cfap-test"})
        self.assertEqual(snapshot["approval_policy"], {})
        self.assertEqual(snapshot["agent_id"], str(self.agent_id))
        self.assertEqual(snapshot["executor_id"], str(self.executor_id))
        self.assertIn("snapshot_at", snapshot)

        # 事件：execution_events 有 created；task_events 有 execution_created
        exec_events = self.executions.get_execution_events(execution.id)
        self.assertEqual([e.event_type for e in exec_events], ["execution_created"])
        self.assertTrue(exec_events[0].processed)
        task_events = self.tasks.get_task_events(task.id)
        self.assertEqual([e.event_type for e in task_events][-1], "execution_created")
        self.assertEqual(task_events[-1].event_data["execution_no"], 1)

    def test_create_execution_snapshot_prefers_explicit_snapshot(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(
            task.id, input_snapshot={"custom": {"prompt": "hi"}}
        )
        self.assertEqual(execution.input_snapshot, {"custom": {"prompt": "hi"}})

    def test_create_execution_resolves_agent_default_model(self):
        # Agent 配置了 default_model_id 且 Task 未指定 model → 回落到 Agent 默认模型
        task = self.create_task(model_id=None, agent_id=self.agent_id)
        execution = self.executions.create_execution(task.id)
        self.assertEqual(execution.model_id, self.model_id)
        # Agent 也没有默认模型 → model_id 为空（模型路由在 P3 才强制）
        no_model_task = self.create_task(model_id=None, agent_id=self.agent_no_model_id)
        no_model_execution = self.executions.create_execution(no_model_task.id)
        self.assertIsNone(no_model_execution.model_id)

    def test_one_task_many_executions_increment_execution_no(self):
        task = self.create_queued_task()
        e1 = self.executions.create_execution(task.id)
        e2 = self.executions.create_execution(task.id)
        e3 = self.executions.create_execution(task.id)
        self.assertEqual([e1.execution_no, e2.execution_no, e3.execution_no], [1, 2, 3])
        self.assertEqual(len({e1.id, e2.id, e3.id}), 3)
        listed = self.executions.list_executions(task.id)
        self.assertEqual([e.execution_no for e in listed], [1, 2, 3])
        self.assertEqual([e.idempotency_key for e in listed], [f"{task.id}:1", f"{task.id}:2", f"{task.id}:3"])

    def test_retry_creates_new_execution_with_retry_of(self):
        task = self.create_running_task()
        first = self.executions.create_execution(task.id)
        self.executions.update_execution_status(first.id, "submitted")
        self.executions.update_execution_status(first.id, "running")
        failed = self.executions.record_execution_error(
            first.id, "E_BOOM", "first attempt failed", status="failed"
        )
        self.assertEqual(failed.status, "failed")
        self.assertEqual(failed.error_code, "E_BOOM")

        retry = self.executions.retry_execution(first.id)
        self.assertEqual(retry.execution_no, 2)
        self.assertEqual(retry.retry_of, first.id)
        self.assertEqual(retry.status, "created")
        self.assertNotEqual(retry.id, first.id)
        # 原 Execution 未被覆盖
        original = self.executions.get_execution(first.id)
        self.assertEqual(original.status, "failed")
        self.assertEqual(original.error_code, "E_BOOM")
        # Task 重试次数累加
        self.assertEqual(self.tasks.get_task(task.id).retry_count, 1)

    def test_create_execution_with_retry_of_directly(self):
        task = self.create_queued_task()
        first = self.executions.create_execution(task.id)
        retry = self.executions.create_execution(task.id, retry_of=first.id)
        self.assertEqual(retry.retry_of, first.id)
        self.assertEqual(retry.execution_no, 2)

    def test_retry_respects_max_retries(self):
        task = self.create_queued_task(max_retries=1)
        first = self.executions.create_execution(task.id)
        second = self.executions.retry_execution(first.id)
        self.assertEqual(self.tasks.get_task(task.id).retry_count, 1)
        with self.assertRaises(ValidationError):
            self.executions.retry_execution(second.id)
        self.assertEqual(len(self.executions.list_executions(task.id)), 2)

    def test_retry_of_validation(self):
        task = self.create_queued_task()
        other_task = self.create_queued_task()
        other_execution = self.executions.create_execution(other_task.id)
        with self.assertRaises(ValidationError):
            self.executions.create_execution(task.id, retry_of=other_execution.id)
        with self.assertRaises(NotFoundError):
            self.executions.create_execution(task.id, retry_of=uuid.uuid4())
        with self.assertRaises(NotFoundError):
            self.executions.retry_execution(uuid.uuid4())

    def test_create_execution_idempotency_key(self):
        task = self.create_queued_task()
        first = self.executions.create_execution(task.id, idempotency_key="submit-op-1")
        again = self.executions.create_execution(task.id, idempotency_key="submit-op-1")
        self.assertEqual(first.id, again.id)
        self.assertEqual(again.execution_no, 1)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(len(self.executions.get_execution_events(first.id)), 1)

        other_task = self.create_queued_task()
        with self.assertRaises(IdempotencyConflict):
            self.executions.create_execution(other_task.id, idempotency_key="submit-op-1")

    def test_create_execution_idempotency_key_validation(self):
        task = self.create_queued_task()
        with self.assertRaises(ValidationError):
            self.executions.create_execution(task.id, idempotency_key="")
        with self.assertRaises(ValidationError):
            self.executions.create_execution(task.id, idempotency_key="k" * 129)
        with self.assertRaises(ValidationError):
            self.executions.create_execution(task.id, input_snapshot=["not", "a", "mapping"])

    def test_create_execution_on_missing_task(self):
        with self.assertRaises(NotFoundError):
            self.executions.create_execution(uuid.uuid4())


class ExecutionQueryTests(CfapDBTestCase):
    def test_get_list_and_not_found(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        self.assertEqual(self.executions.get_execution(execution.id).id, execution.id)
        with self.assertRaises(NotFoundError):
            self.executions.get_execution(uuid.uuid4())
        with self.assertRaises(NotFoundError):
            self.executions.list_executions(uuid.uuid4())
        with self.assertRaises(NotFoundError):
            self.executions.get_execution_events(uuid.uuid4())

    def test_list_executions_empty_for_task_without_execution(self):
        task = self.create_task()
        self.assertEqual(self.executions.list_executions(task.id), [])


class ExecutionStatusTests(CfapDBTestCase):
    def test_valid_status_lifecycle_sets_timestamps_and_events(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)

        submitted = self.executions.update_execution_status(execution.id, "submitted")
        self.assertEqual(submitted.status, "submitted")
        self.assertIsNone(submitted.started_at)

        running = self.executions.update_execution_status(execution.id, "running")
        self.assertEqual(running.status, "running")
        self.assertIsNotNone(running.started_at)
        self.assertIsNone(running.finished_at)

        waiting = self.executions.update_execution_status(execution.id, "waiting")
        self.assertEqual(waiting.status, "waiting")
        resumed = self.executions.update_execution_status(execution.id, "running")
        self.assertEqual(resumed.status, "running")
        self.assertEqual(resumed.started_at, running.started_at)

        completed = self.executions.update_execution_status(
            execution.id, "completed", output={"answer": 42}
        )
        self.assertEqual(completed.status, "completed")
        self.assertIsNotNone(completed.finished_at)
        self.assertEqual(completed.output, {"answer": 42})

        events = self.executions.get_execution_events(execution.id)
        status_events = [e for e in events if e.event_type == "status_changed"]
        self.assertEqual(len(status_events), 5)
        self.assertEqual(status_events[0].payload["from_status"], "created")
        self.assertEqual(status_events[0].payload["to_status"], "submitted")
        for event in status_events:
            self.assertTrue(event.processed)
            self.assertTrue(event.runtime_event_id.startswith("cfap:internal:status_changed:"))

    def test_invalid_transition_rejected_without_side_effects(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        event_count = len(self.executions.get_execution_events(execution.id))
        with self.assertRaises(InvalidTransition) as ctx:
            self.executions.update_execution_status(execution.id, "completed")
        self.assertEqual(ctx.exception.entity, "execution")
        self.assertEqual(ctx.exception.from_status, "created")
        self.assertEqual(ctx.exception.to_status, "completed")
        self.assertEqual(self.executions.get_execution(execution.id).status, "created")
        self.assertEqual(len(self.executions.get_execution_events(execution.id)), event_count)

    def test_unknown_status_rejected(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        with self.assertRaises(InvalidTransition):
            self.executions.update_execution_status(execution.id, "bogus")
        with self.assertRaises(ValidationError):
            self.executions.update_execution_status(execution.id, "")

    def test_update_missing_execution(self):
        with self.assertRaises(NotFoundError):
            self.executions.update_execution_status(uuid.uuid4(), "submitted")

    def test_no_status_update_on_final_execution(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        self.executions.update_execution_status(execution.id, "completed")
        for status in ("failed", "running", "cancelled", "completed"):
            with self.subTest(status=status):
                with self.assertRaises(InvalidTransition):
                    self.executions.update_execution_status(execution.id, status)
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")

    def test_runtime_event_id_dedup(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")

        done = self.executions.update_execution_status(
            execution.id, "completed", runtime_event_id="rt-evt-1"
        )
        self.assertEqual(done.status, "completed")
        event_count = len(self.executions.get_execution_events(execution.id))

        # 同一 runtime_event_id 重放：幂等返回，不再追加事件，也不改状态
        replay = self.executions.update_execution_status(
            execution.id, "failed", runtime_event_id="rt-evt-1"
        )
        self.assertEqual(replay.status, "completed")
        self.assertEqual(len(self.executions.get_execution_events(execution.id)), event_count)
        with_runtime_id = [
            e
            for e in self.executions.get_execution_events(execution.id)
            if e.runtime_event_id == "rt-evt-1"
        ]
        self.assertEqual(len(with_runtime_id), 1)

        replay_same = self.executions.update_execution_status(
            execution.id, "completed", runtime_event_id="rt-evt-1"
        )
        self.assertEqual(replay_same.status, "completed")
        self.assertEqual(len(self.executions.get_execution_events(execution.id)), event_count)

    def test_runtime_event_metadata_persisted(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(
            execution.id,
            "running",
            runtime_event_id="rt-evt-meta",
            sequence_no=7,
            event_cursor="cur-1",
            event_payload={"source": "openma"},
            runtime_execution_id="runtime-exec-1",
        )
        events = [
            e
            for e in self.executions.get_execution_events(execution.id)
            if e.runtime_event_id == "rt-evt-meta"
        ]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].sequence_no, 7)
        self.assertEqual(events[0].event_cursor, "cur-1")
        self.assertEqual(events[0].payload["source"], "openma")
        self.assertEqual(events[0].payload["to_status"], "running")
        self.assertEqual(
            self.executions.get_execution(execution.id).runtime_execution_id, "runtime-exec-1"
        )

    def test_status_and_event_same_transaction_rollback(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        event_count = len(self.executions.get_execution_events(execution.id))
        with mock.patch(
            "cfap.repo.events.append_execution_event",
            side_effect=RuntimeError("event write failed"),
        ), self.assertRaises(RuntimeError):
            self.executions.update_execution_status(execution.id, "completed")
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")
        self.assertEqual(
            len(self.executions.get_execution_events(execution.id)), event_count
        )

    def test_status_update_with_lease_token(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        lease = self.leases.acquire(task.id, "dispatcher-1")
        with self.assertRaises(LeaseLost):
            self.executions.update_execution_status(
                execution.id, "running", lease_token=uuid.uuid4()
            )
        self.assertEqual(self.executions.get_execution(execution.id).status, "submitted")
        running = self.executions.update_execution_status(
            execution.id, "running", lease_token=lease.lease_token
        )
        self.assertEqual(running.status, "running")

    def test_release_lease_then_old_token_rejected(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        old_lease = self.leases.acquire(task.id, "dispatcher-1")
        self.leases.release(task.id, old_lease.lease_token)
        new_lease = self.leases.acquire(task.id, "dispatcher-2")
        with self.assertRaises(LeaseLost):
            self.executions.update_execution_status(
                execution.id, "running", lease_token=old_lease.lease_token
            )
        ok = self.executions.update_execution_status(
            execution.id, "running", lease_token=new_lease.lease_token
        )
        self.assertEqual(ok.status, "running")


class ExecutionResultErrorTests(CfapDBTestCase):
    def _running_execution(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        return self.executions.update_execution_status(execution.id, "running")

    def test_record_result_without_status(self):
        execution = self._running_execution()
        updated = self.executions.record_execution_result(execution.id, {"summary": "done"})
        self.assertEqual(updated.output, {"summary": "done"})
        self.assertEqual(updated.status, "running")
        events = self.executions.get_execution_events(execution.id)
        self.assertEqual(events[-1].event_type, "result_recorded")
        self.assertTrue(events[-1].processed)
        # 状态推进后进入终态
        completed = self.executions.update_execution_status(execution.id, "completed")
        self.assertEqual(completed.status, "completed")
        self.assertEqual(completed.output, {"summary": "done"})

    def test_record_result_duplicate_runtime_event_does_not_overwrite_output(self):
        execution = self._running_execution()
        first = self.executions.record_execution_result(
            execution.id, {"v": 1}, runtime_event_id="evt-dup-result"
        )
        self.assertEqual(first.output, {"v": 1})
        # 同一 runtime_event_id 重放（不同 output）：事件去重命中 → 原样返回，不覆盖
        replay = self.executions.record_execution_result(
            execution.id, {"v": 2}, runtime_event_id="evt-dup-result"
        )
        self.assertEqual(replay.output, {"v": 1})
        self.assertEqual(self.executions.get_execution(execution.id).output, {"v": 1})
        events = [
            e for e in self.executions.get_execution_events(execution.id)
            if e.runtime_event_id == "evt-dup-result"
        ]
        self.assertEqual(len(events), 1)
        self.assertTrue(events[0].processed)

    def test_record_error_duplicate_runtime_event_does_not_overwrite_error(self):
        execution = self._running_execution()
        first = self.executions.record_execution_error(
            execution.id, "E1", "first", runtime_event_id="evt-dup-error"
        )
        self.assertEqual(first.error_code, "E1")
        replay = self.executions.record_execution_error(
            execution.id, "E2", "second", runtime_event_id="evt-dup-error"
        )
        self.assertEqual(replay.error_code, "E1")
        self.assertEqual(replay.error_message, "first")
        events = [
            e for e in self.executions.get_execution_events(execution.id)
            if e.runtime_event_id == "evt-dup-error"
        ]
        self.assertEqual(len(events), 1)

    def test_update_execution_status_normalizes_output_jsonb(self):
        execution = self._running_execution()
        marker = uuid.uuid4()
        completed = self.executions.update_execution_status(
            execution.id,
            "completed",
            output={"cost": Decimal("0.0021"), "id": marker},
        )
        self.assertEqual(completed.output, {"cost": "0.0021", "id": str(marker)})

    def test_transition_actor_is_persisted_in_event_payload(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted", actor="planner")
        self.executions.update_execution_status(execution.id, "running", actor="worker-7")
        events = self.executions.get_execution_events(execution.id)
        self.assertEqual(events[-1].payload.get("actor"), "worker-7")
        self.assertEqual(events[-1].payload.get("to_status"), "running")
        self.assertEqual(events[-2].payload.get("actor"), "planner")

    def test_execution_closed_is_conflict_error(self):
        self.assertTrue(issubclass(ExecutionClosed, ConflictError))
        self.assertEqual(ExecutionClosed.code, 10003)
        self.assertEqual(ExecutionClosed.code, ConflictError.code)

    def test_record_result_with_status_transitions_atomically(self):
        execution = self._running_execution()
        completed = self.executions.record_execution_result(
            execution.id, {"ok": True}, status="completed"
        )
        self.assertEqual(completed.status, "completed")
        self.assertEqual(completed.output, {"ok": True})
        self.assertIsNotNone(completed.finished_at)
        events = self.executions.get_execution_events(execution.id)
        self.assertEqual(events[-1].event_type, "result_recorded")
        self.assertEqual(events[-1].payload["to_status"], "completed")

    def test_record_result_on_final_execution(self):
        execution = self._running_execution()
        completed = self.executions.record_execution_result(
            execution.id, {"ok": True}, status="completed"
        )
        # 相同结果幂等返回
        same = self.executions.record_execution_result(execution.id, {"ok": True})
        self.assertEqual(same.id, completed.id)
        self.assertEqual(same.output, {"ok": True})
        # 不同结果不得覆盖终态 Execution
        with self.assertRaises(ExecutionClosed):
            self.executions.record_execution_result(execution.id, {"ok": False})
        with self.assertRaises(ExecutionClosed):
            self.executions.record_execution_result(
                execution.id, {"ok": True}, status="failed"
            )
        self.assertEqual(self.executions.get_execution(execution.id).output, {"ok": True})

    def test_record_error_without_and_with_status(self):
        execution = self._running_execution()
        errored = self.executions.record_execution_error(
            execution.id, "E_RUNTIME", "runtime exploded"
        )
        self.assertEqual(errored.status, "running")
        self.assertEqual(errored.error_code, "E_RUNTIME")
        self.assertEqual(errored.error_message, "runtime exploded")
        self.assertEqual(
            self.executions.get_execution_events(execution.id)[-1].event_type, "error_recorded"
        )
        failed = self.executions.record_execution_error(
            execution.id, "E_RUNTIME", "runtime exploded", status="failed"
        )
        self.assertEqual(failed.status, "failed")
        self.assertIsNotNone(failed.finished_at)
        self.assertEqual(failed.error_code, "E_RUNTIME")

    def test_record_error_on_final_execution(self):
        execution = self._running_execution()
        failed = self.executions.record_execution_error(
            execution.id, "E_TIMEOUT", "timed out", status="failed"
        )
        self.assertEqual(failed.status, "failed")
        same = self.executions.record_execution_error(execution.id, "E_TIMEOUT", "timed out")
        self.assertEqual(same.error_code, "E_TIMEOUT")
        with self.assertRaises(ExecutionClosed):
            self.executions.record_execution_error(execution.id, "E_OTHER", "other")
        with self.assertRaises(ExecutionClosed):
            self.executions.record_execution_error(
                execution.id, "E_TIMEOUT", "timed out", status="completed"
            )

    def test_record_error_validation(self):
        execution = self._running_execution()
        with self.assertRaises(ValidationError):
            self.executions.record_execution_error(execution.id, "", "empty code")
        with self.assertRaises(ValidationError):
            self.executions.record_execution_error(execution.id, "x" * 65, "too long")
        with self.assertRaises(ValidationError):
            self.executions.record_execution_error(execution.id, "E_X", 123)
        with self.assertRaises(NotFoundError):
            self.executions.record_execution_error(uuid.uuid4(), "E_X", "missing")
        with self.assertRaises(NotFoundError):
            self.executions.record_execution_result(uuid.uuid4(), {"x": 1})

    def test_record_result_lease_token_required_when_provided(self):
        execution = self._running_execution()
        with self.assertRaises(LeaseLost):
            self.executions.record_execution_result(
                execution.id, {"x": 1}, lease_token=uuid.uuid4()
            )
        with self.assertRaises(LeaseLost):
            self.executions.record_execution_error(
                execution.id, "E_X", "x", lease_token=uuid.uuid4()
            )


class ExecutionCancelRecoverTests(CfapDBTestCase):
    def _running_execution(self):
        task = self.create_running_task()
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        return self.executions.update_execution_status(execution.id, "running")

    def test_cancel_execution_flow(self):
        execution = self._running_execution()
        cancelling = self.executions.cancel_execution(execution.id)
        self.assertEqual(cancelling.status, "cancelling")
        # 未确认时保持 cancelling
        unchanged = self.executions.cancel_execution(execution.id)
        self.assertEqual(unchanged.status, "cancelling")
        cancelled = self.executions.cancel_execution(execution.id, confirmed=True)
        self.assertEqual(cancelled.status, "cancelled")
        self.assertIsNotNone(cancelled.finished_at)
        # 幂等：已取消再次取消
        again = self.executions.cancel_execution(execution.id)
        self.assertEqual(again.status, "cancelled")

    def test_cancel_can_complete_via_update_status(self):
        execution = self._running_execution()
        self.executions.cancel_execution(execution.id)
        cancelled = self.executions.update_execution_status(execution.id, "cancelled")
        self.assertEqual(cancelled.status, "cancelled")

    def test_cancel_rejected_for_created_submitted_completed(self):
        task = self.create_queued_task()
        created = self.executions.create_execution(task.id)
        with self.assertRaises(InvalidTransition):
            self.executions.cancel_execution(created.id)
        self.executions.update_execution_status(created.id, "submitted")
        with self.assertRaises(InvalidTransition):
            self.executions.cancel_execution(created.id)
        self.executions.update_execution_status(created.id, "running")
        self.executions.update_execution_status(created.id, "completed")
        with self.assertRaises(InvalidTransition):
            self.executions.cancel_execution(created.id)
        self.assertEqual(self.executions.get_execution(created.id).status, "completed")

    def test_cancel_missing_execution(self):
        with self.assertRaises(NotFoundError):
            self.executions.cancel_execution(uuid.uuid4())

    def test_recover_execution_flow(self):
        execution = self._running_execution()
        interrupted = self.executions.update_execution_status(execution.id, "interrupted")
        self.assertEqual(interrupted.status, "interrupted")
        pending = self.executions.recover_execution(execution.id)
        self.assertEqual(pending.status, "recovery_pending")
        # outcome 未定时保持等待对账
        self.assertEqual(self.executions.recover_execution(execution.id).status, "recovery_pending")
        resumed = self.executions.recover_execution(execution.id, outcome="running")
        self.assertEqual(resumed.status, "running")

    def test_recover_execution_outcome_failed(self):
        execution = self._running_execution()
        self.executions.update_execution_status(execution.id, "interrupted")
        self.executions.recover_execution(execution.id)
        failed = self.executions.recover_execution(execution.id, outcome="failed")
        self.assertEqual(failed.status, "failed")
        self.assertIsNotNone(failed.finished_at)

    def test_recover_execution_invalid_states_and_outcome(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        with self.assertRaises(InvalidTransition):
            self.executions.recover_execution(execution.id)
        with self.assertRaises(NotFoundError):
            self.executions.recover_execution(uuid.uuid4())
        running = self._running_execution()
        self.executions.update_execution_status(running.id, "interrupted")
        self.executions.recover_execution(running.id)
        with self.assertRaises(ValidationError):
            self.executions.recover_execution(running.id, outcome="completed")


class ExecutionSnapshotImmutabilityTests(CfapDBTestCase):
    def test_input_snapshot_not_modifiable_through_repo(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        snapshot_before = execution.input_snapshot
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        self.executions.record_execution_result(execution.id, {"x": 1})
        self.executions.update_execution_status(execution.id, "completed")
        after = self.executions.get_execution(execution.id)
        self.assertEqual(after.input_snapshot, snapshot_before)

        from cfap.repo import executions as executions_repo

        with self.assertRaises(ValidationError):
            executions_repo.update_fields(self.conn, execution.id, {"input_snapshot": {"hacked": True}})
        with self.assertRaises(ValidationError):
            executions_repo.update_fields(self.conn, execution.id, {"execution_no": 99})
        with self.assertRaises(ValidationError):
            executions_repo.update_fields(self.conn, execution.id, {"idempotency_key": "hacked"})

    def test_repo_jsonb_fields_normalize_jsonable_values(self):
        from cfap.repo import executions as executions_repo

        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        marker = uuid.uuid4()
        updated = executions_repo.update_fields(
            self.conn,
            execution.id,
            {"output": {"cost": Decimal("1.5"), "id": marker}},
        )
        self.assertEqual(updated.output, {"cost": "1.5", "id": str(marker)})

    def test_task_events_include_execution_created_per_execution(self):
        task = self.create_queued_task()
        self.executions.create_execution(task.id)
        self.executions.create_execution(task.id)
        created_events = [
            e for e in events_repo.list_task_events(self.conn, task.id)
            if e.event_type == "execution_created"
        ]
        self.assertEqual([e.event_data["execution_no"] for e in created_events], [1, 2])


if __name__ == "__main__":
    unittest.main()
