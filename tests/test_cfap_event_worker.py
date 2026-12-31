"""Event Worker 测试（CFAP-03 §6 / CFAP-02 §3.8 §6 / CFAP-05 §5.4）。

覆盖：校验、持久化、按 (execution_id, runtime_event_id) 去重、事件映射、
model_usages 落库与去重、终态驱动（completed/failed/cancelled）、乱序/迟到保护、
处理失败保留与重试、process_event 幂等、process_pending、reconcile_events。
全部使用内存 fake adapter，不联网。
"""

from __future__ import annotations

import contextlib
import os
import sys
import time
import unittest
import uuid
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap import db as cfap_db
from cfap import event_worker as event_worker_module
from cfap.errors import RuntimeUnavailable, ValidationError
from cfap.event_worker import EventWorker, _derive_runtime_event_id
from cfap.repo import cost as cost_repo
from cfap.repo import events as events_repo
from cfap.repo import executions as executions_repo


def _event(event_type: str, event_id: str | None = None, **fields) -> dict:
    event = {"type": event_type}
    if event_id is not None:
        event["id"] = event_id
    event.update(fields)
    return event


def _ts(second: int) -> str:
    return f"2026-12-30T00:00:{second:02d}Z"


class _ListEventsAdapter:
    """只实现 EventWorker.reconcile_events 需要的 list_events 的内存 fake。"""

    def __init__(self, events=None, *, error=None):
        self.events = list(events or [])
        self.error = error
        self.calls = []

    def list_events(self, runtime_execution_id, cursor=None):
        self.calls.append((runtime_execution_id, cursor))
        if self.error is not None:
            raise self.error
        return list(self.events)


class EventWorkerTestBase(CfapDBTestCase):
    def _running_execution(self, **task_overrides):
        task = self.create_queued_task(**task_overrides)
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        execution = self.executions.update_execution_status(execution.id, "running")
        return task, execution

    def _worker(self, adapter=None):
        return EventWorker(self.conn, adapter=adapter)

    def _receive_and_process(self, worker, execution_id, event):
        stored = worker.receive_event(execution_id, event)
        self.assertIsNotNone(stored)
        return stored, worker.process_event(stored.id)

    def _usages(self, execution_id):
        return cost_repo.list_model_usages(self.conn, execution_id=execution_id)


class EventWorkerValidationAndPersistenceTests(EventWorkerTestBase):
    def test_validate_event_rejects_invalid_and_accepts_unknown_type(self):
        worker = self._worker()
        invalid = [
            "not-a-mapping",
            {},
            {"type": ""},
            {"type": 123},
            {"type": "x" * 65},
            {"type": "user.message", "id": 123},
            {"type": "user.message", "id": ""},
            {"type": "user.message", "id": "x" * 256},
            {"type": "user.message", "sequence": True},
            {"type": "user.message", "sequence": "not-an-int"},
            {"type": "span.model_request_end", "model_usage": "bad"},
            {"type": "session.usage", "usage": []},
            {"type": "session.status_idle", "stop_reason": "end_turn"},
            {"type": "session.error", "error": "boom"},
        ]
        for bad in invalid:
            with self.subTest(bad=repr(bad)), self.assertRaises(ValidationError):
                worker.validate_event(bad)
        # 未知事件类型是合法的（只记录，不报错）
        worker.validate_event({"type": "custom.unknown.event", "foo": 1})

    def test_receive_event_persists_raw_payload_and_dedupes_by_runtime_event_id(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        event = _event(
            "user.message",
            f"sevt-{uuid.uuid4().hex}",
            content=[{"type": "text", "text": "hello"}],
            processed_at=_ts(1),
        )

        first = worker.receive_event(execution.id, event)
        self.assertIsNotNone(first)
        self.assertEqual(first.execution_id, execution.id)
        self.assertEqual(first.event_type, "user_message")
        self.assertEqual(first.runtime_event_id, event["id"])
        self.assertEqual(first.payload, event)
        self.assertFalse(first.processed)
        self.assertIsNone(first.processed_at)

        duplicate = worker.receive_event(execution.id, event)
        self.assertIsNone(duplicate)
        rows = [
            e
            for e in events_repo.list_execution_events(self.conn, execution.id)
            if e.runtime_event_id == event["id"]
        ]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].payload, event)

    def test_runtime_event_id_fallback_is_stable(self):
        _task, execution = self._running_execution()
        worker = self._worker()

        seq_a = worker.receive_event(
            execution.id, {"type": "agent.tool_use", "sequence": 2, "name": "bash"}
        )
        seq_b = worker.receive_event(
            execution.id, {"type": "agent.tool_use", "sequence": 3, "name": "read"}
        )
        seq_dup = worker.receive_event(
            execution.id, {"type": "agent.tool_use", "sequence": 2, "name": "ignored"}
        )
        self.assertEqual(seq_a.runtime_event_id, "gen:agent.tool_use:seq:2")
        self.assertEqual(seq_b.runtime_event_id, "gen:agent.tool_use:seq:3")
        self.assertIsNone(seq_dup)

        at_a = worker.receive_event(
            execution.id,
            {
                "type": "session.usage",
                "processed_at": _ts(5),
                "usage": {"input_tokens": 1, "output_tokens": 1},
            },
        )
        at_dup = worker.receive_event(
            execution.id,
            {
                "type": "session.usage",
                "processed_at": _ts(5),
                "usage": {"input_tokens": 1, "output_tokens": 1},
            },
        )
        self.assertEqual(at_a.runtime_event_id, f"gen:session.usage:at:{_ts(5)}")
        self.assertIsNone(at_dup)

        sha_a = worker.receive_event(execution.id, {"type": "weird.type", "value": 1})
        sha_dup = worker.receive_event(execution.id, {"type": "weird.type", "value": 1})
        self.assertTrue(sha_a.runtime_event_id.startswith("gen:weird.type:sha:"))
        self.assertIsNone(sha_dup)

    def test_receive_event_with_processed_true_is_not_reprocessed(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        stored = worker.receive_event(
            execution.id,
            _event("user.message", f"sevt-{uuid.uuid4().hex}", processed_at=_ts(1)),
            processed=True,
        )
        self.assertTrue(stored.processed)
        result = worker.process_event(stored.id)
        self.assertEqual(result["status"], "already_processed")
        self.assertTrue(result["processed"])
        self.assertFalse(result["applied"])


class EventWorkerMappingTests(EventWorkerTestBase):
    def test_record_only_events_map_to_cfap_event_types_without_status_change(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        cases = [
            ("user.message", "user_message"),
            ("session.status_running", "session_running"),
            ("agent.tool_use", "tool_called"),
            ("user.tool_result", "tool_completed"),
            ("agent.tool_result", "tool_completed"),
            ("span.model_request_start", "model_called"),
            ("agent.message", "agent_message"),
        ]
        for index, (raw_type, expected_type) in enumerate(cases):
            with self.subTest(raw_type=raw_type):
                stored, result = self._receive_and_process(
                    worker,
                    execution.id,
                    _event(
                        raw_type,
                        f"sevt-{raw_type}-{index}",
                        processed_at=_ts(index + 1),
                    ),
                )
                self.assertEqual(stored.event_type, expected_type)
                self.assertEqual(result["status"], "processed")
                self.assertTrue(result["processed"])
                self.assertEqual(
                    self.executions.get_execution(execution.id).status, "running"
                )
        self.assertEqual(self._usages(execution.id), [])

    def test_unknown_event_type_is_recorded_with_original_type_and_no_status_change(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        stored, result = self._receive_and_process(
            worker,
            execution.id,
            _event("custom.unknown.event", "sevt-unknown", processed_at=_ts(1)),
        )
        self.assertEqual(stored.event_type, "custom.unknown.event")
        self.assertEqual(result["status"], "processed")
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")
        actions = result["actions"]
        self.assertTrue(any(a.get("action") == "recorded_unknown" for a in actions))

    def test_model_request_end_records_runtime_reported_usage(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        event_id = f"sevt-{uuid.uuid4().hex}"
        stored, result = self._receive_and_process(
            worker,
            execution.id,
            _event(
                "span.model_request_end",
                event_id,
                processed_at=_ts(2),
                model_usage={
                    "input_tokens": 12,
                    "output_tokens": 7,
                    "cached_input_tokens": 2,
                },
            ),
        )
        self.assertEqual(stored.event_type, "model_completed")
        self.assertEqual(result["status"], "processed")
        usages = self._usages(execution.id)
        self.assertEqual(len(usages), 1)
        usage = usages[0]
        self.assertEqual(usage.model_id, self.model_id)
        self.assertEqual(usage.input_tokens, 12)
        self.assertEqual(usage.output_tokens, 7)
        self.assertEqual(usage.cached_input_tokens, 2)
        self.assertEqual(usage.usage_source, "runtime_reported")
        self.assertEqual(usage.provider_request_id, event_id)
        self.assertEqual(
            usage.raw_usage,
            {"input_tokens": 12, "output_tokens": 7, "cached_input_tokens": 2},
        )
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")

        # 同一 event_id 再处理：幂等，不重复落 usage
        again = worker.process_event(stored.id)
        self.assertEqual(again["status"], "already_processed")
        self.assertEqual(len(self._usages(execution.id)), 1)
        self.assertIsNone(worker.receive_event(execution.id, stored.payload))

    def test_model_request_end_without_usage_records_unknown_source(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        _stored, result = self._receive_and_process(
            worker,
            execution.id,
            _event(
                "span.model_request_end",
                f"sevt-{uuid.uuid4().hex}",
                processed_at=_ts(1),
            ),
        )
        self.assertEqual(result["status"], "processed")
        usages = self._usages(execution.id)
        self.assertEqual(len(usages), 1)
        self.assertEqual(usages[0].usage_source, "unknown")
        self.assertEqual(usages[0].input_tokens, 0)
        self.assertEqual(usages[0].output_tokens, 0)
        self.assertEqual(usages[0].raw_usage, {})

    def test_session_usage_does_not_duplicate_model_request_end_usage(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        model_end = _event(
            "span.model_request_end",
            f"sevt-{uuid.uuid4().hex}",
            processed_at=_ts(1),
            model_usage={"input_tokens": 10, "output_tokens": 5},
        )
        session_usage = _event(
            "session.usage",
            f"sevt-{uuid.uuid4().hex}",
            processed_at=_ts(2),
            usage={"input_tokens": 999, "output_tokens": 888},
        )
        _s1, r1 = self._receive_and_process(worker, execution.id, model_end)
        _s2, r2 = self._receive_and_process(worker, execution.id, session_usage)
        self.assertEqual(r1["status"], "processed")
        self.assertEqual(r2["status"], "processed")
        self.assertTrue(any(a.get("usage_ignored") for a in r2["actions"]))
        usages = self._usages(execution.id)
        self.assertEqual(len(usages), 1)
        self.assertEqual(usages[0].input_tokens, 10)
        self.assertEqual(usages[0].output_tokens, 5)

        # 只有 session.usage、没有 model_request_end：只记事件，不落用量行
        _task2, execution2 = self._running_execution()
        self._receive_and_process(
            worker,
            execution2.id,
            _event(
                "session.usage",
                f"sevt-{uuid.uuid4().hex}",
                processed_at=_ts(3),
                usage={"input_tokens": 50, "output_tokens": 20},
            ),
        )
        self.assertEqual(self._usages(execution2.id), [])


class EventWorkerTerminalStateTests(EventWorkerTestBase):
    def test_idle_end_turn_completes_execution_with_last_agent_message_text(self):
        task, execution = self._running_execution()
        worker = self._worker()
        events = [
            _event(
                "user.message",
                "sevt-user",
                processed_at=_ts(1),
                content=[{"type": "text", "text": "do it"}],
            ),
            _event(
                "agent.message",
                "sevt-msg-old",
                processed_at=_ts(2),
                content=[{"type": "text", "text": "旧回答"}],
            ),
            _event(
                "agent.message",
                "sevt-msg-new",
                processed_at=_ts(3),
                content=[{"type": "text", "text": "最新回答"}],
            ),
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(4),
                stop_reason={"type": "end_turn"},
            ),
        ]
        for event in events:
            stored = worker.receive_event(execution.id, event)
            self.assertIsNotNone(stored)
        summary = worker.process_pending()
        self.assertEqual(summary["examined"], 4)
        self.assertEqual(summary["processed"], 4)
        self.assertEqual(summary["failed"], 0)

        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "最新回答")
        self.assertEqual(finished.output["message_event_id"], "sevt-msg-new")
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        for e in events_repo.list_execution_events(self.conn, execution.id):
            self.assertTrue(e.processed)

    def test_idle_end_turn_after_user_interrupt_is_cancelled(self):
        task, execution = self._running_execution()
        worker = self._worker()
        events = [
            _event("user.message", "sevt-user", processed_at=_ts(1)),
            _event(
                "agent.message",
                "sevt-msg",
                processed_at=_ts(2),
                content=[{"type": "text", "text": "partial"}],
            ),
            _event("user.interrupt", "sevt-interrupt", processed_at=_ts(3)),
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(4),
                stop_reason={"type": "end_turn"},
            ),
        ]
        for event in events:
            worker.receive_event(execution.id, event)
        worker.process_pending()
        self.assertEqual(self.executions.get_execution(execution.id).status, "cancelled")
        self.assertEqual(self.tasks.get_task(task.id).status, "cancelled")

    def test_interrupt_before_new_agent_message_still_completes(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        events = [
            _event("user.message", "sevt-user", processed_at=_ts(1)),
            _event("user.interrupt", "sevt-interrupt", processed_at=_ts(2)),
            _event(
                "agent.message",
                "sevt-msg",
                processed_at=_ts(3),
                content=[{"type": "text", "text": "重新回答"}],
            ),
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(4),
                stop_reason={"type": "end_turn"},
            ),
        ]
        for event in events:
            worker.receive_event(execution.id, event)
        worker.process_pending()
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "重新回答")

    def test_idle_budget_reached_fails_with_readable_error_code(self):
        task, execution = self._running_execution(max_retries=3)
        worker = self._worker()
        events = [
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(1),
                stop_reason={"type": "budget_reached"},
            )
        ]
        for event in events:
            worker.receive_event(execution.id, event)
        worker.process_pending()
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "failed")
        self.assertEqual(finished.error_code, "OPENMA_BUDGET_REACHED")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

    def test_idle_other_stop_reason_fails_and_exhausts_retries(self):
        task, execution = self._running_execution(max_retries=0)
        worker = self._worker()
        worker.receive_event(
            execution.id,
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(1),
                stop_reason={"type": "length"},
            ),
        )
        worker.process_pending()
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "failed")
        self.assertEqual(finished.error_code, "OPENMA_STOP_REASON_LENGTH")
        self.assertEqual(self.tasks.get_task(task.id).status, "failed")

    def test_session_error_exhausted_fails_retrying_only_records(self):
        task, execution = self._running_execution(max_retries=3)
        worker = self._worker()
        exhausted = _event(
            "session.error",
            "sevt-error",
            processed_at=_ts(2),
            error={
                "type": "model_request_failed_error",
                "message": "provider failed",
                "retry_status": {"type": "exhausted"},
            },
        )
        _stored, result = self._receive_and_process(worker, execution.id, exhausted)
        self.assertEqual(result["status"], "processed")
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "failed")
        self.assertEqual(finished.error_code, "OPENMA_SESSION_ERROR")
        self.assertIn("provider failed", finished.error_message)
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

        _task2, execution2 = self._running_execution(max_retries=3)
        retrying = _event(
            "session.error",
            "sevt-retrying",
            processed_at=_ts(3),
            error={
                "type": "model_request_failed_error",
                "message": "temporary",
                "retry_status": {"type": "retrying"},
            },
        )
        _stored2, result2 = self._receive_and_process(worker, execution2.id, retrying)
        self.assertEqual(result2["status"], "processed")
        self.assertEqual(self.executions.get_execution(execution2.id).status, "running")

    def test_late_older_events_do_not_override_completed_status(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        # 先完成
        worker.receive_event(
            execution.id,
            _event(
                "agent.message",
                "sevt-msg",
                processed_at=_ts(20),
                content=[{"type": "text", "text": "final"}],
            ),
        )
        worker.receive_event(
            execution.id,
            _event(
                "session.status_idle",
                "sevt-idle-new",
                processed_at=_ts(30),
                stop_reason={"type": "end_turn"},
            ),
        )
        worker.process_pending()
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")

        late_events = [
            _event(
                "session.error",
                "sevt-error-late",
                processed_at=_ts(5),
                error={
                    "type": "x",
                    "message": "late failure",
                    "retry_status": {"type": "exhausted"},
                },
            ),
            _event(
                "session.status_idle",
                "sevt-idle-late",
                processed_at=_ts(6),
                stop_reason={"type": "budget_reached"},
            ),
            _event("session.status_running", "sevt-running-late", processed_at=_ts(7)),
        ]
        for event in late_events:
            stored = worker.receive_event(execution.id, event)
            res = worker.process_event(stored.id)
            self.assertEqual(res["status"], "processed")
            self.assertTrue(res["processed"])
            if event["type"] in ("session.status_idle", "session.error"):
                self.assertTrue(
                    any(
                        action.get("action") == "ignored_terminal_status"
                        for action in res["actions"]
                    )
                )
            else:
                self.assertTrue(
                    any(action.get("action") == "recorded" for action in res["actions"])
                )
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "final")
        self.assertIsNone(finished.error_code)

    def test_terminal_event_is_not_reapplied_by_duplicate_processing(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        stored = worker.receive_event(
            execution.id,
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(1),
                stop_reason={"type": "end_turn"},
            ),
        )
        first = worker.process_event(stored.id)
        self.assertEqual(first["status"], "processed")
        second = worker.process_event(stored.id)
        self.assertEqual(second["status"], "already_processed")
        events = events_repo.list_execution_events(self.conn, execution.id)
        result_events = [e for e in events if e.event_type == "result_recorded"]
        self.assertEqual(len(result_events), 1)
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")


class EventWorkerRetryAndPendingTests(EventWorkerTestBase):
    def test_process_pending_consumes_unprocessed_and_is_idempotent(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        for index in range(3):
            worker.receive_event(
                execution.id,
                _event(
                    "agent.tool_use",
                    f"sevt-tool-{index}",
                    processed_at=_ts(index + 1),
                    name=f"tool-{index}",
                ),
            )
        first = worker.process_pending()
        self.assertEqual(first["examined"], 3)
        self.assertEqual(first["processed"], 3)
        self.assertEqual(first["already_processed"], 0)
        self.assertEqual(first["failed"], 0)
        second = worker.process_pending()
        self.assertEqual(second["examined"], 0)
        self.assertEqual(second["processed"], 0)

    def test_process_event_failure_keeps_event_and_usage_rolls_back_then_retry(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        event = _event(
            "span.model_request_end",
            "sevt-usage",
            processed_at=_ts(1),
            model_usage={"input_tokens": 4, "output_tokens": 2},
        )
        stored = worker.receive_event(execution.id, event)
        original = cost_repo.insert_model_usage
        calls = {"n": 0}

        def flaky(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("usage write boom")
            return original(*args, **kwargs)

        with mock.patch.object(cost_repo, "insert_model_usage", side_effect=flaky):
            failed = worker.process_event(stored.id)

        self.assertEqual(failed["status"], "failed")
        self.assertFalse(failed["processed"])
        self.assertIn("usage write boom", failed["error"])
        still = events_repo.get_execution_event(self.conn, stored.id)
        self.assertIsNotNone(still)
        self.assertFalse(still.processed)
        self.assertEqual(still.payload, event)
        self.assertEqual(self._usages(execution.id), [])

        with mock.patch.object(cost_repo, "insert_model_usage", side_effect=flaky):
            retried = worker.retry_failed_event(stored.id)
        self.assertEqual(retried["status"], "processed")
        self.assertTrue(retried["retried"])
        self.assertTrue(events_repo.get_execution_event(self.conn, stored.id).processed)
        self.assertEqual(len(self._usages(execution.id)), 1)

    def test_process_event_rolls_back_usage_when_mark_processed_fails(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        stored = worker.receive_event(
            execution.id,
            _event(
                "span.model_request_end",
                "sevt-usage-mark",
                processed_at=_ts(1),
                model_usage={"input_tokens": 9, "output_tokens": 3},
            ),
        )
        original_mark = events_repo.mark_execution_event_processed
        calls = {"n": 0}

        def flaky_mark(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("mark processed boom")
            return original_mark(*args, **kwargs)

        with mock.patch.object(
            events_repo, "mark_execution_event_processed", side_effect=flaky_mark
        ):
            failed = worker.process_event(stored.id)
        self.assertEqual(failed["status"], "failed")
        self.assertFalse(events_repo.get_execution_event(self.conn, stored.id).processed)
        # 状态标记失败时，同事务内的 usage 写入必须一起回滚
        self.assertEqual(self._usages(execution.id), [])

        with mock.patch.object(
            events_repo, "mark_execution_event_processed", side_effect=flaky_mark
        ):
            retried = worker.retry_failed_event(stored.id)
        self.assertEqual(retried["status"], "processed")
        self.assertEqual(len(self._usages(execution.id)), 1)
        self.assertTrue(events_repo.get_execution_event(self.conn, stored.id).processed)

    def test_process_event_missing_raises_not_found(self):
        worker = self._worker()
        with self.assertRaises(Exception) as ctx:
            worker.process_event(uuid.uuid4())
        self.assertEqual(ctx.exception.__class__.__name__, "NotFoundError")


class EventWorkerReconcileTests(EventWorkerTestBase):
    def test_reconcile_events_persists_dedupes_and_drives_terminal_state(self):
        task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "session_reconcile"}
        )
        # 故意按时间倒序给出（模拟上游返回最新在前），验证按 processed_at 排序
        events_desc = [
            _event(
                "session.status_idle",
                "sevt-idle",
                processed_at=_ts(4),
                stop_reason={"type": "end_turn"},
            ),
            _event(
                "agent.message",
                "sevt-msg",
                processed_at=_ts(3),
                content=[{"type": "text", "text": "done"}],
            ),
            _event(
                "span.model_request_end",
                "sevt-model-end",
                processed_at=_ts(2),
                model_usage={"input_tokens": 5, "output_tokens": 3},
            ),
            _event("user.message", "sevt-user", processed_at=_ts(1)),
        ]
        adapter = _ListEventsAdapter(events_desc)
        worker = self._worker(adapter=adapter)

        summary = worker.reconcile_events(execution.id)

        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["runtime_execution_id"], "session_reconcile")
        self.assertEqual(summary["fetched"], 4)
        self.assertEqual(summary["persisted"], 4)
        self.assertEqual(summary["duplicates"], 0)
        self.assertEqual(summary["processed"], 4)
        self.assertEqual(summary["failed"], 0)
        self.assertEqual(adapter.calls, [("session_reconcile", None)])
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "done")
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(len(self._usages(execution.id)), 1)

        # 再次对账：全量事件重复，不重复落库 / 不重复 usage / 不改终态
        again = worker.reconcile_events(execution.id)
        self.assertEqual(again["status"], "ok")
        self.assertEqual(again["fetched"], 4)
        self.assertEqual(again["persisted"], 0)
        self.assertEqual(again["duplicates"], 4)
        self.assertEqual(again["processed"], 0)
        self.assertEqual(len(self._usages(execution.id)), 1)
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")

    def test_reconcile_events_handles_unavailable_adapter_without_crashing(self):
        _task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "session_down"}
        )
        adapter = _ListEventsAdapter(error=RuntimeUnavailable("connection refused"))
        worker = self._worker(adapter=adapter)
        summary = worker.reconcile_events(execution.id)
        self.assertEqual(summary["status"], "unavailable")
        self.assertIn("connection refused", summary["error"])
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")

    def test_reconcile_events_requires_adapter_and_runtime_id(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        with self.assertRaises(ValidationError):
            worker.reconcile_events(execution.id)
        # 没有 runtime_execution_id 时跳过（不报错）
        summary = self._worker(adapter=_ListEventsAdapter()).reconcile_events(execution.id)
        self.assertEqual(summary["status"], "no_runtime_execution")
        self.assertEqual(summary["fetched"], 0)

    def test_reconcile_events_uses_agent_sessions_mapping_when_runtime_id_missing(self):
        from cfap.repo import agent_sessions as agent_sessions_repo

        task, execution = self._running_execution()
        agent_sessions_repo.insert_agent_session(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            agent_id=self.agent_id,
            runtime_session_id="session_from_mapping",
            session_status="active",
            session_type="openma",
        )
        adapter = _ListEventsAdapter(
            [
                _event(
                    "session.status_idle",
                    "sevt-idle-map",
                    processed_at=_ts(1),
                    stop_reason={"type": "end_turn"},
                )
            ]
        )
        worker = self._worker(adapter=adapter)
        summary = worker.reconcile_events(execution.id)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["runtime_execution_id"], "session_from_mapping")
        self.assertEqual(adapter.calls, [("session_from_mapping", None)])
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")




class _PagedListEventsAdapter:
    """按 cursor 返回 `{data, next_page}` 映射页的内存 fake（M-12）。"""

    def __init__(self, pages):
        self.pages = dict(pages)
        self.calls = []

    def list_events(self, runtime_execution_id, cursor=None):
        self.calls.append((runtime_execution_id, cursor))
        return self.pages.get(cursor, {"data": [], "next_page": None})


class EventWorkerOcrFixTests(EventWorkerTestBase):
    # ------------------------------------------------------------------ M-7
    def test_m7_runtime_event_id_uses_digest_not_array_position(self):
        a = _derive_runtime_event_id(
            {"type": "agent.tool_use", "name": "bash"}, position=0
        )
        b = _derive_runtime_event_id(
            {"type": "agent.tool_use", "name": "bash"}, position=17
        )
        c = _derive_runtime_event_id(
            {"type": "agent.tool_use", "name": "read"}, position=0
        )
        self.assertEqual(a, b)
        self.assertTrue(a.startswith("gen:agent.tool_use:sha:"))
        self.assertNotEqual(a, c)

    def test_m7_reconcile_shifted_event_list_does_not_duplicate_usage(self):
        _task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "session_shift"}
        )
        model_event = {
            "type": "span.model_request_end",
            "model_usage": {"input_tokens": 5, "output_tokens": 2},
        }
        tool_event = {"type": "agent.tool_use", "name": "bash"}
        new_event = {"type": "agent.tool_use", "name": "read"}
        worker = EventWorker(self.conn, adapter=_ListEventsAdapter([model_event, tool_event]))
        first = worker.reconcile_events(execution.id)
        self.assertEqual(first["persisted"], 2)
        self.assertEqual(len(self._usages(execution.id)), 1)

        # 下一轮事件列表整体移位（新事件插到最前，旧事件下标全部变化）
        worker.adapter = _ListEventsAdapter([new_event, tool_event, model_event])
        second = worker.reconcile_events(execution.id)
        self.assertEqual(second["persisted"], 1)
        self.assertEqual(second["duplicates"], 2)
        self.assertEqual(len(self._usages(execution.id)), 1)

    # ------------------------------------------------------------------ M-8
    def test_m8_turn_lookup_scans_newest_events_not_oldest(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        events = [
            _event("user.message", "sevt-user-old", processed_at=_ts(1)),
            _event(
                "agent.message",
                "sevt-msg-old",
                processed_at=_ts(2),
                content=[{"type": "text", "text": "旧回答"}],
            ),
            _event(
                "agent.message",
                "sevt-msg-new",
                processed_at=_ts(3),
                content=[{"type": "text", "text": "最新回答"}],
            ),
            _event(
                "session.status_idle",
                "sevt-idle-new",
                processed_at=_ts(4),
                stop_reason={"type": "end_turn"},
            ),
        ]
        for event in events:
            worker.receive_event(execution.id, event)
            time.sleep(0.001)
        with mock.patch.object(event_worker_module, "_HISTORY_SCAN_LIMIT", 2):
            worker.process_pending()
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "最新回答")

    def test_m8_recent_query_returns_newest_rows_in_ascending_order(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        stored = []
        for index in range(4):
            stored.append(
                worker.receive_event(
                    execution.id,
                    _event("agent.tool_use", f"sevt-rec-{index}", processed_at=_ts(index + 1)),
                )
            )
            time.sleep(0.001)
        recent = events_repo.list_recent_execution_events(self.conn, execution.id, limit=2)
        self.assertEqual([e.id for e in recent], [stored[2].id, stored[3].id])

    # ------------------------------------------------------------------ M-9
    def test_m9_usage_dedupe_uses_targeted_lookup(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        first_event_id = "sevt-targeted"
        with mock.patch.object(
            cost_repo,
            "list_model_usages",
            side_effect=AssertionError("hot path must not scan all model_usages"),
        ):
            _stored, result = self._receive_and_process(
                worker,
                execution.id,
                _event(
                    "span.model_request_end",
                    first_event_id,
                    processed_at=_ts(1),
                    model_usage={"input_tokens": 3, "output_tokens": 1},
                ),
            )
        self.assertEqual(result["status"], "processed")
        self.assertEqual(len(self._usages(execution.id)), 1)

        _stored2, result2 = self._receive_and_process(
            worker,
            execution.id,
            _event(
                "span.model_request_end",
                "sevt-targeted-2",
                processed_at=_ts(2),
                model_request_id=first_event_id,
                model_usage={"input_tokens": 9, "output_tokens": 9},
            ),
        )
        self.assertEqual(result2["status"], "processed")
        self.assertTrue(
            any(a.get("action") == "usage_duplicate" for a in result2["actions"])
        )
        self.assertEqual(len(self._usages(execution.id)), 1)
        found = cost_repo.get_model_usage_by_provider_request_id(
            self.conn, execution.id, first_event_id
        )
        self.assertIsNotNone(found)
        self.assertIsNone(
            cost_repo.get_model_usage_by_provider_request_id(
                self.conn, execution.id, "missing-request"
            )
        )

    # ------------------------------------------------------------------ M-10
    def test_m10_process_pending_processes_events_outside_batch_transaction(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        for index in range(3):
            worker.receive_event(
                execution.id,
                _event("agent.tool_use", f"sevt-per-event-{index}", processed_at=_ts(index + 1)),
            )
        orig_transaction = cfap_db.transaction
        state = {"depth": 0}

        @contextlib.contextmanager
        def tracking(conn):
            state["depth"] += 1
            try:
                with orig_transaction(conn):
                    yield
            finally:
                state["depth"] -= 1

        depths = []
        orig_process = worker.process_event

        def spy(event_id):
            depths.append(state["depth"])
            return orig_process(event_id)

        with mock.patch.object(cfap_db, "transaction", tracking), mock.patch.object(
            worker, "process_event", side_effect=spy
        ):
            summary = worker.process_pending()
        self.assertEqual(summary["examined"], 3)
        self.assertEqual(summary["processed"], 3)
        self.assertEqual(depths, [0, 0, 0])

    # ------------------------------------------------------------------ M-12
    def test_m12_reconcile_events_paginates_until_cursor_exhausted(self):
        _task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "session_paged"}
        )
        adapter = _PagedListEventsAdapter(
            {
                None: {
                    "data": [
                        _event(
                            "agent.message",
                            "sevt-paged-msg",
                            processed_at=_ts(1),
                            content=[{"type": "text", "text": "分页回答"}],
                        )
                    ],
                    "next_page": "p2",
                },
                "p2": {
                    "data": [
                        _event(
                            "session.status_idle",
                            "sevt-paged-idle",
                            processed_at=_ts(2),
                            stop_reason={"type": "end_turn"},
                        )
                    ],
                    "next_page": None,
                },
            }
        )
        worker = self._worker(adapter=adapter)
        summary = worker.reconcile_events(execution.id)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["fetched"], 2)
        self.assertEqual(summary["pages"], 2)
        self.assertFalse(summary["truncated"])
        self.assertEqual(
            adapter.calls,
            [("session_paged", None), ("session_paged", "p2")],
        )
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "分页回答")

    def test_m12_reconcile_events_marks_partial_when_page_cap_hit(self):
        _task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "session_truncated"}
        )
        adapter = _PagedListEventsAdapter(
            {
                None: {
                    "data": [
                        _event(
                            "agent.tool_use",
                            "sevt-trunc-1",
                            processed_at=_ts(1),
                            name="bash",
                        )
                    ],
                    "next_page": "p2",
                },
                "p2": {
                    "data": [
                        _event(
                            "agent.tool_use",
                            "sevt-trunc-2",
                            processed_at=_ts(2),
                            name="read",
                        )
                    ],
                    "next_page": "p3",
                },
            }
        )
        worker = self._worker(adapter=adapter)
        with mock.patch.object(event_worker_module, "_MAX_EVENT_PAGES", 1):
            summary = worker.reconcile_events(execution.id)
        self.assertEqual(summary["status"], "partial")
        self.assertTrue(summary["truncated"])
        self.assertTrue(summary["partial"])
        self.assertEqual(summary["pages"], 1)

    # ------------------------------------------------------------------ M-13
    def test_m13_internal_not_found_returns_failed_dict_not_raise(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        stored = worker.receive_event(
            execution.id,
            _event(
                "session.status_idle",
                "sevt-missing-exec",
                processed_at=_ts(1),
                stop_reason={"type": "end_turn"},
            ),
        )
        with mock.patch.object(executions_repo, "get", return_value=None):
            result = worker.process_event(stored.id)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_type"], "NotFoundError")
        self.assertFalse(result["processed"])
        still = events_repo.get_execution_event(self.conn, stored.id)
        self.assertFalse(still.processed)

    # ------------------------------------------------------------------ M-14
    def test_m14_permanent_failure_dead_letters_poison_event(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        poison = worker.receive_event(
            execution.id,
            _event(
                "span.model_request_end",
                "sevt-poison",
                processed_at=_ts(1),
                model_usage={"input_tokens": "abc", "output_tokens": 1},
            ),
        )
        newer = worker.receive_event(
            execution.id,
            _event(
                "agent.tool_use",
                "sevt-after-poison",
                processed_at=_ts(2),
                name="bash",
            ),
        )
        first = worker.process_pending(limit=1)
        self.assertEqual(first["examined"], 1)
        self.assertEqual(first["failed"], 1)
        self.assertIn("ValidationError", first["results"][0]["error"])
        self.assertTrue(first["results"][0]["dead_lettered"])
        self.assertTrue(events_repo.get_execution_event(self.conn, poison.id).processed)

        second = worker.process_pending(limit=1)
        self.assertEqual(second["examined"], 1)
        self.assertEqual(second["processed"], 1)
        self.assertTrue(events_repo.get_execution_event(self.conn, newer.id).processed)

    def test_m14_transient_failure_backs_off_and_does_not_starve_queue(self):
        _task, execution = self._running_execution()
        worker = self._worker()
        flaky = worker.receive_event(
            execution.id,
            _event(
                "span.model_request_end",
                "sevt-flaky",
                processed_at=_ts(1),
                model_usage={"input_tokens": 1, "output_tokens": 1},
            ),
        )
        newer = worker.receive_event(
            execution.id,
            _event(
                "agent.tool_use",
                "sevt-after-flaky",
                processed_at=_ts(2),
                name="bash",
            ),
        )

        def boom(*args, **kwargs):
            raise RuntimeError("temporary db failure")

        with mock.patch.object(
            cost_repo, "insert_model_usage", side_effect=boom
        ), mock.patch.object(
            event_worker_module, "FAILURE_RETRY_BACKOFF_S", 60.0
        ):
            failed = worker.process_event(flaky.id)
        self.assertEqual(failed["status"], "failed")
        self.assertFalse(failed["processed"])
        self.assertIn("retry_at", failed)
        still = events_repo.get_execution_event(self.conn, flaky.id)
        self.assertFalse(still.processed)
        self.assertIsNotNone(still.processed_at)

        pending_ids = [
            e.id
            for e in events_repo.list_unprocessed_execution_events(
                self.conn, execution_id=execution.id
            )
        ]
        self.assertNotIn(flaky.id, pending_ids)
        self.assertIn(newer.id, pending_ids)

        summary = worker.process_pending(limit=1)
        self.assertEqual(summary["examined"], 1)
        self.assertEqual(summary["processed"], 1)
        self.assertTrue(events_repo.get_execution_event(self.conn, newer.id).processed)

        # 显式重试失败事件仍然立即生效（不受退避时间影响）
        retried = worker.retry_failed_event(flaky.id)
        self.assertEqual(retried["status"], "processed")

    # ------------------------------------------------------------------ M-15
    def test_m15_cancelling_execution_confirms_cancel_on_completed_event(self):
        task, execution = self._running_execution()
        self.executions.cancel_execution(execution.id)
        self.assertEqual(
            self.executions.get_execution(execution.id).status, "cancelling"
        )
        worker = self._worker()
        stored = worker.receive_event(
            execution.id,
            _event(
                "session.status_idle",
                "sevt-idle-cancelling",
                processed_at=_ts(1),
                stop_reason={"type": "end_turn"},
            ),
        )
        result = worker.process_event(stored.id)
        self.assertEqual(result["status"], "processed")
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "cancelled")
        self.assertEqual(self.tasks.get_task(task.id).status, "cancelled")
        self.assertTrue(
            any(a.get("action") == "cancel_confirmed" for a in result["actions"])
        )

    def test_m15_cancelling_execution_confirms_cancel_on_failed_event(self):
        task, execution = self._running_execution()
        self.executions.cancel_execution(execution.id)
        worker = self._worker()
        stored = worker.receive_event(
            execution.id,
            _event(
                "session.error",
                "sevt-error-cancelling",
                processed_at=_ts(1),
                error={
                    "type": "x",
                    "message": "boom after cancel",
                    "retry_status": {"type": "exhausted"},
                },
            ),
        )
        result = worker.process_event(stored.id)
        self.assertEqual(result["status"], "processed")
        self.assertEqual(
            self.executions.get_execution(execution.id).status, "cancelled"
        )
        self.assertEqual(self.tasks.get_task(task.id).status, "cancelled")


if __name__ == "__main__":
    unittest.main()
