"""幂等、事件去重与成本账本测试（CFAP-02 §6 / §3.7-3.11）。"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from decimal import Decimal

import psycopg

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.errors import IdempotencyConflict, ValidationError
from cfap.models import USAGE_SOURCES
from cfap.repo import cost as cost_repo
from cfap.repo import events as events_repo


class TaskCreationIdempotencyTests(CfapDBTestCase):
    def test_same_request_id_returns_same_task(self):
        request_id = f"req-{uuid.uuid4().hex}"
        first = self.create_task(request_id=request_id, title="first")
        second = self.create_task(request_id=request_id, title="duplicate submit")
        self.assertEqual(first.id, second.id)
        self.assertEqual(second.title, "first")
        rows = self.conn.execute(
            "SELECT count(*) AS n FROM tasks WHERE request_id = %s", (request_id,)
        ).fetchone()["n"]
        self.assertEqual(rows, 1)
        events = self.tasks.get_task_events(first.id)
        self.assertEqual([e.event_type for e in events], ["created"])
        self.assertEqual(events[0].event_data["request_id"], request_id)

    def test_different_request_ids_create_different_tasks(self):
        first = self.create_task(request_id=f"req-{uuid.uuid4().hex}")
        second = self.create_task(request_id=f"req-{uuid.uuid4().hex}")
        self.assertNotEqual(first.id, second.id)

    def test_no_request_id_does_not_deduplicate(self):
        first = self.create_task(title="same", request_id=None)
        second = self.create_task(title="same", request_id=None)
        self.assertNotEqual(first.id, second.id)
        self.assertNotEqual(first.task_code, second.task_code)

    def test_request_id_unique_constraint(self):
        request_id = f"req-{uuid.uuid4().hex}"
        self.create_task(request_id=request_id)
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO tasks (task_code, title, agent_id, executor_id, request_id) "
            "VALUES (%s, 'raw dup', %s, %s, %s)",
            (f"CFAP-TASK-RAW-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id, request_id),
        )


class ExecutionCreationIdempotencyTests(CfapDBTestCase):
    def test_explicit_idempotency_key_returns_existing_execution(self):
        task = self.create_queued_task()
        key = f"submit-{uuid.uuid4().hex}"
        first = self.executions.create_execution(task.id, idempotency_key=key)
        second = self.executions.create_execution(task.id, idempotency_key=key)
        self.assertEqual(first.id, second.id)
        self.assertEqual(second.execution_no, 1)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        events = events_repo.list_execution_events(self.conn, first.id)
        self.assertEqual([e.event_type for e in events], ["execution_created"])

    def test_derived_key_is_task_id_plus_execution_no(self):
        task = self.create_queued_task()
        first = self.executions.create_execution(task.id)
        second = self.executions.create_execution(task.id)
        self.assertEqual(first.idempotency_key, f"{task.id}:1")
        self.assertEqual(second.idempotency_key, f"{task.id}:2")
        self.assertEqual(
            self.conn.execute(
                "SELECT count(*) AS n FROM executions WHERE task_id = %s", (task.id,)
            ).fetchone()["n"],
            2,
        )

    def test_executions_respect_task_no_and_key_unique_checks(self):
        task = self.create_queued_task()
        first = self.executions.create_execution(task.id)
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO executions (execution_code, task_id, execution_no, idempotency_key) "
            "VALUES (%s, %s, 1, %s)",
            (f"CFAP-EXEC-RAW-{uuid.uuid4().hex[:8]}", task.id, f"raw-key-{uuid.uuid4().hex}"),
        )
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO executions (execution_code, task_id, execution_no, idempotency_key) "
            "VALUES (%s, %s, 2, %s)",
            (f"CFAP-EXEC-RAW-{uuid.uuid4().hex[:8]}", task.id, first.idempotency_key),
        )

    def test_retry_with_explicit_idempotency_key_is_idempotent(self):
        task = self.create_running_task()
        first = self.executions.create_execution(task.id)
        self.executions.update_execution_status(first.id, "submitted")
        self.executions.update_execution_status(first.id, "running")
        self.executions.update_execution_status(first.id, "failed")
        key = f"retry-{uuid.uuid4().hex}"
        retry_a = self.executions.create_execution(task.id, retry_of=first.id, idempotency_key=key)
        retry_b = self.executions.create_execution(task.id, retry_of=first.id, idempotency_key=key)
        self.assertEqual(retry_a.id, retry_b.id)
        self.assertEqual(retry_a.execution_no, 2)
        # 重复幂等提交不重复累加 retry_count
        self.assertEqual(self.tasks.get_task(task.id).retry_count, 1)
        self.assertEqual(len(self.executions.list_executions(task.id)), 2)


class ExecutionEventDedupTests(CfapDBTestCase):
    def _execution(self):
        task = self.create_queued_task()
        return self.executions.create_execution(task.id)

    def test_duplicate_runtime_event_id_is_deduped(self):
        execution = self._execution()
        runtime_event_id = f"evt-{uuid.uuid4().hex}"
        first = events_repo.append_execution_event(
            self.conn,
            execution.id,
            "tool_called",
            runtime_event_id,
            payload={"tool": "bash", "args": {"cmd": "ls"}},
            sequence_no=1,
        )
        self.assertIsNotNone(first)
        self.assertFalse(first.processed)

        duplicate = events_repo.append_execution_event(
            self.conn,
            execution.id,
            "tool_called",
            runtime_event_id,
            payload={"tool": "other"},
        )
        self.assertIsNone(duplicate)
        rows = self.conn.execute(
            "SELECT * FROM execution_events WHERE execution_id = %s AND runtime_event_id = %s",
            (execution.id, runtime_event_id),
        ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["payload"], {"tool": "bash", "args": {"cmd": "ls"}})
        self.assertEqual(rows[0]["sequence_no"], 1)
        self.assertEqual(rows[0]["event_type"], "tool_called")

    def test_same_runtime_event_id_allowed_on_different_executions(self):
        execution_a = self._execution()
        execution_b = self._execution()
        runtime_event_id = f"evt-{uuid.uuid4().hex}"
        self.assertIsNotNone(
            events_repo.append_execution_event(
                self.conn, execution_a.id, "tool_called", runtime_event_id
            )
        )
        self.assertIsNotNone(
            events_repo.append_execution_event(
                self.conn, execution_b.id, "tool_called", runtime_event_id
            )
        )

    def test_processed_marking_and_retry_support(self):
        execution = self._execution()
        runtime_event_id = f"evt-{uuid.uuid4().hex}"
        event = events_repo.append_execution_event(
            self.conn, execution.id, "tool_completed", runtime_event_id, payload={"ok": True}
        )
        self.assertFalse(event.processed)
        self.assertIsNone(event.processed_at)

        unprocessed = events_repo.list_unprocessed_execution_events(self.conn)
        self.assertIn(event.id, [e.id for e in unprocessed])

        marked = events_repo.mark_execution_event_processed(self.conn, event.id)
        self.assertTrue(marked.processed)
        self.assertIsNotNone(marked.processed_at)
        unprocessed_after = events_repo.list_unprocessed_execution_events(self.conn)
        self.assertNotIn(event.id, [e.id for e in unprocessed_after])

        # processed 只允许 FALSE -> TRUE，不允许改回未处理（否则会重复投递已处理事件）
        with self.assertRaises(ValidationError):
            events_repo.mark_execution_event_processed(self.conn, event.id, processed=False)
        still = events_repo.get_execution_event_by_runtime_id(
            self.conn, execution.id, runtime_event_id
        )
        self.assertTrue(still.processed)

    def test_append_execution_event_requires_runtime_event_id(self):
        execution = self._execution()
        with self.assertRaises(ValueError):
            events_repo.append_execution_event(self.conn, execution.id, "tool_called", None)

    def test_event_payload_is_not_mutable(self):
        execution = self._execution()
        event = events_repo.append_execution_event(
            self.conn,
            execution.id,
            "tool_called",
            f"evt-{uuid.uuid4().hex}",
            payload={"tool": "bash"},
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE execution_events SET payload = '{\"hacked\": true}'::jsonb WHERE id = %s",
            (event.id,),
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE execution_events SET runtime_event_id = 'tampered' WHERE id = %s",
            (event.id,),
        )


class ModelUsageAndCostIdempotencyTests(CfapDBTestCase):
    def _usage(self, execution_id=None):
        if execution_id is None:
            task = self.create_queued_task()
            execution_id = self.executions.create_execution(task.id).id
        return cost_repo.insert_model_usage(
            self.conn,
            execution_id,
            model_id=self.model_id,
            provider="test-provider",
            provider_request_id=f"req-{uuid.uuid4().hex}",
            input_tokens=120,
            output_tokens=80,
            cached_input_tokens=10,
            usage_source="provider_reported",
            raw_usage={"input": 120, "output": 80},
        )

    def test_usage_source_validation(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        with self.assertRaises(ValidationError):
            cost_repo.insert_model_usage(
                self.conn, execution.id, usage_source="bogus"
            )
        with self.assertRaises(ValidationError):
            cost_repo.insert_model_usage(
                self.conn, execution.id, input_tokens=-1
            )
        self.assertEqual(
            set(USAGE_SOURCES),
            {"provider_reported", "runtime_reported", "estimated", "unknown"},
        )
        usage = self._usage(execution.id)
        self.assertEqual(usage.usage_source, "provider_reported")
        self.assertEqual(usage.input_tokens, 120)
        self.assertEqual(usage.output_tokens, 80)
        self.assertEqual(usage.cached_input_tokens, 10)
        self.assertEqual(usage.raw_usage, {"input": 120, "output": 80})

    def test_cost_ledger_idempotency_key_derivation_and_dedupe(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        usage = self._usage(execution.id)

        entry, created = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="input",
            quantity=120,
            unit_price=Decimal("0.01"),
            amount=Decimal("1.20"),
            currency="USD",
            exchange_rate=Decimal(1),
            amount_base=Decimal("1.20"),
            pricing_version="pricing-2026-12",
        )
        self.assertTrue(created)
        self.assertEqual(entry.idempotency_key, f"{usage.id}:input:pricing-2026-12")

        # 同一 usage + cost_type + pricing_version 重复落账：幂等返回，不新增记录
        duplicate, created_again = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="input",
            quantity=120,
            unit_price=Decimal("0.01"),
            amount=Decimal("1.20"),
            currency="USD",
            pricing_version="pricing-2026-12",
        )
        self.assertFalse(created_again)
        self.assertEqual(duplicate.id, entry.id)
        rows = self.conn.execute(
            "SELECT count(*) AS n FROM cost_ledger WHERE task_id = %s", (task.id,)
        ).fetchone()["n"]
        self.assertEqual(rows, 1)

        # 不同 cost_type / pricing_version 是不同账目
        other_type, created_type = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="output",
            quantity=80,
            unit_price=Decimal("0.02"),
            amount=Decimal("1.60"),
            pricing_version="pricing-2026-12",
        )
        self.assertTrue(created_type)
        self.assertNotEqual(other_type.id, entry.id)
        _other_version, created_version = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="input",
            quantity=120,
            unit_price=Decimal("0.01"),
            amount=Decimal("1.20"),
            pricing_version="pricing-2027-01",
        )
        self.assertTrue(created_version)
        listed = cost_repo.list_cost_entries(self.conn, task_id=task.id)
        self.assertEqual(len(listed), 3)

    def test_cost_ledger_explicit_key_and_validation(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        usage = self._usage(execution.id)
        entry, created = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="input",
            amount="0.5",
            pricing_version="v1",
            idempotency_key=f"manual-{uuid.uuid4().hex}",
        )
        self.assertTrue(created)
        same, created_again = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            cost_type="input",
            amount="0.5",
            idempotency_key=entry.idempotency_key,
        )
        self.assertFalse(created_again)
        self.assertEqual(same.id, entry.id)

        with self.assertRaises(ValidationError):
            cost_repo.record_cost_entry(self.conn, task_id=task.id, cost_type="input", amount="1")
        with self.assertRaises(ValidationError):
            cost_repo.record_cost_entry(
                self.conn, task_id=task.id, cost_type="", amount="1", usage_id=usage.id
            )
        with self.assertRaises(ValidationError):
            cost_repo.record_cost_entry(
                self.conn, task_id=task.id, cost_type="input", amount="not-a-number", usage_id=usage.id
            )
        with self.assertRaises(ValidationError):
            cost_repo.record_cost_entry(
                self.conn,
                task_id=task.id,
                cost_type="input",
                amount="1",
                usage_id=usage.id,
                currency="USDDDDDDDDD",
            )

    def test_cost_ledger_idempotency_key_attribution_mismatch_raises(self):
        task = self.create_queued_task()
        other_task = self.create_queued_task()
        key = f"manual-{uuid.uuid4().hex}"
        entry, created = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            cost_type="input",
            amount="0.5",
            idempotency_key=key,
        )
        self.assertTrue(created)
        # 同一 task 但 amount 不一致 → 幂等冲突
        with self.assertRaises(IdempotencyConflict):
            cost_repo.record_cost_entry(
                self.conn,
                task_id=task.id,
                cost_type="input",
                amount="0.6",
                idempotency_key=key,
            )
        # 同一 task 但 cost_type 不一致 → 幂等冲突
        with self.assertRaises(IdempotencyConflict):
            cost_repo.record_cost_entry(
                self.conn,
                task_id=task.id,
                cost_type="output",
                amount="0.5",
                idempotency_key=key,
            )
        # 其它 task 复用同一 key → 幂等冲突（不能静默返回别的 task 的账目）
        with self.assertRaises(IdempotencyConflict):
            cost_repo.record_cost_entry(
                self.conn,
                task_id=other_task.id,
                cost_type="input",
                amount="0.5",
                idempotency_key=key,
            )
        self.assertEqual(cost_repo.get_cost_entry_by_key(self.conn, key).id, entry.id)

    def test_cost_ledger_derived_key_over_128_chars_is_accepted(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        usage = self._usage(execution.id)
        long_cost_type = "x" * 32
        long_pricing_version = "p" * 64
        entry, created = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type=long_cost_type,
            amount="1",
            pricing_version=long_pricing_version,
        )
        self.assertTrue(created)
        # 36(uuid) + 1 + 32 + 1 + 64 = 134 > 128（旧 VARCHAR(128) 会溢出）
        self.assertEqual(len(entry.idempotency_key), 134)
        self.assertEqual(
            entry.idempotency_key, f"{usage.id}:{long_cost_type}:{long_pricing_version}"
        )

    def test_cost_decimal_rejects_non_finite_values(self):
        task = self.create_queued_task()
        usage = self._usage(self.executions.create_execution(task.id).id)
        for bad in (float("inf"), float("-inf"), float("nan"), Decimal("Infinity"), Decimal("NaN")):
            with self.subTest(bad=repr(bad)):
                with self.assertRaises(ValidationError):
                    cost_repo.record_cost_entry(
                        self.conn,
                        task_id=task.id,
                        usage_id=usage.id,
                        cost_type="input",
                        amount=bad,
                    )
                with self.assertRaises(ValidationError):
                    cost_repo.record_cost_entry(
                        self.conn,
                        task_id=task.id,
                        usage_id=usage.id,
                        cost_type="input",
                        amount="1",
                        quantity=bad,
                    )

    def test_cost_ledger_raw_unique_key(self):
        task = self.create_queued_task()
        key = f"raw-{uuid.uuid4().hex}"
        self.conn.execute(
            "INSERT INTO cost_ledger (task_id, cost_type, amount, idempotency_key) "
            "VALUES (%s, 'input', 1, %s)",
            (task.id, key),
        )
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO cost_ledger (task_id, cost_type, amount, idempotency_key) "
            "VALUES (%s, 'input', 1, %s)",
            (task.id, key),
        )

    def test_cost_ledger_is_append_only_and_reversal(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        usage = self._usage(execution.id)
        entry, _ = cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="input",
            quantity=100,
            unit_price="0.01",
            amount="1.00",
            currency="USD",
            amount_base="1.00",
            pricing_version="v1",
        )
        # 成本账本不允许 UPDATE / DELETE（追加写入）
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE cost_ledger SET amount = 0 WHERE id = %s",
            (entry.id,),
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "DELETE FROM cost_ledger WHERE id = %s",
            (entry.id,),
        )

        # 冲正：追加负金额条目，原账目保持不变
        reversal, created = cost_repo.reverse_cost_entry(
            self.conn, entry.id, reason="pricing correction v1 -> v2"
        )
        self.assertTrue(created)
        self.assertEqual(reversal.cost_type, "reversal")
        self.assertEqual(reversal.amount, -entry.amount)
        self.assertEqual(reversal.quantity, -entry.quantity)
        self.assertEqual(reversal.amount_base, -entry.amount_base)
        self.assertEqual(reversal.idempotency_key, f"reversal:{entry.id}")
        self.assertEqual(cost_repo.get_cost_entry(self.conn, entry.id).amount, entry.amount)

        # 冲正原因持久化到 task_events 审计
        from cfap.repo import events as events_repo

        reversal_events = [
            e for e in events_repo.list_task_events(self.conn, task.id)
            if e.event_type == "cost_reversed"
        ]
        self.assertEqual(len(reversal_events), 1)
        self.assertEqual(reversal_events[0].event_data["reason"], "pricing correction v1 -> v2")
        self.assertEqual(
            reversal_events[0].event_data["reversal_ledger_id"], str(reversal.id)
        )

        # 冲正幂等：不重复写审计事件、不新增账目
        reversal_again, created_again = cost_repo.reverse_cost_entry(
            self.conn, entry.id, reason="pricing correction v1 -> v2"
        )
        self.assertFalse(created_again)
        self.assertEqual(reversal_again.id, reversal.id)
        reversal_events_after = [
            e for e in events_repo.list_task_events(self.conn, task.id)
            if e.event_type == "cost_reversed"
        ]
        self.assertEqual(len(reversal_events_after), 1)
        listed = cost_repo.list_cost_entries(self.conn, task_id=task.id)
        self.assertEqual(len(listed), 2)
        self.assertEqual(sum(e.amount for e in listed), Decimal(0))

    def test_usage_tokens_and_fk_constraints(self):
        task = self.create_queued_task()
        execution = self.executions.create_execution(task.id)
        usage = self._usage(execution.id)
        self.assertEqual(cost_repo.get_model_usage(self.conn, usage.id).id, usage.id)
        self.assertEqual(
            len(cost_repo.list_model_usages(self.conn, execution_id=execution.id)), 1
        )
        self.assert_db_error(
            psycopg.errors.ForeignKeyViolation,
            "INSERT INTO model_usages (execution_id, usage_source) VALUES (%s, 'unknown')",
            (uuid.uuid4(),),
        )


class TaskEventsAppendOnlyTests(CfapDBTestCase):
    def test_task_events_append_only(self):
        task = self.create_task()
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE task_events SET event_type = 'tampered' WHERE task_id = %s",
            (task.id,),
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "DELETE FROM task_events WHERE task_id = %s",
            (task.id,),
        )


if __name__ == "__main__":
    unittest.main()
