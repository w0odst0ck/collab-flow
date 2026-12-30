"""TaskManager 测试（CFAP-03 §2 / CFAP-02 §4.3）。"""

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
    InvalidTransition,
    LeaseLost,
    NotFoundError,
    ValidationError,
)
from cfap.models import TaskCreateRequest


class TaskManagerCreateTests(CfapDBTestCase):
    def test_create_task_defaults_and_created_event(self):
        task = self.create_task()
        self.assertEqual(task.status, "draft")
        self.assertRegex(task.task_code, r"^CFAP-TASK-\d{6}$")
        self.assertEqual(task.task_type, "coding")
        self.assertEqual(task.priority, 5)
        self.assertEqual(task.budget_limit, Decimal("2.50000000"))
        self.assertEqual(task.actual_cost, Decimal("0.00000000"))
        self.assertEqual(task.max_retries, 3)
        self.assertEqual(task.retry_count, 0)
        self.assertEqual(task.timeout_seconds, 600)
        self.assertEqual(task.description, "cfap test task")
        self.assertEqual(task.execution_config, {"workspace": "/tmp/cfap-test"})
        self.assertEqual(task.metadata, {"origin": "unit-test"})
        self.assertEqual(task.approval_policy, {})
        self.assertEqual(task.agent_id, self.agent_id)
        self.assertEqual(task.model_id, self.model_id)
        self.assertEqual(task.executor_id, self.executor_id)
        self.assertIsNotNone(task.created_at)
        self.assertIsNotNone(task.updated_at)
        self.assertIsNone(task.started_at)
        self.assertIsNone(task.completed_at)

        events = self.tasks.get_task_events(task.id)
        self.assertEqual(len(events), 1)
        created = events[0]
        self.assertEqual(created.event_type, "created")
        self.assertIsNone(created.from_status)
        self.assertEqual(created.to_status, "draft")
        self.assertEqual(created.actor, "system")
        self.assertEqual(created.event_data["task_code"], task.task_code)

    def test_create_task_accepts_dataclass_request(self):
        request = TaskCreateRequest(
            title="dataclass request",
            agent_id=self.agent_id,
            executor_id=self.executor_id,
            model_id=self.model_id,
            budget_limit=Decimal("1.25"),
            actor="tester",
        )
        task = self.tasks.create_task(request)
        self.assertEqual(task.status, "draft")
        self.assertEqual(task.task_type, "general")
        self.assertEqual(task.budget_limit, Decimal("1.25000000"))
        self.assertEqual(self.tasks.get_task_events(task.id)[0].actor, "tester")

    def test_create_task_without_model_is_allowed(self):
        task = self.create_task(model_id=None)
        self.assertIsNone(task.model_id)
        self.assertEqual(task.budget_limit, Decimal("2.50000000"))

    def test_create_task_without_budget_is_allowed(self):
        task = self.create_task(budget_limit=None)
        self.assertIsNone(task.budget_limit)

    def test_create_task_validates_agent_exists(self):
        with self.assertRaises(NotFoundError) as ctx:
            self.create_task(agent_id=uuid.uuid4())
        self.assertIn("Agent", str(ctx.exception))

    def test_create_task_validates_model_exists(self):
        with self.assertRaises(NotFoundError) as ctx:
            self.create_task(model_id=uuid.uuid4())
        self.assertIn("Model", str(ctx.exception))

    def test_create_task_validates_executor_exists(self):
        with self.assertRaises(NotFoundError) as ctx:
            self.create_task(executor_id=uuid.uuid4())
        self.assertIn("Executor", str(ctx.exception))

    def test_create_task_rejects_disabled_config_entities(self):
        with self.assertRaises(ValidationError):
            self.create_task(agent_id=self.disabled_agent_id)
        with self.assertRaises(ValidationError):
            self.create_task(model_id=self.disabled_model_id)
        with self.assertRaises(ValidationError):
            self.create_task(executor_id=self.disabled_executor_id)

    def test_create_task_requires_agent_and_executor(self):
        request = self.make_task_request()
        request.pop("agent_id")
        with self.assertRaises(ValidationError):
            self.tasks.create_task(request)
        request = self.make_task_request()
        request.pop("executor_id")
        with self.assertRaises(ValidationError):
            self.tasks.create_task(request)

    def test_create_task_rejects_invalid_fields(self):
        bad_cases = [
            {"title": ""},
            {"title": "x" * 256},
            {"title": None},
            {"budget_limit": -1},
            {"budget_limit": "not-a-number"},
            {"max_retries": -1},
            {"timeout_seconds": 0},
            {"timeout_seconds": -5},
            {"priority": "high"},
            {"priority": True},
            {"approval_policy": ["not", "a", "mapping"]},
            {"execution_config": "not-a-mapping"},
            {"metadata": 123},
            {"task_type": ""},
            {"request_id": "x" * 129},
        ]
        for overrides in bad_cases:
            with self.subTest(overrides=overrides):
                with self.assertRaises(ValidationError):
                    self.create_task(**overrides)

    def test_create_task_rejects_unknown_request_field(self):
        request = self.make_task_request()
        request["unexpected_field"] = 1
        with self.assertRaises(ValidationError):
            self.tasks.create_task(request)
        with self.assertRaises(ValidationError):
            self.tasks.create_task("not-a-mapping")

    def test_create_task_validates_agent_id_format(self):
        with self.assertRaises(ValidationError):
            self.create_task(agent_id="not-a-uuid")


class TaskManagerQueryTests(CfapDBTestCase):
    def test_get_task_and_not_found(self):
        task = self.create_task()
        fetched = self.tasks.get_task(task.id)
        self.assertEqual(fetched.id, task.id)
        with self.assertRaises(NotFoundError):
            self.tasks.get_task(uuid.uuid4())
        with self.assertRaises(ValidationError):
            self.tasks.get_task("not-a-uuid")

    def test_list_tasks_filters_and_ordering(self):
        low = self.create_task(title="low", priority=1)
        high = self.create_task(title="high", priority=9)
        mid = self.create_task(title="mid", priority=5)
        other_agent = self.create_task(
            title="other-agent", priority=7, agent_id=self.agent_no_model_id
        )

        tasks = self.tasks.list_tasks({"agent_id": self.agent_id})
        self.assertEqual([t.id for t in tasks], [high.id, mid.id, low.id])

        only_high = self.tasks.list_tasks({"agent_id": self.agent_id, "priority": 9})
        self.assertEqual([t.id for t in only_high], [high.id])

        limited = self.tasks.list_tasks({"agent_id": self.agent_id, "limit": 2})
        self.assertEqual([t.id for t in limited], [high.id, mid.id])

        by_agent = self.tasks.list_tasks({"agent_id": self.agent_no_model_id})
        self.assertEqual([t.id for t in by_agent], [other_agent.id])

        drafts = self.tasks.list_tasks({"status": "draft", "agent_id": self.agent_id})
        self.assertEqual(len(drafts), 3)
        queued = self.tasks.list_tasks({"status": "queued"})
        self.assertEqual(queued, [])

    def test_list_tasks_rejects_invalid_filters(self):
        with self.assertRaises(ValidationError):
            self.tasks.list_tasks({"not_a_filter": 1})
        with self.assertRaises(ValidationError):
            self.tasks.list_tasks({"limit": -1})
        with self.assertRaises(ValidationError):
            self.tasks.list_tasks({"limit": 100000})

    def test_get_task_events_not_found(self):
        with self.assertRaises(NotFoundError):
            self.tasks.get_task_events(uuid.uuid4())


class TaskManagerSubmitCancelTests(CfapDBTestCase):
    def test_submit_without_pre_execution_goes_queued(self):
        task = self.create_task(approval_policy={})
        submitted = self.tasks.submit_task(task.id)
        self.assertEqual(submitted.status, "queued")
        events = self.tasks.get_task_events(task.id)
        self.assertEqual([e.event_type for e in events], ["created", "submitted"])
        self.assertEqual(events[-1].from_status, "draft")
        self.assertEqual(events[-1].to_status, "queued")
        self.assertFalse(events[-1].event_data["pre_execution_review"])

    def test_submit_with_pre_execution_goes_pending_review(self):
        task = self.create_task(approval_policy={"pre_execution": True})
        submitted = self.tasks.submit_task(task.id)
        self.assertEqual(submitted.status, "pending_review")
        events = self.tasks.get_task_events(task.id)
        self.assertEqual(events[-1].to_status, "pending_review")
        self.assertTrue(events[-1].event_data["pre_execution_review"])

    def test_submit_pre_execution_accepts_nested_policy(self):
        task = self.create_task(approval_policy={"pre_execution": {"required": True}})
        submitted = self.tasks.submit_task(task.id)
        self.assertEqual(submitted.status, "pending_review")

    def test_submit_twice_rejected(self):
        task = self.create_task()
        self.tasks.submit_task(task.id)
        with self.assertRaises(InvalidTransition) as ctx:
            self.tasks.submit_task(task.id)
        self.assertEqual(ctx.exception.from_status, "queued")
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        self.assertEqual(len(self.tasks.get_task_events(task.id)), 2)

    def test_submit_pending_review_task_rejected(self):
        task = self.create_task(approval_policy={"pre_execution": True})
        self.tasks.submit_task(task.id)
        with self.assertRaises(InvalidTransition):
            self.tasks.submit_task(task.id)
        self.assertEqual(self.tasks.get_task(task.id).status, "pending_review")

    def test_cancel_queued_task(self):
        task = self.create_queued_task()
        cancelled = self.tasks.cancel_task(task.id, actor="operator-1")
        self.assertEqual(cancelled.status, "cancelled")
        self.assertIsNotNone(cancelled.completed_at)
        events = self.tasks.get_task_events(task.id)
        self.assertEqual(events[-1].event_type, "cancelled")
        self.assertEqual(events[-1].from_status, "queued")
        self.assertEqual(events[-1].to_status, "cancelled")
        self.assertEqual(events[-1].actor, "operator-1")

    def test_cancel_running_task(self):
        task = self.create_running_task()
        cancelled = self.tasks.cancel_task(task.id)
        self.assertEqual(cancelled.status, "cancelled")

    def test_cancel_draft_and_terminal_rejected(self):
        task = self.create_task()
        with self.assertRaises(InvalidTransition):
            self.tasks.cancel_task(task.id)
        self.assertEqual(self.tasks.get_task(task.id).status, "draft")

        queued = self.create_queued_task()
        self.tasks.cancel_task(queued.id)
        with self.assertRaises(InvalidTransition):
            self.tasks.cancel_task(queued.id)

    def test_cancel_missing_task(self):
        with self.assertRaises(NotFoundError):
            self.tasks.cancel_task(uuid.uuid4())


class TaskManagerUpdateTests(CfapDBTestCase):
    def test_update_basic_fields_and_event(self):
        task = self.create_task()
        updated = self.tasks.update_task(
            task.id,
            {
                "title": "new title",
                "priority": 9,
                "budget_limit": "7.5",
                "metadata": {"a": 1},
                "timeout_seconds": 120,
            },
            actor="operator-2",
        )
        self.assertEqual(updated.title, "new title")
        self.assertEqual(updated.priority, 9)
        self.assertEqual(updated.budget_limit, Decimal("7.50000000"))
        self.assertEqual(updated.metadata, {"a": 1})
        self.assertEqual(updated.timeout_seconds, 120)
        self.assertEqual(updated.status, "draft")
        events = self.tasks.get_task_events(task.id)
        self.assertEqual([e.event_type for e in events], ["created", "updated"])
        self.assertEqual(
            events[-1].event_data["changed_fields"],
            ["budget_limit", "metadata", "priority", "timeout_seconds", "title"],
        )
        self.assertEqual(events[-1].actor, "operator-2")
        self.assertIsNone(events[-1].from_status)
        self.assertIsNone(events[-1].to_status)

    def test_update_rejects_invalid_changes(self):
        task = self.create_task()
        for changes in [
            {},
            {"status": "queued"},
            {"task_code": "X"},
            {"actual_cost": 1},
            {"retry_count": 1},
            {"unknown": 1},
            {"budget_limit": -1},
            {"title": ""},
            {"timeout_seconds": 0},
            {"priority": "high"},
            {"max_retries": -1},
            {"approval_policy": None},
            {"metadata": "not-mapping"},
        ]:
            with self.subTest(changes=changes):
                with self.assertRaises(ValidationError):
                    self.tasks.update_task(task.id, changes)
        self.assertEqual(self.tasks.get_task(task.id).status, "draft")
        self.assertEqual(len(self.tasks.get_task_events(task.id)), 1)

    def test_update_rejects_non_mapping_changes(self):
        task = self.create_task()
        with self.assertRaises(ValidationError):
            self.tasks.update_task(task.id, ["title"])
        with self.assertRaises(NotFoundError):
            self.tasks.update_task(uuid.uuid4(), {"title": "x"})

    def test_update_execution_config_allowed_before_execution(self):
        task = self.create_queued_task()
        updated = self.tasks.update_task(
            task.id, {"execution_config": {"workspace": "/tmp/new"}}
        )
        self.assertEqual(updated.execution_config, {"workspace": "/tmp/new"})

    def test_update_execution_config_locked_after_execution_starts(self):
        task = self.create_queued_task()
        self.tasks.transition_task(task.id, "dispatching")
        with self.assertRaises(ValidationError) as ctx:
            self.tasks.update_task(task.id, {"execution_config": {"workspace": "/tmp/other"}})
        self.assertIn("execution_config", str(ctx.exception))
        # 其它字段仍可更新
        updated = self.tasks.update_task(task.id, {"title": "still editable"})
        self.assertEqual(updated.title, "still editable")

        running = self.create_running_task()
        with self.assertRaises(ValidationError):
            self.tasks.update_task(running.id, {"execution_config": {"x": 1}})

    def test_update_max_retries_cannot_drop_below_retry_count(self):
        task = self.create_task(max_retries=2)
        self.tasks.submit_task(task.id)
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")
        execution = self.executions.create_execution(task.id)
        retry = self.executions.retry_execution(execution.id)
        self.assertEqual(self.tasks.get_task(task.id).retry_count, 1)
        self.assertEqual(retry.retry_of, execution.id)
        with self.assertRaises(ValidationError):
            self.tasks.update_task(task.id, {"max_retries": 0})
        updated = self.tasks.update_task(task.id, {"max_retries": 1})
        self.assertEqual(updated.max_retries, 1)

    def test_update_rejected_on_completed_and_terminal_tasks(self):
        cancelled = self.create_queued_task()
        self.tasks.cancel_task(cancelled.id)

        completed = self.create_running_task()
        self.tasks.transition_task(completed.id, "completed")

        accepted = self.create_running_task()
        self.tasks.transition_task(accepted.id, "completed")
        self.tasks.transition_task(accepted.id, "accepted")

        failed = self.create_running_task()
        self.tasks.transition_task(failed.id, "failed")

        rejected = self.create_task(approval_policy={"pre_execution": True})
        self.tasks.submit_task(rejected.id)
        self.tasks.transition_task(rejected.id, "rejected")

        for task, label in (
            (cancelled, "cancelled"),
            (completed, "completed"),
            (accepted, "accepted"),
            (failed, "failed"),
            (rejected, "rejected"),
        ):
            for changes in (
                {"title": "rewritten"},
                {"budget_limit": "999"},
                {"max_retries": 9},
                {"approval_policy": {"pre_execution": True}},
                {"metadata": {"tampered": True}},
                {"execution_config": {"workspace": "/tmp/hacked"}},
            ):
                with self.subTest(status=label, changes=changes):
                    with self.assertRaises(ValidationError):
                        self.tasks.update_task(task.id, changes)
        self.assertEqual(self.tasks.get_task(cancelled.id).title, cancelled.title)
        self.assertEqual(self.tasks.get_task(completed.id).title, completed.title)


class TaskManagerTransitionAndLeaseTests(CfapDBTestCase):
    def test_generic_transition_writes_event_and_started_at(self):
        task = self.create_queued_task()
        dispatching = self.tasks.transition_task(task.id, "dispatching", actor="dispatcher-1")
        self.assertEqual(dispatching.status, "dispatching")
        self.assertIsNotNone(dispatching.started_at)
        running = self.tasks.transition_task(task.id, "running")
        self.assertEqual(running.status, "running")
        events = self.tasks.get_task_events(task.id)
        self.assertEqual(events[-2].from_status, "queued")
        self.assertEqual(events[-2].to_status, "dispatching")
        self.assertEqual(events[-2].event_type, "status_changed")
        self.assertEqual(events[-2].actor, "dispatcher-1")
        self.assertEqual(events[-1].from_status, "dispatching")
        self.assertEqual(events[-1].to_status, "running")

    def test_illegal_transition_rejected_without_event(self):
        task = self.create_queued_task()
        event_count = len(self.tasks.get_task_events(task.id))
        with self.assertRaises(InvalidTransition) as ctx:
            self.tasks.transition_task(task.id, "completed")
        self.assertEqual(ctx.exception.entity, "task")
        self.assertEqual(ctx.exception.from_status, "queued")
        self.assertEqual(ctx.exception.to_status, "completed")
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        self.assertEqual(len(self.tasks.get_task_events(task.id)), event_count)

    def test_transition_missing_task(self):
        with self.assertRaises(NotFoundError):
            self.tasks.transition_task(uuid.uuid4(), "queued")

    def test_valid_lease_token_required_for_guarded_transition(self):
        task = self.create_queued_task()
        lease = self.leases.acquire(task.id, "dispatcher-1")
        running_lease = self.tasks.transition_task(
            task.id, "dispatching", lease_token=lease.lease_token
        )
        self.assertEqual(running_lease.status, "dispatching")

        # 伪造 token 被拒
        with self.assertRaises(LeaseLost):
            self.tasks.transition_task(task.id, "running", lease_token=uuid.uuid4())
        self.assertEqual(self.tasks.get_task(task.id).status, "dispatching")

        # 换持有人（旧 token 失效）后，旧 token 不能再更新任务
        self.leases.release(task.id, lease.lease_token)
        new_lease = self.leases.acquire(task.id, "dispatcher-2")
        with self.assertRaises(LeaseLost):
            self.tasks.transition_task(task.id, "running", lease_token=lease.lease_token)
        self.assertEqual(self.tasks.get_task(task.id).status, "dispatching")
        moved = self.tasks.transition_task(task.id, "running", lease_token=new_lease.lease_token)
        self.assertEqual(moved.status, "running")

    def test_expired_lease_token_cannot_update_task(self):
        from datetime import timedelta

        from cfap.db import utcnow

        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1000, now=t0)
        expired_now = t0 + timedelta(seconds=5)
        # 过期后但未回收：verify 已经拒绝
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, task_id=task.id, now=expired_now)
        self.leases.expire_stale(expired_now)
        new_lease = self.leases.acquire(task.id, "dispatcher-2", now=expired_now)
        with self.assertRaises(LeaseLost):
            self.tasks.transition_task(task.id, "dispatching", lease_token=lease.lease_token)
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        dispatched = self.tasks.transition_task(
            task.id, "dispatching", lease_token=new_lease.lease_token
        )
        self.assertEqual(dispatched.status, "dispatching")

    def test_require_lease_without_token_rejected(self):
        task = self.create_queued_task()
        with self.assertRaises(LeaseLost):
            self.tasks.transition_task(task.id, "dispatching", require_lease=True)
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")

    def test_status_update_and_event_are_same_transaction(self):
        task = self.create_task()
        event_count = len(self.tasks.get_task_events(task.id))
        with mock.patch(
            "cfap.repo.events.append_task_event", side_effect=RuntimeError("event write failed")
        ):
            with self.assertRaises(RuntimeError):
                self.tasks.submit_task(task.id)
        # 事件写入失败 → 状态更新必须一并回滚
        self.assertEqual(self.tasks.get_task(task.id).status, "draft")
        self.assertEqual(len(self.tasks.get_task_events(task.id)), event_count)

    def test_task_events_append_only_via_trigger(self):
        task = self.create_task()
        import psycopg

        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE task_events SET actor = 'x' WHERE task_id = %s",
            (task.id,),
        )


if __name__ == "__main__":
    unittest.main()
