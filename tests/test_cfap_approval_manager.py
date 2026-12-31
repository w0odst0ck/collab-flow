"""ApprovalManager 测试（CFAP-03 §10 / CFAP-05 §7.4）。

覆盖：执行前审批（pending_review -> queued / rejected）、最终验收（awaiting_approval
/ completed -> accepted / rejected / retry_waiting）、审批记录持久化（审批人/理由/
时间）、审批超时策略（自动取消 + 过期拒绝 + 可配置/可禁用）、拒绝后任务处理、
tool_permission / execution_checkpoint 标 unavailable、Dispatcher 自动创建验收审批。
全部使用本地 PostgreSQL 测试事务，不联网。
"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from datetime import timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.approval_manager import ApprovalManager
from cfap.db import utcnow
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.errors import (
    ApprovalExpired,
    ApprovalUnavailable,
    ConflictError,
    NotFoundError,
    ValidationError,
)
from cfap.event_worker import EventWorker
from cfap.repo import approvals as approvals_repo
from cfap.runtime_adapter import StubRuntimeAdapter


class ApprovalTestBase(CfapDBTestCase):
    def setUp(self):
        super().setUp()
        self._saved_env = {}
        for key in list(os.environ):
            if key.startswith("CFAP_APPROVAL_TIMEOUT"):
                self._saved_env[key] = os.environ.pop(key)
        self.addCleanup(lambda: os.environ.update(self._saved_env))

    def _manager(self, **config):
        return ApprovalManager(self.conn, config=config or None)

    def _pending_review_task(self, approval_policy=None):
        policy = approval_policy or {"pre_execution": True}
        task = self.create_task(approval_policy=policy)
        return self.tasks.submit_task(task.id)

    def _awaiting_task(self, approval_policy=None, **task_overrides):
        policy = approval_policy or {"final_acceptance": True}
        task = self.create_running_task(approval_policy=policy, **task_overrides)
        execution = self.executions.create_execution(task.id)
        self.tasks.transition_task(task.id, "completed")
        self.tasks.transition_task(task.id, "awaiting_approval")
        return self.tasks.get_task(task.id), execution

    def _backdate_approval(self, approval_id, seconds: int):
        self.conn.execute(
            "UPDATE approvals SET created_at = %s WHERE id = %s",
            (utcnow() - timedelta(seconds=seconds), approval_id),
        )

    def _events(self, task_id, event_type=None):
        events = self.tasks.get_task_events(task_id)
        if event_type is not None:
            events = [e for e in events if e.event_type == event_type]
        return events


class PreExecutionApprovalTests(ApprovalTestBase):
    def test_create_pre_execution_approval(self):
        task = self._pending_review_task()
        approval = self._manager().create_approval(
            task.id, "pre_execution", requested_by="alice"
        )
        self.assertEqual(approval.task_id, task.id)
        self.assertEqual(approval.approval_type, "pre_execution")
        self.assertEqual(approval.status, "pending")
        self.assertIsNone(approval.decision)
        self.assertEqual(approval.requested_by, "alice")
        self.assertIsNone(approval.reviewed_by)
        self.assertIsNone(approval.reviewed_at)
        requested = self._events(task.id, "approval_requested")
        self.assertEqual(len(requested), 1)
        self.assertEqual(requested[0].event_data["approval_id"], str(approval.id))

    def test_create_requires_pending_review_status(self):
        task = self.create_task(approval_policy={"pre_execution": True})
        with self.assertRaises(ConflictError):
            self._manager().create_approval(task.id, "pre_execution")
        queued = self.create_queued_task()
        with self.assertRaises(ConflictError):
            self._manager().create_approval(queued.id, "pre_execution")

    def test_create_is_idempotent_for_pending(self):
        task = self._pending_review_task()
        manager = self._manager()
        first = manager.create_approval(task.id, "pre_execution")
        second = manager.create_approval(task.id, "pre_execution", requested_by="bob")
        self.assertEqual(first.id, second.id)
        self.assertEqual(len(approvals_repo.list_by_task(self.conn, task.id)), 1)
        self.assertEqual(len(self._events(task.id, "approval_requested")), 1)

    def test_approve_moves_task_to_queued_and_records_reviewer(self):
        task = self._pending_review_task()
        manager = self._manager()
        approval = manager.create_approval(task.id, "pre_execution")
        approved = manager.approve(approval.id, "reviewer-1", reason="looks good")
        self.assertEqual(approved.status, "approved")
        self.assertEqual(approved.decision, "approved")
        self.assertEqual(approved.reviewed_by, "reviewer-1")
        self.assertEqual(approved.reason, "looks good")
        self.assertIsNotNone(approved.reviewed_at)
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        transitioned = [
            e
            for e in self._events(task.id, "approval_approved")
            if e.from_status == "pending_review" and e.to_status == "queued"
        ]
        self.assertEqual(len(transitioned), 1)
        self.assertEqual(transitioned[0].actor, "reviewer-1")
        self.assertEqual(transitioned[0].event_data["approval_id"], str(approval.id))
        self.assertEqual(manager.list_pending_approvals(task_id=task.id), [])
        self.assertEqual(manager.get_approval(approval.id).status, "approved")

    def test_reject_moves_task_to_rejected(self):
        task = self._pending_review_task()
        manager = self._manager()
        approval = manager.create_approval(task.id, "pre_execution")
        rejected = manager.reject(approval.id, "reviewer-2", reason="not allowed")
        self.assertEqual(rejected.status, "rejected")
        self.assertEqual(rejected.decision, "rejected")
        self.assertEqual(rejected.reviewed_by, "reviewer-2")
        self.assertEqual(rejected.reason, "not allowed")
        updated = self.tasks.get_task(task.id)
        self.assertEqual(updated.status, "rejected")
        self.assertIsNotNone(updated.completed_at)
        self.assertEqual(len(self._events(task.id, "approval_rejected")), 1)

    def test_cannot_decide_twice(self):
        task = self._pending_review_task()
        manager = self._manager()
        approval = manager.create_approval(task.id, "pre_execution")
        manager.approve(approval.id, "reviewer-a", reason="first")
        with self.assertRaises(ConflictError):
            manager.approve(approval.id, "reviewer-b", reason="second")
        with self.assertRaises(ConflictError):
            manager.reject(approval.id, "reviewer-b", reason="third")
        stored = manager.get_approval(approval.id)
        self.assertEqual(stored.status, "approved")
        self.assertEqual(stored.reviewed_by, "reviewer-a")
        self.assertEqual(stored.reason, "first")

    def test_reviewer_validation_and_missing_approval(self):
        task = self._pending_review_task()
        manager = self._manager()
        approval = manager.create_approval(task.id, "pre_execution")
        for reviewer in (None, "", "   ", "x" * 129):
            with self.subTest(reviewer=reviewer), self.assertRaises(ValidationError):
                manager.approve(approval.id, reviewer)
        with self.assertRaises(NotFoundError):
            manager.get_approval(uuid.uuid4())
        with self.assertRaises(NotFoundError):
            manager.approve(uuid.uuid4(), "reviewer")
        with self.assertRaises(ValidationError):
            manager.reject(approval.id, "reviewer", reason=123)


class FinalAcceptanceTests(ApprovalTestBase):
    def test_approve_moves_awaiting_approval_to_accepted(self):
        task, execution = self._awaiting_task()
        manager = self._manager()
        approval = manager.create_approval(
            task.id, "final_acceptance", execution_id=execution.id, requested_by="worker"
        )
        self.assertEqual(approval.execution_id, execution.id)
        approved = manager.approve(approval.id, "reviewer-1", reason="accepted")
        self.assertEqual(approved.status, "approved")
        self.assertEqual(self.tasks.get_task(task.id).status, "accepted")
        transitioned = [
            e
            for e in self._events(task.id, "approval_approved")
            if e.from_status == "awaiting_approval" and e.to_status == "accepted"
        ]
        self.assertEqual(len(transitioned), 1)

    def test_approve_from_completed_moves_directly_to_accepted(self):
        task = self.create_running_task(approval_policy={"final_acceptance": True})
        self.tasks.transition_task(task.id, "completed")
        manager = self._manager()
        approval = manager.create_approval(task.id, "final_acceptance")
        manager.approve(approval.id, "reviewer-1", reason="accept")
        self.assertEqual(self.tasks.get_task(task.id).status, "accepted")

    def test_reject_defaults_to_rejected(self):
        task, execution = self._awaiting_task()
        manager = self._manager()
        approval = manager.create_approval(
            task.id, "final_acceptance", execution_id=execution.id
        )
        rejected = manager.reject(approval.id, "reviewer-2", reason="bad quality")
        self.assertEqual(rejected.status, "rejected")
        self.assertEqual(self.tasks.get_task(task.id).status, "rejected")

    def test_reject_can_route_to_retry_waiting_by_policy(self):
        policy = {
            "final_acceptance": {"reject_action": "retry_waiting"},
        }
        task, _execution = self._awaiting_task(approval_policy=policy)
        manager = self._manager()
        approval = manager.create_approval(task.id, "final_acceptance")
        manager.reject(approval.id, "reviewer-2", reason="retry please")
        updated = self.tasks.get_task(task.id)
        self.assertEqual(updated.status, "retry_waiting")
        events = self._events(task.id, "approval_rejected")
        self.assertTrue(
            any(
                e.event_data.get("reject_to") == "retry_waiting" for e in events
            )
        )

    def test_reject_top_level_on_reject_policy_alias(self):
        policy = {"final_acceptance": True, "on_reject": "retry"}
        task, _execution = self._awaiting_task(approval_policy=policy)
        manager = self._manager()
        approval = manager.create_approval(task.id, "final_acceptance")
        manager.reject(approval.id, "reviewer-2", reason="retry")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

    def test_retry_waiting_falls_back_to_rejected_when_retries_exhausted(self):
        policy = {"final_acceptance": {"reject_action": "retry_waiting"}}
        task, _execution = self._awaiting_task(
            approval_policy=policy, max_retries=0
        )
        manager = self._manager()
        approval = manager.create_approval(task.id, "final_acceptance")
        manager.reject(approval.id, "reviewer-2", reason="retry")
        self.assertEqual(self.tasks.get_task(task.id).status, "rejected")

    def test_reject_from_completed_first_enters_awaiting_approval(self):
        task = self.create_running_task(approval_policy={"final_acceptance": True})
        self.tasks.transition_task(task.id, "completed")
        manager = self._manager()
        approval = manager.create_approval(task.id, "final_acceptance")
        manager.reject(approval.id, "reviewer-2", reason="rejected")
        self.assertEqual(self.tasks.get_task(task.id).status, "rejected")
        events = self.tasks.get_task_events(task.id)
        types = [e.event_type for e in events]
        self.assertIn("awaiting_approval", types)
        self.assertIn("approval_rejected", types)

    def test_create_requires_awaiting_or_completed(self):
        task = self.create_running_task(approval_policy={"final_acceptance": True})
        with self.assertRaises(ConflictError):
            self._manager().create_approval(task.id, "final_acceptance")

    def test_create_validates_execution_ownership(self):
        task, _execution = self._awaiting_task()
        other_task = self.create_queued_task()
        other_execution = self.executions.create_execution(other_task.id)
        with self.assertRaises(ValidationError):
            self._manager().create_approval(
                task.id, "final_acceptance", execution_id=other_execution.id
            )
        with self.assertRaises(NotFoundError):
            self._manager().create_approval(
                task.id, "final_acceptance", execution_id=uuid.uuid4()
            )


class ApprovalCapabilityTests(ApprovalTestBase):
    def test_tool_permission_is_marked_unavailable(self):
        task = self.create_task()
        with self.assertRaises(ApprovalUnavailable) as ctx:
            self._manager().create_approval(task.id, "tool_permission")
        self.assertEqual(ctx.exception.details["status"], "unavailable")
        self.assertEqual(ctx.exception.details["approval_type"], "tool_permission")
        self.assertEqual(approvals_repo.list_by_task(self.conn, task.id), [])

    def test_execution_checkpoint_is_marked_unavailable(self):
        task = self.create_task()
        with self.assertRaises(ApprovalUnavailable) as ctx:
            self._manager().create_approval(task.id, "execution_checkpoint")
        self.assertEqual(ctx.exception.details["status"], "unavailable")

    def test_capabilities_report_supported_and_unavailable(self):
        manager = self._manager()
        caps = manager.capabilities()
        self.assertTrue(caps["pre_execution"]["supported"])
        self.assertTrue(caps["final_acceptance"]["supported"])
        for name in ("tool_permission", "execution_checkpoint"):
            self.assertFalse(caps[name]["supported"])
            self.assertEqual(caps[name]["status"], "unavailable")
            self.assertTrue(caps[name]["reason"])
        self.assertFalse(ApprovalManager.supports_mid_execution_approval())
        self.assertTrue(manager.approval_capability("pre_execution")["supported"])

    def test_invalid_approval_type_rejected(self):
        task = self.create_task()
        with self.assertRaises(ValidationError):
            self._manager().create_approval(task.id, "made_up")
        with self.assertRaises(ValidationError):
            self._manager().approval_capability("made_up")


class ApprovalTimeoutTests(ApprovalTestBase):
    def test_list_pending_auto_cancels_expired_approval(self):
        task = self._pending_review_task()
        manager = self._manager(timeout_seconds=60)
        approval = manager.create_approval(task.id, "pre_execution")
        self._backdate_approval(approval.id, 120)
        self.assertEqual(manager.list_pending_approvals(task_id=task.id), [])
        cancelled = manager.get_approval(approval.id)
        self.assertEqual(cancelled.status, "cancelled")
        self.assertEqual(cancelled.reason, "审批超时自动取消")
        expired_events = self._events(task.id, "approval_expired")
        self.assertEqual(len(expired_events), 1)
        self.assertEqual(expired_events[0].event_data["approval_id"], str(approval.id))

    def test_expire_pending_approvals_returns_summary(self):
        task = self._pending_review_task()
        manager = self._manager(timeout_seconds=60)
        approval = manager.create_approval(task.id, "pre_execution")
        self._backdate_approval(approval.id, 120)
        summary = manager.expire_pending_approvals(task_id=task.id)
        self.assertEqual(summary["checked"], 1)
        self.assertEqual(summary["expired_count"], 1)
        self.assertEqual(summary["expired"], [str(approval.id)])
        # 幂等：第二次没有 pending 可取消
        again = manager.expire_pending_approvals(task_id=task.id)
        self.assertEqual(again["expired_count"], 0)

    def test_approve_expired_raises_and_does_not_mutate(self):
        task = self._pending_review_task()
        manager = self._manager(timeout_seconds=60)
        approval = manager.create_approval(task.id, "pre_execution")
        self._backdate_approval(approval.id, 120)
        with self.assertRaises(ApprovalExpired):
            manager.approve(approval.id, "reviewer")
        with self.assertRaises(ApprovalExpired):
            manager.reject(approval.id, "reviewer", reason="late")
        stored = manager.get_approval(approval.id)
        self.assertEqual(stored.status, "pending")
        self.assertEqual(self.tasks.get_task(task.id).status, "pending_review")

    def test_timeout_disabled_when_none(self):
        task = self._pending_review_task()
        manager = self._manager(timeout_seconds=None)
        approval = manager.create_approval(task.id, "pre_execution")
        self._backdate_approval(approval.id, 10_000_000)
        self.assertIsNone(manager.timeout_seconds_for(approval))
        pending = manager.list_pending_approvals(task_id=task.id)
        self.assertEqual([a.id for a in pending], [approval.id])

    def test_task_policy_timeout_overrides_config(self):
        task = self._pending_review_task(
            approval_policy={"pre_execution": True, "approval_timeout_seconds": 30}
        )
        manager = self._manager(timeout_seconds=3600)
        approval = manager.create_approval(task.id, "pre_execution")
        self.assertEqual(manager.timeout_seconds_for(approval), 30.0)
        self._backdate_approval(approval.id, 60)
        self.assertEqual(manager.list_pending_approvals(task_id=task.id), [])

    def test_env_timeout_fallback(self):
        task = self._pending_review_task()
        manager = self._manager()
        approval = manager.create_approval(task.id, "pre_execution")
        with mock.patch.dict(
            os.environ, {"CFAP_APPROVAL_TIMEOUT_SECONDS": "10"}
        ):
            self.assertEqual(manager.timeout_seconds_for(approval), 10.0)

    def test_create_replaces_expired_pending_approval(self):
        task = self._pending_review_task()
        manager = self._manager(timeout_seconds=60)
        first = manager.create_approval(task.id, "pre_execution")
        self._backdate_approval(first.id, 120)
        second = manager.create_approval(task.id, "pre_execution", requested_by="bob")
        self.assertNotEqual(first.id, second.id)
        self.assertEqual(manager.get_approval(first.id).status, "cancelled")
        self.assertEqual(manager.get_approval(second.id).status, "pending")
        statuses = sorted(a.status for a in manager.list_approvals(task_id=task.id))
        self.assertEqual(statuses, ["cancelled", "pending"])
        self.assertEqual(len(self._events(task.id, "approval_expired")), 1)
        self.assertEqual(len(self._events(task.id, "approval_requested")), 2)

    def test_invalid_timeout_config_raises_validation_error(self):
        task = self._pending_review_task()
        manager = self._manager(timeout_seconds="abc")
        approval = manager.create_approval(task.id, "pre_execution")
        with self.assertRaises(ValidationError):
            manager.timeout_seconds_for(approval)


class EventWorkerApprovalIntegrationTests(ApprovalTestBase):
    def test_event_worker_auto_creates_final_acceptance_approval(self):
        task = self.create_running_task(
            approval_policy={"final_acceptance": True}, timeout_seconds=600
        )
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        worker = EventWorker(self.conn)
        stored = worker.receive_event(
            execution.id,
            {
                "type": "session.status_idle",
                "id": "evt-approval-idle",
                "processed_at": "2026-12-30T00:00:01Z",
                "stop_reason": {"type": "end_turn"},
            },
        )
        result = worker.process_event(stored.id)
        self.assertEqual(result["status"], "processed")
        self.assertEqual(self.tasks.get_task(task.id).status, "awaiting_approval")
        manager = self._manager()
        pending = manager.list_pending_approvals(task_id=task.id)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0].approval_type, "final_acceptance")
        self.assertEqual(pending[0].execution_id, execution.id)
        self.assertEqual(pending[0].requested_by, "event_worker")
        manager.approve(pending[0].id, "reviewer-ew", reason="ok")
        self.assertEqual(self.tasks.get_task(task.id).status, "accepted")


class DispatcherApprovalIntegrationTests(ApprovalTestBase):
    def test_dispatcher_auto_creates_final_acceptance_approval(self):
        task = self.create_queued_task(
            timeout_seconds=600, approval_policy={"final_acceptance": True}
        )
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = Dispatcher(
            self.conn,
            adapter=stub,
            owner_id="approval-dispatcher",
            config=DispatcherConfig(
                poll_interval_s=0.0,
                max_concurrency=10,
                max_concurrency_per_agent=10,
                max_concurrency_per_model=10,
            ),
        )
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        stub.complete_execution(execution.runtime_execution_id, {"ok": True})
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "awaiting_approval")

        manager = self._manager()
        pending = manager.list_pending_approvals(task_id=task.id)
        self.assertEqual(len(pending), 1)
        approval = pending[0]
        self.assertEqual(approval.approval_type, "final_acceptance")
        self.assertEqual(approval.execution_id, execution.id)
        self.assertEqual(approval.requested_by, "approval-dispatcher")

        manager.approve(approval.id, "reviewer-final", reason="ship it")
        self.assertEqual(self.tasks.get_task(task.id).status, "accepted")
        # 再跑一轮不会重复创建审批
        dispatcher.dispatch_once()
        self.assertEqual(
            len(manager.list_approvals(task_id=task.id)), 1
        )

    def test_dispatcher_does_not_create_approval_without_policy(self):
        task = self.create_queued_task(timeout_seconds=600, approval_policy={})
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = Dispatcher(
            self.conn,
            adapter=stub,
            owner_id="approval-dispatcher-2",
            config=DispatcherConfig(
                poll_interval_s=0.0,
                max_concurrency=10,
                max_concurrency_per_agent=10,
                max_concurrency_per_model=10,
            ),
        )
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        stub.complete_execution(execution.runtime_execution_id, {"ok": True})
        dispatcher.dispatch_once()
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(approvals_repo.list_by_task(self.conn, task.id), [])


if __name__ == "__main__":
    unittest.main()
