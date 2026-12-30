"""Dispatcher 常驻调度测试（CFAP-03 §4 / CFAP-05 §4.5 §4.6）。

覆盖：认领、优先级、并发上限（全局 / per-agent / per-model）、幂等、
租约（token 失效 / 过期重认领 / 续期）、超时、失败重试与指数退避、
重启恢复、租约过期对账、常驻循环与 CLI。
"""

from __future__ import annotations

import contextlib
import io
import os
import sys
import threading
import time
import unittest
import uuid
from datetime import timedelta
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap import db as db_module
from cfap.db import utcnow
from cfap.dispatcher import (
    NON_TERMINAL_EXECUTION_STATUSES,
    Dispatcher,
    DispatcherConfig,
    DispatchResult,
    _build_adapter,
    _build_parser,
    main,
)
from cfap.errors import LeaseLost, ValidationError
from cfap.openma_adapter import OpenMAAdapter
from cfap.repo import agent_sessions as agent_sessions_repo
from cfap.repo import executions as executions_repo
from cfap.repo import tasks as tasks_repo
from cfap.runtime_adapter import StubRuntimeAdapter


class _NonClosingConn:
    """测试用连接包装：close() 不关闭外层事务连接。"""

    def __init__(self, conn):
        self._conn = conn

    def close(self):
        return None

    def __getattr__(self, name):
        return getattr(self._conn, name)


class DispatcherConfigTests(unittest.TestCase):
    def test_defaults_match_taskbook(self):
        config = DispatcherConfig()
        self.assertEqual(config.poll_interval_s, 1.0)
        self.assertEqual(config.max_concurrency, 2)
        self.assertEqual(config.max_concurrency_per_agent, 1)
        self.assertEqual(config.max_concurrency_per_model, 2)
        self.assertEqual(config.lease_ttl_ms, 60_000)
        self.assertFalse(config.dry_run)
        self.assertEqual(config.retry_backoff_base_s, 5.0)
        self.assertEqual(config.retry_backoff_factor, 2.0)
        self.assertEqual(config.retry_backoff_cap_s, 300.0)

    def test_from_env_overrides(self):
        config = DispatcherConfig.from_env(
            {
                "CFAP_DISPATCHER_POLL_INTERVAL_S": "0.25",
                "CFAP_DISPATCHER_MAX_CONCURRENCY": "4",
                "CFAP_DISPATCHER_MAX_CONCURRENCY_PER_AGENT": "3",
                "CFAP_DISPATCHER_MAX_CONCURRENCY_PER_MODEL": "5",
                "CFAP_DISPATCHER_LEASE_TTL_MS": "15000",
                "CFAP_DISPATCHER_DRY_RUN": "true",
                "CFAP_DISPATCHER_RETRY_BACKOFF_BASE_S": "2",
                "CFAP_DISPATCHER_RETRY_BACKOFF_FACTOR": "3",
                "CFAP_DISPATCHER_RETRY_BACKOFF_CAP_S": "60",
            }
        )
        self.assertEqual(config.poll_interval_s, 0.25)
        self.assertEqual(config.max_concurrency, 4)
        self.assertEqual(config.max_concurrency_per_agent, 3)
        self.assertEqual(config.max_concurrency_per_model, 5)
        self.assertEqual(config.lease_ttl_ms, 15_000)
        self.assertTrue(config.dry_run)
        self.assertEqual(config.retry_backoff_base_s, 2.0)
        self.assertEqual(config.retry_backoff_factor, 3.0)
        self.assertEqual(config.retry_backoff_cap_s, 60.0)

    def test_from_env_empty_uses_defaults(self):
        config = DispatcherConfig.from_env({})
        self.assertEqual(config, DispatcherConfig())

    def test_from_env_malformed_values_raise_validation_error(self):
        # M-13：env 解析失败统一抛 ValidationError，而不是裸 ValueError/TypeError
        with self.assertRaises(ValidationError):
            DispatcherConfig.from_env({"CFAP_DISPATCHER_POLL_INTERVAL_S": "abc"})
        with self.assertRaises(ValidationError):
            DispatcherConfig.from_env({"CFAP_DISPATCHER_MAX_CONCURRENCY": "1.5"})
        with self.assertRaises(ValidationError):
            DispatcherConfig.from_env({"CFAP_DISPATCHER_LEASE_TTL_MS": "not-a-number"})

    def test_invalid_config_rejected(self):
        with self.assertRaises(ValidationError):
            DispatcherConfig(max_concurrency=0)
        with self.assertRaises(ValidationError):
            DispatcherConfig(max_concurrency_per_agent=0)
        with self.assertRaises(ValidationError):
            DispatcherConfig(max_concurrency_per_model=0)
        with self.assertRaises(ValidationError):
            DispatcherConfig(poll_interval_s=-1)
        with self.assertRaises(ValidationError):
            DispatcherConfig(lease_ttl_ms=-1)
        with self.assertRaises(ValidationError):
            DispatcherConfig(retry_backoff_base_s=-1)
        with self.assertRaises(ValidationError):
            DispatcherConfig(retry_backoff_factor=0)
        with self.assertRaises(ValidationError):
            DispatcherConfig(retry_backoff_cap_s=-1)
        with self.assertRaises(ValidationError):
            DispatcherConfig(dry_run="yes")
        with self.assertRaises(ValidationError):
            DispatcherConfig(max_concurrency=True)

    def test_backoff_is_exponential_and_capped(self):
        config = DispatcherConfig(
            retry_backoff_base_s=5.0, retry_backoff_factor=2.0, retry_backoff_cap_s=60.0
        )
        self.assertEqual(config.backoff_seconds(0), 5.0)
        self.assertEqual(config.backoff_seconds(1), 10.0)
        self.assertEqual(config.backoff_seconds(2), 20.0)
        self.assertEqual(config.backoff_seconds(3), 40.0)
        self.assertEqual(config.backoff_seconds(4), 60.0)
        self.assertEqual(config.backoff_seconds(50), 60.0)

    def test_dispatch_result_summary(self):
        result = DispatchResult()
        self.assertEqual(result.summary(), "claimed=0 started=0 completed=0 failed=0 timed_out=0 reconciled=0")
        result.claimed.append(uuid.uuid4())
        self.assertEqual(result.counts()["claimed"], 1)


class DispatcherTestBase(CfapDBTestCase):
    def _config(self, **overrides) -> DispatcherConfig:
        defaults = {
            "poll_interval_s": 0.0,
            "max_concurrency": 10,
            "max_concurrency_per_agent": 10,
            "max_concurrency_per_model": 10,
            "lease_ttl_ms": 60_000,
            "retry_backoff_base_s": 60.0,
            "retry_backoff_factor": 2.0,
            "retry_backoff_cap_s": 300.0,
        }
        defaults.update(overrides)
        return DispatcherConfig(**defaults)

    def _dispatcher(self, adapter=None, owner_id=None, **overrides) -> Dispatcher:
        adapter = adapter if adapter is not None else StubRuntimeAdapter()
        owner_id = owner_id or f"dispatcher-test-{uuid.uuid4().hex[:6]}"
        return Dispatcher(
            self.conn, adapter=adapter, owner_id=owner_id, config=self._config(**overrides)
        )

    def _new_agent(self, model_id=None):
        return self._insert_agent(
            f"cfap-test-agent-extra-{uuid.uuid4().hex[:8]}",
            model_id if model_id is not None else self.model_id,
            enabled=True,
        )

    def _new_model(self):
        return self._insert_model(f"cfap-test-model-extra-{uuid.uuid4().hex[:8]}", enabled=True)

    def _backdate_execution(self, execution_id, seconds: int = 60):
        past = utcnow() - timedelta(seconds=seconds)
        return executions_repo.update_fields(self.conn, execution_id, {"started_at": past})

    def _expire_all_leases(self):
        future = utcnow() + timedelta(seconds=3600)
        return self.leases.expire_stale(now=future)


class DispatcherClaimTests(DispatcherTestBase):
    def test_claim_queued_task_creates_execution_and_runs(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter()
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-1")

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task.id])
        self.assertEqual(result.started, [task.id])
        updated_task = self.tasks.get_task(task.id)
        self.assertEqual(updated_task.status, "running")
        self.assertIsNotNone(updated_task.started_at)

        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "running")
        self.assertEqual(execution.execution_no, 1)
        self.assertEqual(execution.idempotency_key, f"{task.id}:1")
        self.assertTrue(execution.runtime_execution_id.startswith("stub-"))
        self.assertIsNotNone(execution.started_at)
        self.assertEqual(stub.execution_count, 1)

        lease = self.leases.get_active_lease(task.id)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.owner_id, "dispatcher-1")

        event_types = [e.event_type for e in self.tasks.get_task_events(task.id)]
        self.assertIn("dispatched", event_types)
        self.assertIn("execution_created", event_types)
        self.assertIn("execution_started", event_types)

    def test_priority_order_high_first(self):
        low = self.create_queued_task(priority=1)
        high = self.create_queued_task(priority=10)
        mid = self.create_queued_task(priority=5)
        dispatcher = self._dispatcher(StubRuntimeAdapter())

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [high.id, mid.id, low.id])
        for task in (high, mid, low):
            self.assertEqual(self.tasks.get_task(task.id).status, "running")

    def test_same_priority_created_at_asc(self):
        first = self.create_queued_task(priority=5)
        second = self.create_queued_task(priority=5)
        # 同一外层事务内 tasks.created_at 的 DEFAULT now() 相同，这里显式区分先后
        self.conn.execute(
            "UPDATE tasks SET created_at = %s WHERE id = %s",
            (utcnow() - timedelta(seconds=20), first.id),
        )
        self.conn.execute(
            "UPDATE tasks SET created_at = %s WHERE id = %s",
            (utcnow() - timedelta(seconds=10), second.id),
        )
        dispatcher = self._dispatcher(StubRuntimeAdapter())

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [first.id, second.id])

    def test_global_max_concurrency(self):
        tasks = [self.create_queued_task(priority=10 - i) for i in range(3)]
        stub = StubRuntimeAdapter()
        dispatcher = self._dispatcher(stub, max_concurrency=2)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [tasks[0].id, tasks[1].id])
        self.assertEqual(self.tasks.get_task(tasks[2].id).status, "queued")
        self.assertEqual(len(self.executions.list_executions(tasks[2].id)), 0)

        # 占用已满：再跑一轮不认领第 3 个
        second = dispatcher.dispatch_once()
        self.assertEqual(second.claimed, [])
        self.assertEqual(self.tasks.get_task(tasks[2].id).status, "queued")

        # 完成一个后，同一轮即可认领剩余任务
        runtime_id = self.executions.list_executions(tasks[0].id)[0].runtime_execution_id
        stub.complete_execution(runtime_id, {"ok": True})
        third = dispatcher.dispatch_once()
        self.assertIn(tasks[0].id, third.completed)
        self.assertEqual(third.claimed, [tasks[2].id])
        self.assertEqual(self.tasks.get_task(tasks[2].id).status, "running")

    def test_per_agent_max_concurrency(self):
        other_agent = self._new_agent()
        a_high = self.create_queued_task(priority=9)
        a_low = self.create_queued_task(priority=5)
        b_task = self.create_queued_task(priority=1, agent_id=other_agent)
        dispatcher = self._dispatcher(
            StubRuntimeAdapter(),
            max_concurrency=10,
            max_concurrency_per_agent=1,
            max_concurrency_per_model=10,
        )

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [a_high.id, b_task.id])
        self.assertEqual(self.tasks.get_task(a_high.id).status, "running")
        self.assertEqual(self.tasks.get_task(a_low.id).status, "queued")
        self.assertEqual(self.tasks.get_task(b_task.id).status, "running")

    def test_per_model_max_concurrency(self):
        model_a = self._new_model()
        model_b = self._new_model()
        agent_1 = self._new_agent(model_a)
        agent_2 = self._new_agent(model_a)
        agent_3 = self._new_agent(model_b)
        task_a_high = self.create_queued_task(
            priority=9, agent_id=agent_1, model_id=model_a
        )
        task_a_low = self.create_queued_task(
            priority=5, agent_id=agent_2, model_id=model_a
        )
        task_b = self.create_queued_task(priority=1, agent_id=agent_3, model_id=model_b)
        dispatcher = self._dispatcher(
            StubRuntimeAdapter(),
            max_concurrency=10,
            max_concurrency_per_agent=10,
            max_concurrency_per_model=1,
        )

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task_a_high.id, task_b.id])
        self.assertEqual(self.tasks.get_task(task_a_low.id).status, "queued")

    def test_repeat_dispatch_does_not_create_second_execution(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-idem")

        first = dispatcher.dispatch_once()
        second = dispatcher.dispatch_once()
        third = dispatcher.dispatch_once()

        self.assertEqual(first.claimed, [task.id])
        self.assertEqual(second.claimed, [])
        self.assertEqual(third.claimed, [])
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        lease = self.leases.get_active_lease(task.id)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.owner_id, "dispatcher-idem")

    def test_duplicate_submit_same_idempotency_key_is_noop(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id

        # 重复提交到 runtime（同 idempotency_key）不创建第二个运行时执行
        replay = stub.start_execution(
            {"idempotency_key": execution.idempotency_key, "execution_id": str(execution.id)}
        )
        self.assertEqual(replay["runtime_execution_id"], runtime_id)
        self.assertEqual(stub.execution_count, 1)

        # 重复创建 Execution（同 idempotency_key）返回原记录
        again = self.executions.create_execution(
            task.id, idempotency_key=execution.idempotency_key
        )
        self.assertEqual(again.id, execution.id)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)

    def test_dry_run_claims_without_starting(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter()
        dispatcher = self._dispatcher(stub, dry_run=True)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task.id])
        self.assertEqual(result.started, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        self.assertEqual(self.executions.list_executions(task.id), [])
        self.assertEqual(stub.execution_count, 0)
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_final_acceptance_moves_completed_to_awaiting_approval(self):
        task = self.create_queued_task(
            timeout_seconds=600, approval_policy={"final_acceptance": True}
        )
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        stub.complete_execution(execution.runtime_execution_id, {"ok": True})

        result = dispatcher.dispatch_once()

        self.assertIn(task.id, result.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "awaiting_approval")
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_claim_task_returns_lease_and_rejects_duplicate(self):
        task = self.create_queued_task()
        dispatcher = self._dispatcher(StubRuntimeAdapter(), owner_id="owner-claim")
        lease = dispatcher.claim_task(task.id)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.owner_id, "owner-claim")
        self.assertIsNone(dispatcher.claim_task(task.id))
        released = dispatcher.release_lease(task.id)
        self.assertIsNotNone(released)
        self.assertEqual(released.lease_status, "released")
        again = dispatcher.claim_task(task.id)
        self.assertIsNotNone(again)
        self.assertNotEqual(again.lease_token, lease.lease_token)


    def test_dispatched_event_does_not_persist_lease_token(self):
        # M-14：lease_token 是授权凭证，不得写入 append-only 的 task_events
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-event")

        dispatcher.dispatch_once()

        lease = self.leases.get_active_lease(task.id)
        self.assertIsNotNone(lease)
        token_str = str(lease.lease_token)
        events = self.tasks.get_task_events(task.id)
        for event in events:
            payload = event.event_data or {}
            self.assertNotIn("lease_token", payload)
            self.assertNotIn(token_str, str(payload))
        dispatched = [e for e in events if e.event_type == "dispatched"]
        self.assertEqual(len(dispatched), 1)
        self.assertEqual(dispatched[0].event_data.get("owner_id"), "dispatcher-event")
        self.assertIn("lease_id", dispatched[0].event_data)

    def test_round_memoizes_agent_lookup_across_candidates(self):
        # M-12：同一轮内同一 agent 的默认 model 只查一次（含 manager 各一次解析）
        tasks = [
            self.create_queued_task(model_id=None, timeout_seconds=600)
            for _ in range(3)
        ]
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-memo-agent")

        with mock.patch.object(
            tasks_repo, "get_agent", wraps=tasks_repo.get_agent
        ) as get_agent_mock:
            result = dispatcher.dispatch_once()

        self.assertEqual(len(result.started), len(tasks))
        # 3 次来自 ExecutionManager.create_execution，Dispatcher 侧仅 1 次
        self.assertEqual(get_agent_mock.call_count, len(tasks) + 1)


class DispatcherAgentSessionMappingTests(DispatcherTestBase):
    def test_db_failure_in_agent_session_mapping_does_not_abort_round(self):
        """H-6：映射 INSERT 的 DB 层错误只回滚 savepoint，不影响整轮调度。"""
        task = self.create_queued_task(timeout_seconds=600)
        dispatcher = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-mapping-db")

        def _broken_insert(conn, **kwargs):
            # 模拟 DB 层语句错误（例如 VARCHAR 超长 / FK 违反），会让当前事务 aborted
            conn.execute("SELECT 1 / 0")
            return None

        with (
            mock.patch.object(
                agent_sessions_repo, "insert_agent_session", side_effect=_broken_insert
            ),
            self.assertLogs("cfap.dispatcher", level="WARNING") as logs,
        ):
            result = dispatcher.dispatch_once()

        self.assertEqual(result.started, [task.id])
        updated_task = self.tasks.get_task(task.id)
        self.assertEqual(updated_task.status, "running")
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "running")
        self.assertIsNotNone(execution.runtime_execution_id)
        # 映射没写入，但 submitted -> running 的落盘没有被回滚
        self.assertIsNone(
            agent_sessions_repo.get_agent_session_by_execution(self.conn, execution.id)
        )
        self.assertTrue(any("agent_sessions" in line for line in logs.output))

    def test_validation_failure_in_agent_session_mapping_is_logged(self):
        task = self.create_queued_task(timeout_seconds=600)
        dispatcher = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-mapping-val")

        with (
            mock.patch.object(
                agent_sessions_repo,
                "insert_agent_session",
                side_effect=ValidationError("session_type too long"),
            ),
            self.assertLogs("cfap.dispatcher", level="WARNING") as logs,
        ):
            result = dispatcher.dispatch_once()

        self.assertEqual(result.started, [task.id])
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertTrue(any("session_type too long" in line for line in logs.output))


class DispatcherLeaseTests(DispatcherTestBase):
    def test_released_lease_token_rejected_by_later_operations(self):
        task = self.create_queued_task()
        dispatcher = self._dispatcher(StubRuntimeAdapter())
        lease = dispatcher.claim_task(task.id)
        dispatcher.release_lease(task.id)

        with self.assertRaises(LeaseLost):
            self.tasks.transition_task(
                task.id, "dispatching", lease_token=lease.lease_token, require_lease=True
            )
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, task_id=task.id)
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")

    def test_expired_lease_can_be_reclaimed(self):
        task = self.create_queued_task()
        old = self.leases.acquire(task.id, "dispatcher-old", ttl_ms=60_000)
        self._expire_all_leases()

        dispatcher = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-new")
        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task.id])
        new_lease = self.leases.get_active_lease(task.id)
        self.assertIsNotNone(new_lease)
        self.assertEqual(new_lease.owner_id, "dispatcher-new")
        self.assertNotEqual(new_lease.lease_token, old.lease_token)
        with self.assertRaises(LeaseLost):
            self.leases.verify(old.lease_token)

    def test_lease_renew_extends_expiry_and_owner_only(self):
        task = self.create_queued_task()
        owner_a = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-A")
        owner_b = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-B")
        lease = owner_a.claim_task(task.id)
        self.assertIsNone(owner_b.renew_lease(task.id))
        self.assertIsNone(owner_b.release_lease(task.id))
        renewed = owner_a.renew_lease(task.id)
        self.assertIsNotNone(renewed)
        self.assertGreaterEqual(renewed.expires_at, lease.expires_at)
        self.assertEqual(renewed.lease_token, lease.lease_token)
        self.assertIsNotNone(self.leases.get_active_lease(task.id))

    def test_active_lease_of_other_dispatcher_not_stolen(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        owner_a = self._dispatcher(stub, owner_id="dispatcher-A")
        owner_a.dispatch_once()
        owner_b = self._dispatcher(stub, owner_id="dispatcher-B")

        result = owner_b.dispatch_once()

        self.assertEqual(result.claimed, [])
        self.assertEqual(result.reconciled, [])
        lease = self.leases.get_active_lease(task.id)
        self.assertEqual(lease.owner_id, "dispatcher-A")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)


class DispatcherTimeoutTests(DispatcherTestBase):
    def test_timeout_with_retries_remaining_goes_retry_waiting(self):
        task = self.create_queued_task(timeout_seconds=1, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-timeout")
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        self._backdate_execution(execution.id, seconds=10)

        result = dispatcher.dispatch_once()

        self.assertIn(execution.id, result.timed_out)
        self.assertIn(task.id, result.failed)
        failed_execution = self.executions.get_execution(execution.id)
        self.assertEqual(failed_execution.status, "failed")
        self.assertEqual(failed_execution.error_code, "TIMEOUT")
        self.assertIn("timeout", failed_execution.error_message)
        self.assertIsNotNone(failed_execution.finished_at)
        updated_task = self.tasks.get_task(task.id)
        self.assertEqual(updated_task.status, "retry_waiting")
        self.assertEqual(updated_task.retry_count, 0)
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_timeout_without_retries_goes_failed(self):
        task = self.create_queued_task(timeout_seconds=1, max_retries=0)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        self._backdate_execution(execution.id, seconds=10)

        result = dispatcher.dispatch_once()

        self.assertIn(execution.id, result.timed_out)
        self.assertEqual(self.executions.get_execution(execution.id).status, "failed")
        self.assertEqual(self.tasks.get_task(task.id).status, "failed")
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_timeout_falls_back_to_executor_timeout(self):
        executor_id = self.conn.execute(
            "INSERT INTO executors (name, executor_type, runtime_type, enabled, timeout_seconds) "
            "VALUES (%s, 'openma_agent', 'openma', TRUE, 1) RETURNING id",
            (f"cfap-test-exec-timeout-{self.run_tag}",),
        ).fetchone()["id"]
        task = self.create_queued_task(
            executor_id=executor_id, timeout_seconds=None, max_retries=2
        )
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        self._backdate_execution(execution.id, seconds=10)

        result = dispatcher.dispatch_once()

        self.assertIn(execution.id, result.timed_out)
        self.assertEqual(self.executions.get_execution(execution.id).status, "failed")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

    def test_no_timeout_when_no_config_anywhere(self):
        task = self.create_queued_task(timeout_seconds=None)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        self._backdate_execution(execution.id, seconds=3600)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.timed_out, [])
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

    def test_handle_timeout_direct_call(self):
        task = self.create_queued_task(timeout_seconds=1, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        self._backdate_execution(execution.id, seconds=10)

        failed = dispatcher.handle_timeout(execution.id)

        self.assertEqual(failed.status, "failed")
        self.assertEqual(failed.error_code, "TIMEOUT")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertIsNone(self.leases.get_active_lease(task.id))
        # 幂等：再次调用不再改变终态
        again = dispatcher.handle_timeout(execution.id)
        self.assertEqual(again.status, "failed")

    def test_timeout_retry_waits_backoff_then_creates_new_execution(self):
        task = self.create_queued_task(timeout_seconds=1, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, retry_backoff_base_s=60.0)
        dispatcher.dispatch_once()
        first = self.executions.list_executions(task.id)[0]
        self._backdate_execution(first.id, seconds=10)
        dispatcher.dispatch_once()
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

        # 退避未到期：不被认领
        blocked = dispatcher.dispatch_once()
        self.assertEqual(blocked.claimed, [])
        self.assertEqual(blocked.started, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)

        # 退避到期（base=0）：推进 queued -> 重新认领 -> 新建 retry Execution
        fast = self._dispatcher(stub, retry_backoff_base_s=0.0)
        result = fast.dispatch_once()

        self.assertEqual(result.claimed, [task.id])
        self.assertEqual(result.started, [task.id])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 2)
        second = executions[1]
        self.assertEqual(second.execution_no, 2)
        self.assertEqual(second.retry_of, first.id)
        self.assertEqual(second.status, "running")
        updated_task = self.tasks.get_task(task.id)
        self.assertEqual(updated_task.status, "running")
        self.assertEqual(updated_task.retry_count, 1)
        self.assertEqual(stub.execution_count, 2)


    def test_timeout_candidate_query_filters_non_due_and_unstarted(self):
        # M-15：超时候选过滤推给 SQL，只返回已到期且 started_at 非空的行
        def _running_execution(task, *, backdate_s: int | None = None):
            execution = self.executions.create_execution(task.id)
            self.executions.update_execution_status(execution.id, "submitted")
            execution = self.executions.update_execution_status(execution.id, "running")
            if backdate_s is not None:
                self._backdate_execution(execution.id, seconds=backdate_s)
            return self.executions.get_execution(execution.id)

        due_task = self.create_task(timeout_seconds=1)
        due = _running_execution(due_task, backdate_s=10)

        future_task = self.create_task(timeout_seconds=600)
        _running_execution(future_task)

        unstarted_task = self.create_task(timeout_seconds=1)
        self.executions.create_execution(unstarted_task.id)

        no_timeout_task = self.create_task(timeout_seconds=None)
        _running_execution(no_timeout_task, backdate_s=3600)

        candidates = executions_repo.list_timeout_candidates(
            self.conn, NON_TERMINAL_EXECUTION_STATUSES, now=utcnow()
        )

        self.assertEqual([c.id for c in candidates], [due.id])

    def test_round_memoizes_executor_lookup_for_timeout_scan(self):
        # M-12：同一轮内同一 executor 的超时配置只查一次
        executor_id = self.conn.execute(
            "INSERT INTO executors (name, executor_type, runtime_type, enabled, timeout_seconds) "
            "VALUES (%s, 'openma_agent', 'openma', TRUE, 1) RETURNING id",
            (f"cfap-test-exec-timeout-memo-{self.run_tag}",),
        ).fetchone()["id"]
        tasks = [
            self.create_queued_task(executor_id=executor_id, timeout_seconds=None)
            for _ in range(2)
        ]
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-memo-executor")
        dispatcher.dispatch_once()
        for task in tasks:
            execution = self.executions.list_executions(task.id)[0]
            self._backdate_execution(execution.id, seconds=10)

        with mock.patch.object(
            tasks_repo, "get_executor", wraps=tasks_repo.get_executor
        ) as get_executor_mock:
            result = dispatcher.dispatch_once()

        self.assertEqual(len(result.timed_out), 2)
        self.assertEqual(get_executor_mock.call_count, 1)


class DispatcherFailureRetryTests(DispatcherTestBase):
    def test_start_exception_marks_failed_and_task_retry_waiting(self):
        task = self.create_queued_task(max_retries=3)
        stub = StubRuntimeAdapter(raise_on_start=True, failure_message="submit boom")
        dispatcher = self._dispatcher(stub)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task.id])
        self.assertEqual(result.started, [])
        self.assertEqual(result.failed, [task.id])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "failed")
        self.assertEqual(execution.error_code, "START_FAILED")
        self.assertIn("submit boom", execution.error_message)
        updated_task = self.tasks.get_task(task.id)
        self.assertEqual(updated_task.status, "retry_waiting")
        self.assertEqual(updated_task.retry_count, 0)
        self.assertIsNone(self.leases.get_active_lease(task.id))
        self.assertEqual(self.executions.get_execution_events(execution.id)[-1].event_type, "error_recorded")

    def test_retry_waiting_not_claimed_before_backoff(self):
        task = self.create_queued_task(max_retries=3)
        stub = StubRuntimeAdapter(raise_on_start=True)
        dispatcher = self._dispatcher(stub, retry_backoff_base_s=60.0)
        dispatcher.dispatch_once()
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [])
        self.assertEqual(result.started, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)

    def test_runtime_failure_then_retry_succeeds(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(fail_next=1, failure_message="runtime blew up")
        dispatcher = self._dispatcher(stub, retry_backoff_base_s=60.0)

        first = dispatcher.dispatch_once()
        self.assertEqual(first.started, [task.id])
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        first_execution = self.executions.list_executions(task.id)[0]

        second = dispatcher.dispatch_once()
        self.assertIn(task.id, second.failed)
        self.assertEqual(self.executions.get_execution(first_execution.id).status, "failed")
        self.assertEqual(self.executions.get_execution(first_execution.id).error_code, "STUB_FAILED")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertIsNone(self.leases.get_active_lease(task.id))

        blocked = dispatcher.dispatch_once()
        self.assertEqual(blocked.claimed, [])

        fast = self._dispatcher(stub, retry_backoff_base_s=0.0)
        retried = fast.dispatch_once()
        self.assertEqual(retried.claimed, [task.id])
        self.assertEqual(retried.started, [task.id])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 2)
        second_execution = executions[1]
        self.assertEqual(second_execution.retry_of, first_execution.id)
        self.assertEqual(second_execution.status, "running")
        self.assertEqual(self.tasks.get_task(task.id).retry_count, 1)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(stub.execution_count, 2)

    def test_failure_exhausts_max_retries(self):
        task = self.create_queued_task(max_retries=1)
        stub = StubRuntimeAdapter(raise_on_start=True)
        dispatcher = self._dispatcher(stub, retry_backoff_base_s=0.0)

        first = dispatcher.dispatch_once()
        self.assertEqual(first.failed, [task.id])
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)

        second = dispatcher.dispatch_once()
        self.assertEqual(second.claimed, [task.id])
        self.assertEqual(second.failed, [task.id])
        self.assertEqual(second.started, [])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 2)
        self.assertEqual(executions[1].retry_of, executions[0].id)
        updated_task = self.tasks.get_task(task.id)
        self.assertEqual(updated_task.status, "failed")
        self.assertEqual(updated_task.retry_count, 1)

        third = dispatcher.dispatch_once()
        self.assertEqual(third.claimed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "failed")

    def test_runtime_failure_without_retries_goes_failed(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=0)
        stub = StubRuntimeAdapter(fail_next=1)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        dispatcher.dispatch_once()
        self.assertEqual(self.tasks.get_task(task.id).status, "failed")
        self.assertEqual(self.executions.list_executions(task.id)[0].status, "failed")


    def test_lease_lost_on_second_transition_does_not_raise_or_resubmit(self):
        # H-17：LeaseLost 发生在 submitted -> running 时，回退分支必须状态感知，
        # 不能重复请求 created -> submitted（InvalidTransition），也不能重复 start
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-A")
        original = dispatcher.executions.update_execution_status
        lost_once = {"done": False}

        def update_with_lease_lost(execution_id, status, **kwargs):
            if (
                status == "running"
                and kwargs.get("lease_token") is not None
                and not lost_once["done"]
            ):
                lost_once["done"] = True
                raise LeaseLost("lease lost between submitted and running")
            return original(execution_id, status, **kwargs)

        with mock.patch.object(
            dispatcher.executions,
            "update_execution_status",
            side_effect=update_with_lease_lost,
        ):
            result = dispatcher.dispatch_once()

        self.assertTrue(lost_once["done"])
        self.assertEqual(result.started, [task.id])
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].status, "running")
        self.assertTrue(executions[0].runtime_execution_id.startswith("stub-"))
        self.assertEqual(self.tasks.get_task(task.id).status, "running")


class DispatcherRecoveryTests(DispatcherTestBase):
    def test_restart_new_owner_adopts_running_task_without_new_execution(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        first_owner = self._dispatcher(stub, owner_id="dispatcher-A")
        first_owner.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self._expire_all_leases()

        second_owner = self._dispatcher(stub, owner_id="dispatcher-B")
        result = second_owner.dispatch_once()

        self.assertIn(task.id, result.reconciled)
        self.assertEqual(result.claimed, [])
        self.assertEqual(result.started, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].id, execution.id)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(stub.start_calls, 1)
        lease = self.leases.get_active_lease(task.id)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.owner_id, "dispatcher-B")

        # 接管后继续跟踪到完成
        stub.complete_execution(runtime_id, {"answer": 42})
        final_result = second_owner.dispatch_once()
        self.assertIn(task.id, final_result.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output, {"answer": 42})
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_expired_lease_but_runtime_completed_reconciles_completed(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        first_owner = self._dispatcher(stub, owner_id="dispatcher-A")
        first_owner.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        stub.complete_execution(execution.runtime_execution_id, {"done": True})
        self._expire_all_leases()

        second_owner = self._dispatcher(stub, owner_id="dispatcher-B")
        result = second_owner.dispatch_once()

        self.assertIn(task.id, result.reconciled)
        self.assertIn(task.id, result.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output, {"done": True})
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_stale_lease_without_execution_is_requeued_and_reclaimed(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        old_lease = self.leases.acquire(task.id, "dispatcher-A")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=old_lease.lease_token, require_lease=True
        )
        self.assertEqual(self.executions.list_executions(task.id), [])
        self._expire_all_leases()

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-B", retry_backoff_base_s=60.0)
        result = dispatcher.dispatch_once()

        self.assertIn(task.id, result.reconciled)
        self.assertIn(task.id, result.claimed)
        self.assertIn(task.id, result.started)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].execution_no, 1)
        self.assertEqual(stub.execution_count, 1)
        lease = self.leases.get_active_lease(task.id)
        self.assertEqual(lease.owner_id, "dispatcher-B")

    def test_stale_lease_without_execution_and_no_retries_fails(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=0)
        old_lease = self.leases.acquire(task.id, "dispatcher-A")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=old_lease.lease_token, require_lease=True
        )
        self._expire_all_leases()

        dispatcher = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-B")
        result = dispatcher.dispatch_once()

        self.assertIn(task.id, result.reconciled)
        self.assertIn(task.id, result.failed)
        self.assertEqual(result.claimed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "failed")
        self.assertEqual(self.executions.list_executions(task.id), [])
        self.assertIsNone(self.leases.get_active_lease(task.id))

    def test_restart_adopts_unsubmitted_execution_without_creating_new(self):
        task = self.create_queued_task(timeout_seconds=600)
        old_lease = self.leases.acquire(task.id, "dispatcher-A")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=old_lease.lease_token, require_lease=True
        )
        original_execution = self.executions.create_execution(task.id, actor="dispatcher-A")
        self.assertEqual(original_execution.status, "created")
        self.assertIsNone(original_execution.runtime_execution_id)
        self._expire_all_leases()

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-B")
        result = dispatcher.dispatch_once()

        self.assertIn(task.id, result.started)
        self.assertIn(task.id, result.reconciled)
        self.assertEqual(result.claimed, [])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.id, original_execution.id)
        self.assertEqual(execution.status, "running")
        self.assertTrue(execution.runtime_execution_id.startswith("stub-"))
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

    def test_empty_runtime_id_on_submitted_execution_fails_without_crashing(self):
        # H-16：runtime_execution_id 为空字符串时应走「未提交/缺 runtime id」路径
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        lease = self.leases.acquire(task.id, "dispatcher-A")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=lease.lease_token, require_lease=True
        )
        execution = self.executions.create_execution(task.id, actor="dispatcher-A")
        self.executions.update_execution_status(
            execution.id,
            "submitted",
            runtime_execution_id="",
            lease_token=lease.lease_token,
            actor="dispatcher-A",
        )
        self._expire_all_leases()

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-B")
        result = dispatcher.dispatch_once()

        self.assertEqual(stub.start_calls, 0)
        failed = self.executions.get_execution(execution.id)
        self.assertEqual(failed.status, "failed")
        self.assertEqual(failed.error_code, "RUNTIME_ID_MISSING")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertIn(task.id, result.reconciled)

    def test_empty_runtime_id_on_created_execution_restarts_once(self):
        # H-16：created + 空字符串 runtime id 视为未提交，复用原 Execution 重新发起
        task = self.create_queued_task(timeout_seconds=600)
        lease = self.leases.acquire(task.id, "dispatcher-A")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=lease.lease_token, require_lease=True
        )
        execution = self.executions.create_execution(task.id, actor="dispatcher-A")
        executions_repo.update_fields(self.conn, execution.id, {"runtime_execution_id": ""})
        self._expire_all_leases()

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="dispatcher-B")
        result = dispatcher.dispatch_once()

        self.assertIn(task.id, result.started)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].id, execution.id)
        self.assertEqual(executions[0].status, "running")
        self.assertTrue(executions[0].runtime_execution_id.startswith("stub-"))

    def test_reconcile_execution_public_method_completes_task(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        stub.complete_execution(execution.runtime_execution_id, {"v": 1})

        updated = dispatcher.reconcile_execution(execution.id)

        self.assertEqual(updated.status, "completed")
        self.assertEqual(updated.output, {"v": 1})
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")

    def test_reconcile_execution_public_method_handles_failure(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, retry_backoff_base_s=60.0)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        stub.fail_execution(execution.runtime_execution_id, "oops", error_code="E_OOPS")

        updated = dispatcher.reconcile_execution(execution.id)

        self.assertEqual(updated.status, "failed")
        self.assertEqual(updated.error_code, "E_OOPS")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

    def test_reconcile_stale_lease_with_terminal_completed_execution(self):
        # 任务停在 running，但 Execution 已 completed（崩溃于任务状态落盘前）
        task = self.create_queued_task(timeout_seconds=600)
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        self.executions.record_execution_result(
            execution.id, {"already": "done"}, status="completed"
        )
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")

        dispatcher = self._dispatcher(StubRuntimeAdapter(), owner_id="dispatcher-B")
        result = dispatcher.dispatch_once()

        self.assertIn(task.id, result.completed)
        self.assertIn(task.id, result.reconciled)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")


class DispatcherLoopAndCLITests(DispatcherTestBase):
    def test_start_runs_loop_until_stop(self):
        task = self.create_queued_task(timeout_seconds=600)

        class CountingDispatcher(Dispatcher):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.rounds = 0

            def dispatch_once(self):
                self.rounds += 1
                result = super().dispatch_once()
                if self.rounds >= 2:
                    self.stop()
                return result

        dispatcher = CountingDispatcher(
            self.conn,
            adapter=StubRuntimeAdapter(pending_forever=True),
            owner_id="dispatcher-loop",
            config=self._config(poll_interval_s=0.0),
        )
        dispatcher.start()

        self.assertEqual(dispatcher.rounds, 2)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

    def test_stop_interrupts_poll_wait(self):
        dispatcher = self._dispatcher(StubRuntimeAdapter(), poll_interval_s=5.0)
        timer = threading.Timer(0.05, dispatcher.stop)
        timer.start()
        started = time.monotonic()
        try:
            dispatcher.start()
        finally:
            timer.cancel()
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 2.0)

    def test_cli_health_check(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            rc = main(["--health-check"])
        self.assertEqual(rc, 0)
        output = buffer.getvalue()
        self.assertIn("health_check", output)
        self.assertIn("OK", output)

    def test_cli_once_with_no_tasks_reports_zero_claimed(self):
        buffer = io.StringIO()
        wrapper = _NonClosingConn(self.conn)
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            db_module, "connect", return_value=wrapper
        ), contextlib.redirect_stdout(buffer):
            rc = main(["--once", "--owner-id", "cli-test"])
        self.assertEqual(rc, 0)
        output = buffer.getvalue()
        self.assertIn("claimed=0", output)
        self.assertIn("started=0", output)
        self.assertIn("owner_id=cli-test", output)

    def test_cli_once_dispatches_queued_task(self):
        task = self.create_queued_task(timeout_seconds=600)
        buffer = io.StringIO()
        wrapper = _NonClosingConn(self.conn)
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            db_module, "connect", return_value=wrapper
        ), contextlib.redirect_stdout(buffer):
            rc = main(
                [
                    "--once",
                    "--owner-id",
                    "cli-test",
                    "--max-concurrency",
                    "5",
                    "--max-concurrency-per-agent",
                    "5",
                    "--max-concurrency-per-model",
                    "5",
                ]
            )
        self.assertEqual(rc, 0)
        output = buffer.getvalue()
        self.assertIn("claimed=1", output)
        self.assertIn("started=1", output)
        self.assertIn(str(task.id), output)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)

    def test_cli_once_dry_run_does_not_start(self):
        task = self.create_queued_task(timeout_seconds=600)
        buffer = io.StringIO()
        wrapper = _NonClosingConn(self.conn)
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            db_module, "connect", return_value=wrapper
        ), contextlib.redirect_stdout(buffer):
            rc = main(
                [
                    "--once",
                    "--dry-run",
                    "--owner-id",
                    "cli-dry",
                    "--max-concurrency",
                    "5",
                    "--max-concurrency-per-agent",
                    "5",
                    "--max-concurrency-per-model",
                    "5",
                ]
            )
        self.assertEqual(rc, 0)
        output = buffer.getvalue()
        self.assertIn("claimed=1", output)
        self.assertIn("started=0", output)
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        self.assertEqual(self.executions.list_executions(task.id), [])

    def test_cli_invalid_config_returns_2(self):
        buffer = io.StringIO()
        with contextlib.redirect_stderr(buffer):
            rc = main(["--once", "--max-concurrency", "0"])
        self.assertEqual(rc, 2)
        self.assertIn("配置无效", buffer.getvalue())

    def test_cli_invalid_env_config_returns_2(self):
        buffer = io.StringIO()
        with mock.patch.dict(
            os.environ, {"CFAP_DISPATCHER_POLL_INTERVAL_S": "abc"}, clear=False
        ), contextlib.redirect_stderr(buffer):
            rc = main(["--once"])
        self.assertEqual(rc, 2)
        self.assertIn("配置无效", buffer.getvalue())


class DispatcherOpenMAAdapterCLITests(unittest.TestCase):
    """P2：`--adapter openma` 的 CLI 选项与 adapter 构造（不联网、不启动 HTTP）。"""

    def test_parser_defaults_to_stub_adapter(self):
        args = _build_parser().parse_args([])
        self.assertEqual(args.adapter, "stub")
        self.assertIsNone(args.openma_url)
        self.assertIsNone(args.openma_agent)
        self.assertIsNone(args.openma_env)

    def test_parser_accepts_openma_options(self):
        args = _build_parser().parse_args(
            [
                "--adapter",
                "openma",
                "--openma-url",
                "http://127.0.0.1:9999",
                "--openma-agent",
                "agent_cfg",
                "--openma-env",
                "env_cfg",
            ]
        )
        self.assertEqual(args.adapter, "openma")
        self.assertEqual(args.openma_url, "http://127.0.0.1:9999")
        self.assertEqual(args.openma_agent, "agent_cfg")
        self.assertEqual(args.openma_env, "env_cfg")

    def test_parser_rejects_unknown_adapter(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            _build_parser().parse_args(["--adapter", "unknown"])

    def test_build_adapter_openma_uses_cli_values(self):
        args = _build_parser().parse_args(
            [
                "--adapter",
                "openma",
                "--openma-url",
                "http://127.0.0.1:9999",
                "--openma-agent",
                "agent_cfg",
                "--openma-env",
                "env_cfg",
            ]
        )
        adapter = _build_adapter(args)
        self.assertIsInstance(adapter, OpenMAAdapter)
        self.assertEqual(adapter.base_url, "http://127.0.0.1:9999")
        self.assertEqual(adapter.default_agent_id, "agent_cfg")
        self.assertEqual(adapter.default_environment_id, "env_cfg")

    def test_build_adapter_openma_url_from_env(self):
        args = _build_parser().parse_args(["--adapter", "openma"])
        with mock.patch.dict(
            os.environ, {"CFAP_OPENMA_URL": "http://127.0.0.1:8888"}, clear=False
        ):
            adapter = _build_adapter(args)
        self.assertEqual(adapter.base_url, "http://127.0.0.1:8888")
        self.assertIsNone(adapter.default_agent_id)
        self.assertIsNone(adapter.default_environment_id)

    def test_build_adapter_openma_default_url(self):
        args = _build_parser().parse_args(["--adapter", "openma"])
        with mock.patch.dict(os.environ, {}, clear=True):
            adapter = _build_adapter(args)
        self.assertEqual(adapter.base_url, "http://localhost:8787")

    def test_build_adapter_stub_keeps_p1_behaviour(self):
        args = _build_parser().parse_args(
            ["--stub-auto-complete-after", "1.5", "--stub-fail-next", "2"]
        )
        adapter = _build_adapter(args)
        self.assertIsInstance(adapter, StubRuntimeAdapter)
        self.assertEqual(adapter.auto_complete_after_s, 1.5)


if __name__ == "__main__":
    unittest.main()
