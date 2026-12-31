"""P4 可靠性测试（CFAP-05 §7.5 十一项）。

全部使用内存 fake adapter / 本地 PostgreSQL 测试事务，不联网、不真重启服务：

1. Dispatcher 崩溃恢复
2. Event Worker 崩溃恢复
3. PostgreSQL 重启恢复（模拟连接断开 + 新连接 + 既有状态）
4. OpenMA 重启恢复（fake adapter 报错 -> 恢复）
5. Ollama 重启恢复（模型健康检查失败 -> 降级/恢复）
6. 主机重启恢复（进程重启 + DB 状态在）
7. 任务状态对账
8. Session 状态对账
9. 成本数据对账
10. 事件重复消费
11. 事件丢失补偿（reconcile_events）
"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import psycopg
from cfap_test_helpers import CfapDBTestCase, test_dsn

from cfap import db as db_module
from cfap.approval_manager import ApprovalManager
from cfap.budget_guard import BudgetGuard
from cfap.cost_manager import CostManager
from cfap.db import utcnow
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.errors import RuntimeUnavailable
from cfap.event_worker import EventWorker
from cfap.execution_manager import ExecutionManager
from cfap.lease_manager import LeaseManager
from cfap.model_router import ModelRouter
from cfap.repo import agent_sessions as agent_sessions_repo
from cfap.repo import cost as cost_repo
from cfap.repo import events as events_repo
from cfap.repo import executions as executions_repo
from cfap.repo import models as models_repo
from cfap.repo import tasks as tasks_repo
from cfap.runtime_adapter import StubRuntimeAdapter
from cfap.task_manager import TaskManager


class _FlakyGetAdapter(StubRuntimeAdapter):
    """模拟 OpenMA 重启：get_execution 在故障窗口内抛 RuntimeUnavailable。"""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.raise_get = False

    def get_execution(self, runtime_execution_id):
        if self.raise_get:
            raise RuntimeUnavailable("connection refused (openma restarting)")
        return super().get_execution(runtime_execution_id)


class _ListEventsAdapter:
    """只实现 reconcile_events 所需 list_events 的内存 fake。"""

    def __init__(self, events=None, *, error=None):
        self.events = list(events or [])
        self.error = error
        self.calls = []

    def list_events(self, runtime_execution_id, cursor=None):
        self.calls.append((runtime_execution_id, cursor))
        if self.error is not None:
            raise self.error
        return list(self.events)


class _OutageConn:
    """模拟 PostgreSQL 连接中断：down=True 时所有 execute 抛 OperationalError。"""

    def __init__(self, conn, *, down: bool = False):
        self._conn = conn
        self.down = down

    def execute(self, *args, **kwargs):
        if self.down:
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        return self._conn.execute(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._conn, name)


class ReliabilityTestBase(CfapDBTestCase):
    def setUp(self):
        super().setUp()
        self._saved_env = {}
        for key in list(os.environ):
            if key.startswith(
                ("CFAP_GLOBAL_BUDGET", "CFAP_COST_ALERT", "CFAP_APPROVAL_TIMEOUT")
            ):
                self._saved_env[key] = os.environ.pop(key)
        self.addCleanup(lambda: os.environ.update(self._saved_env))

    def _config(self, **overrides):
        defaults = {
            "poll_interval_s": 0.0,
            "max_concurrency": 10,
            "max_concurrency_per_agent": 10,
            "max_concurrency_per_model": 10,
            "retry_backoff_base_s": 0.0,
            "retry_backoff_factor": 2.0,
            "retry_backoff_cap_s": 0.0,
        }
        defaults.update(overrides)
        return DispatcherConfig(**defaults)

    def _dispatcher(self, adapter=None, owner_id=None, conn=None, **config):
        adapter = adapter if adapter is not None else StubRuntimeAdapter(
            pending_forever=True
        )
        owner_id = owner_id or f"reliability-{uuid.uuid4().hex[:6]}"
        return Dispatcher(
            conn if conn is not None else self.conn,
            adapter=adapter,
            owner_id=owner_id,
            config=self._config(**config),
        )

    def _expire_all_leases(self):
        future = utcnow().replace(year=utcnow().year + 1)
        return self.leases.expire_stale(now=future)

    def _running_execution(self, *, task_overrides=None):
        task = self.create_queued_task(**(task_overrides or {"timeout_seconds": 600}))
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        execution = self.executions.update_execution_status(execution.id, "running")
        return task, execution

    def _event(self, event_type, event_id, **fields):
        event = {"type": event_type, "id": event_id}
        event.update(fields)
        return event


# 1 -------------------------------------------------------------------------
class DispatcherCrashRecoveryTests(ReliabilityTestBase):
    def test_dispatcher_crash_after_submit_recovers_without_duplicate(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        first = self._dispatcher(stub, owner_id="crashed-dispatcher")
        first.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        # 模拟进程崩溃：旧租约过期，新 Dispatcher 实例接管
        self._expire_all_leases()

        second = self._dispatcher(stub, owner_id="recovered-dispatcher")
        result = second.dispatch_once()
        self.assertIn(task.id, result.reconciled)
        self.assertEqual(result.claimed, [])
        self.assertEqual(result.started, [])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].id, execution.id)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(self.leases.get_active_lease(task.id).owner_id, "recovered-dispatcher")

        stub.complete_execution(runtime_id, {"recovered": True})
        final = second.dispatch_once()
        self.assertIn(task.id, final.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(self.executions.get_execution(execution.id).output, {"recovered": True})

    def test_dispatcher_crash_before_submit_reuses_execution(self):
        task = self.create_queued_task(timeout_seconds=600)
        old_lease = self.leases.acquire(task.id, "crashed-dispatcher")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=old_lease.lease_token, require_lease=True
        )
        original = self.executions.create_execution(task.id, actor="crashed-dispatcher")
        self._expire_all_leases()

        stub = StubRuntimeAdapter(pending_forever=True)
        recovered = self._dispatcher(stub, owner_id="recovered-dispatcher")
        result = recovered.dispatch_once()
        self.assertIn(task.id, result.started)
        self.assertEqual(result.claimed, [])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].id, original.id)
        self.assertEqual(executions[0].status, "running")
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")


# 2 -------------------------------------------------------------------------
class EventWorkerCrashRecoveryTests(ReliabilityTestBase):
    def test_unprocessed_event_survives_worker_crash(self):
        _task, execution = self._running_execution()
        crashed_worker = EventWorker(self.conn)
        stored = crashed_worker.receive_event(
            execution.id,
            self._event(
                "span.model_request_end",
                "evt-crash-1",
                processed_at="2026-12-30T00:00:01Z",
                model_usage={"input_tokens": 1_000_000, "output_tokens": 0},
            ),
        )
        self.assertFalse(stored.processed)
        # 模拟 Worker 崩溃：丢弃实例，只用持久化状态 + 新 Worker 继续
        recovered_worker = EventWorker(self.conn)
        summary = recovered_worker.process_pending()
        self.assertEqual(summary["processed"], 1)
        event = events_repo.get_execution_event(self.conn, stored.id)
        self.assertTrue(event.processed)
        usages = cost_repo.list_model_usages(self.conn, execution_id=execution.id)
        self.assertEqual(len(usages), 1)
        self.assertEqual(
            len(cost_repo.list_cost_entries(self.conn, execution_id=execution.id)), 1
        )

    def test_worker_crash_mid_process_rolls_back_then_retries(self):
        _task, execution = self._running_execution()
        worker = EventWorker(self.conn)
        stored = worker.receive_event(
            execution.id,
            self._event(
                "span.model_request_end",
                "evt-crash-2",
                processed_at="2026-12-30T00:00:01Z",
                model_usage={"input_tokens": 10, "output_tokens": 5},
            ),
        )
        original_mark = events_repo.mark_execution_event_processed
        calls = {"n": 0}

        def flaky_mark(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("worker crashed before marking processed")
            return original_mark(*args, **kwargs)

        import cfap.event_worker as event_worker_module

        with mock.patch.object(
            event_worker_module.events_repo,
            "mark_execution_event_processed",
            side_effect=flaky_mark,
        ):
            failed = worker.process_event(stored.id)
        self.assertEqual(failed["status"], "failed")
        self.assertFalse(events_repo.get_execution_event(self.conn, stored.id).processed)
        # 事务回滚：用量与账本均未残留
        self.assertEqual(
            cost_repo.list_model_usages(self.conn, execution_id=execution.id), []
        )
        self.assertEqual(
            cost_repo.list_cost_entries(self.conn, execution_id=execution.id), []
        )
        # 新 Worker 重试同一条事件成功
        retried = EventWorker(self.conn).retry_failed_event(stored.id)
        self.assertEqual(retried["status"], "processed")
        self.assertEqual(
            len(cost_repo.list_model_usages(self.conn, execution_id=execution.id)), 1
        )


# 3 -------------------------------------------------------------------------
class PostgreSQLRestartRecoveryTests(ReliabilityTestBase):
    def test_connection_outage_then_new_connection_recovers_state(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        first = self._dispatcher(stub, owner_id="before-pg-restart")
        first.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

        # 模拟 PostgreSQL 重启：连接不可用，当前调度轮直接失败
        outage = _OutageConn(self.conn, down=True)
        broken = self._dispatcher(stub, owner_id="during-outage", conn=outage)
        with self.assertRaises(psycopg.OperationalError):
            broken.dispatch_once()

        # 故障期间 DB 状态未被破坏
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(
            executions_repo.get(self.conn, execution.id).runtime_execution_id, runtime_id
        )
        self.assertEqual(stub.execution_count, 1)

        # 新连接（模拟重启后重新建立连接）可以访问数据库与核心表
        new_conn = db_module.connect(test_dsn())
        try:
            self.assertEqual(new_conn.execute("SELECT 1 AS ok").fetchone()["ok"], 1)
            tables = {
                row["table_name"]
                for row in new_conn.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'public'"
                ).fetchall()
            }
            for name in ("tasks", "executions", "execution_events", "cost_ledger", "approvals"):
                self.assertIn(name, tables)
        finally:
            new_conn.close()

        # 重连后的新 Dispatcher 用既有状态继续对账并收尾（不重复提交）
        self._expire_all_leases()
        after = self._dispatcher(stub, owner_id="after-pg-restart")
        after.dispatch_once()
        stub.complete_execution(runtime_id, {"pg": "recovered"})
        result = after.dispatch_once()
        self.assertIn(task.id, result.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(stub.start_calls, 1)


# 4 -------------------------------------------------------------------------
class OpenMARestartRecoveryTests(ReliabilityTestBase):
    def test_runtime_unavailable_preserves_state_then_recovers(self):
        task = self.create_queued_task(timeout_seconds=600)
        adapter = _FlakyGetAdapter(pending_forever=True)
        dispatcher = self._dispatcher(adapter, owner_id="openma-restart")
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id

        # OpenMA 重启：get_execution 抛 RuntimeUnavailable
        adapter.raise_get = True
        result = dispatcher.dispatch_once()
        self.assertEqual(result.failed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(
            self.executions.get_execution(execution.id).status, "running"
        )
        self.assertEqual(adapter.execution_count, 1)

        # OpenMA 恢复后继续对账并完成
        adapter.raise_get = False
        adapter.complete_execution(runtime_id, {"openma": "back"})
        final = dispatcher.dispatch_once()
        self.assertIn(task.id, final.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(
            self.executions.get_execution(execution.id).output, {"openma": "back"}
        )
        self.assertEqual(adapter.execution_count, 1)
        self.assertEqual(adapter.start_calls, 1)


# 5 -------------------------------------------------------------------------
class OllamaRestartRecoveryTests(ReliabilityTestBase):
    def _register_alternative(self):
        return models_repo.register_model(
            self.conn,
            f"alt-ollama-model-{uuid.uuid4().hex[:8]}",
            provider="local",
            model_name="qwen3:8b",
            input_price="0.01",
            output_price="0.02",
            currency="USD",
            config={},
        )

    def test_model_health_failure_degrades_then_recovers(self):
        alternative = self._register_alternative()
        router = ModelRouter(self.conn)
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_id,
            task_type="general",
            execution_config={},
        )
        models_repo.set_model_health(
            self.conn, self.model_id, False, reason="ollama down"
        )
        self.assertFalse(router.health_check(self.model_id)["healthy"])
        degraded = router.select_model(task)
        self.assertEqual(degraded["model_id"], str(alternative.id))

        # Ollama 恢复后健康检查通过，路由回到 Agent 默认模型
        models_repo.set_model_health(
            self.conn, self.model_id, True, reason="ollama back"
        )
        self.assertTrue(router.health_check(self.model_id)["healthy"])
        recovered_task = self.create_task(
            model_id=None,
            agent_id=self.agent_id,
            task_type="general",
            execution_config={},
        )
        recovered = router.select_model(recovered_task)
        self.assertEqual(recovered["model_id"], str(self.model_id))

    def test_dispatcher_degrades_to_available_model_when_primary_unhealthy(self):
        alternative = self._register_alternative()
        task = self.create_queued_task(
            model_id=None,
            agent_id=self.agent_id,
            task_type="general",
            execution_config={},
            timeout_seconds=600,
        )
        models_repo.set_model_health(
            self.conn, self.model_id, False, reason="ollama down"
        )
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="ollama-fallback")
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.started)
        execution = self.executions.list_executions(task.id)[0]
        self.assertEqual(execution.model_id, alternative.id)
        self.assertEqual(stub.execution_count, 1)


# 6 -------------------------------------------------------------------------
class HostRestartRecoveryTests(ReliabilityTestBase):
    def test_new_process_instances_recover_persisted_db_state(self):
        task = self.create_queued_task(timeout_seconds=600)
        old_lease = self.leases.acquire(task.id, "old-host")
        self.tasks.transition_task(
            task.id, "dispatching", lease_token=old_lease.lease_token, require_lease=True
        )
        original = self.executions.create_execution(task.id, actor="old-host")
        self._expire_all_leases()

        # 模拟主机重启：全部 Manager 都是新建实例，只有 DB 状态保留
        tasks = TaskManager(self.conn)
        executions = ExecutionManager(self.conn)
        leases = LeaseManager(self.conn)
        worker = EventWorker(self.conn)
        approvals = ApprovalManager(self.conn)
        costs = CostManager(self.conn)
        budget = BudgetGuard(self.conn)
        self.assertEqual(tasks.get_task(task.id).status, "dispatching")
        self.assertEqual(executions.get_execution(original.id).status, "created")
        self.assertTrue(budget.check_task_budget(task.id)["allowed"])
        self.assertEqual(approvals.list_pending_approvals(task_id=task.id), [])
        self.assertEqual(worker.process_pending()["examined"], 0)
        self.assertIsNone(leases.get_active_lease(task.id))

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="new-host")
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.started)
        executions_list = executions.list_executions(task.id)
        self.assertEqual(len(executions_list), 1)
        self.assertEqual(executions_list[0].id, original.id)
        self.assertEqual(executions_list[0].status, "running")
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(
            leases.get_active_lease(task.id).owner_id, "new-host"
        )
        stub.complete_execution(executions_list[0].runtime_execution_id, {"host": "ok"})
        final = dispatcher.dispatch_once()
        self.assertIn(task.id, final.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(costs.reconcile_execution_cost(original.id)["status"], "ok")


# 7 -------------------------------------------------------------------------
class TaskStateReconciliationTests(ReliabilityTestBase):
    def test_task_running_with_completed_execution_is_reconciled(self):
        task = self.create_running_task(timeout_seconds=600)
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        # 直接由 ExecutionManager 完成 Execution（模拟任务状态落盘前崩溃）
        self.executions.record_execution_result(
            execution.id, {"done": True}, status="completed"
        )
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub, owner_id="task-reconcile")
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.reconciled)
        self.assertEqual(result.claimed, [])
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(stub.start_calls, 0)
        self.assertEqual(stub.execution_count, 0)

    def test_task_running_with_failed_execution_reconciles_to_retry(self):
        task = self.create_running_task(timeout_seconds=600, max_retries=3)
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        self.executions.update_execution_status(execution.id, "running")
        self.executions.record_execution_error(
            execution.id, "E_RECONCILE", "boom", status="failed"
        )
        dispatcher = self._dispatcher(
            StubRuntimeAdapter(pending_forever=True),
            retry_backoff_base_s=60.0,
            retry_backoff_cap_s=300.0,
        )
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.failed)
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")


# 8 -------------------------------------------------------------------------
class SessionStateReconciliationTests(ReliabilityTestBase):
    def test_session_mapping_created_and_repaired_on_reconcile(self):
        task = self.create_queued_task(timeout_seconds=600)
        stub = StubRuntimeAdapter(pending_forever=True)
        first = self._dispatcher(stub, owner_id="session-owner-a")
        first.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        session = agent_sessions_repo.get_agent_session_by_execution(
            self.conn, execution.id
        )
        self.assertIsNotNone(session)
        self.assertEqual(session.runtime_session_id, execution.runtime_execution_id)
        self.assertEqual(session.task_id, task.id)
        self.assertEqual(session.session_status, "active")

        # 模拟映射丢失（部分写入/恢复），重启后对账应幂等补齐
        self.conn.execute(
            "DELETE FROM agent_sessions WHERE execution_id = %s", (execution.id,)
        )
        self.assertIsNone(
            agent_sessions_repo.get_agent_session_by_execution(self.conn, execution.id)
        )
        self._expire_all_leases()
        second = self._dispatcher(stub, owner_id="session-owner-b")
        second.dispatch_once()
        repaired = agent_sessions_repo.get_agent_session_by_execution(
            self.conn, execution.id
        )
        self.assertIsNotNone(repaired)
        self.assertEqual(repaired.runtime_session_id, execution.runtime_execution_id)
        self.assertEqual(repaired.task_id, task.id)
        # 再跑一轮不会产生重复映射
        second.dispatch_once()
        count = self.conn.execute(
            "SELECT COUNT(*) AS n FROM agent_sessions WHERE execution_id = %s",
            (execution.id,),
        ).fetchone()["n"]
        self.assertEqual(count, 1)


# 9 -------------------------------------------------------------------------
class CostDataReconciliationTests(ReliabilityTestBase):
    def test_usage_and_ledger_reconcile_and_backfill_missing_cost(self):
        task, execution = self._running_execution()
        worker = EventWorker(self.conn)
        stored = worker.receive_event(
            execution.id,
            self._event(
                "span.model_request_end",
                "evt-cost-reconcile",
                processed_at="2026-12-30T00:00:01Z",
                model_usage={"input_tokens": 1_000_000, "output_tokens": 0},
            ),
        )
        worker.process_event(stored.id)
        manager = CostManager(self.conn)
        ok = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(ok["status"], "ok")
        self.assertEqual(ok["difference"], "0.000000000000")
        self.assertEqual(ok["task_actual_cost"], "0.01000000")
        self.assertEqual(ok["task_ledger_cost"], "0.010000000000")

        # 模拟另一条用量只落 model_usages 未落账（例如 Worker 中途崩溃）
        missing = cost_repo.insert_model_usage(
            self.conn,
            execution.id,
            model_id=self.model_id,
            input_tokens=0,
            output_tokens=1_000_000,
            usage_source="runtime_reported",
        )
        mismatch = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(mismatch["status"], "mismatch")
        self.assertEqual(mismatch["missing_ledger_usage_ids"], [str(missing.id)])
        self.assertEqual(mismatch["difference"], "0.020000000000")

        # 补算并落账后重新对账通过，任务成本与账本一致
        manager.process_usage(missing)
        final = manager.reconcile_execution_cost(execution.id)
        self.assertEqual(final["status"], "ok")
        self.assertEqual(final["difference"], "0.000000000000")
        self.assertEqual(final["ledger_cost"], "0.030000000000")
        self.assertEqual(
            tasks_repo.get(self.conn, task.id).actual_cost, Decimal("0.03")
        )
        self.assertEqual(final["task_actual_cost"], "0.03000000")


# 10 ------------------------------------------------------------------------
class EventDuplicateConsumptionTests(ReliabilityTestBase):
    def test_duplicate_event_receive_process_and_cost_are_idempotent(self):
        _task, execution = self._running_execution()
        worker = EventWorker(self.conn)
        event = self._event(
            "span.model_request_end",
            "evt-dup-1",
            processed_at="2026-12-30T00:00:01Z",
            model_usage={"input_tokens": 1_000_000, "output_tokens": 0},
        )
        stored = worker.receive_event(execution.id, event)
        self.assertIsNotNone(stored)
        # 重复投递同一 runtime_event_id：唯一约束去重
        self.assertIsNone(worker.receive_event(execution.id, event))

        first = worker.process_event(stored.id)
        self.assertEqual(first["status"], "processed")
        second = worker.process_event(stored.id)
        self.assertEqual(second["status"], "already_processed")
        self.assertFalse(second["applied"])

        # 同一 model_request_id 的新事件：usage_duplicate，不重复计量/落账
        duplicate_usage_event = self._event(
            "span.model_request_end",
            "evt-dup-2",
            processed_at="2026-12-30T00:00:02Z",
            model_request_id="evt-dup-1",
            model_usage={"input_tokens": 9_999_999, "output_tokens": 9_999_999},
        )
        stored2 = worker.receive_event(execution.id, duplicate_usage_event)
        result2 = worker.process_event(stored2.id)
        self.assertEqual(result2["status"], "processed")
        self.assertTrue(
            any(a.get("action") == "usage_duplicate" for a in result2["actions"])
        )
        usages = cost_repo.list_model_usages(self.conn, execution_id=execution.id)
        self.assertEqual(len(usages), 1)
        entries = cost_repo.list_cost_entries(self.conn, execution_id=execution.id)
        self.assertEqual(len(entries), 1)
        self.assertEqual(
            CostManager(self.conn).reconcile_execution_cost(execution.id)["status"],
            "ok",
        )


# 11 ------------------------------------------------------------------------
class EventLossCompensationTests(ReliabilityTestBase):
    def test_reconcile_events_compensates_lost_events(self):
        task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "rt-lost-events-1"}
        )
        adapter = _ListEventsAdapter(
            events=[
                {
                    "type": "span.model_request_end",
                    "id": "lost-usage",
                    "processed_at": "2026-12-30T00:00:01Z",
                    "model_usage": {"input_tokens": 1_000_000, "output_tokens": 0},
                },
                {
                    "type": "session.status_idle",
                    "id": "lost-idle",
                    "processed_at": "2026-12-30T00:00:02Z",
                    "stop_reason": {"type": "end_turn"},
                },
            ]
        )
        worker = EventWorker(self.conn, adapter=adapter)
        summary = worker.reconcile_events(execution.id)
        self.assertEqual(summary["status"], "ok")
        self.assertEqual(summary["fetched"], 2)
        self.assertEqual(summary["persisted"], 2)
        self.assertEqual(summary["processed"], 2)
        self.assertEqual(summary["failed"], 0)
        self.assertEqual(
            self.executions.get_execution(execution.id).status, "completed"
        )
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(
            len(cost_repo.list_model_usages(self.conn, execution_id=execution.id)), 1
        )
        self.assertEqual(
            len(cost_repo.list_cost_entries(self.conn, execution_id=execution.id)), 1
        )
        self.assertEqual(
            CostManager(self.conn).reconcile_execution_cost(execution.id)["status"],
            "ok",
        )

        # 再次补偿：全部命中去重，不重复处理/计量
        again = EventWorker(self.conn, adapter=adapter).reconcile_events(execution.id)
        self.assertEqual(again["duplicates"], 2)
        self.assertEqual(again["processed"], 0)
        self.assertEqual(
            len(cost_repo.list_model_usages(self.conn, execution_id=execution.id)), 1
        )
        self.assertEqual(
            len(cost_repo.list_cost_entries(self.conn, execution_id=execution.id)), 1
        )

    def test_reconcile_events_reports_unavailable_without_losing_state(self):
        task, execution = self._running_execution()
        executions_repo.update_fields(
            self.conn, execution.id, {"runtime_execution_id": "rt-lost-events-2"}
        )
        adapter = _ListEventsAdapter(error=RuntimeUnavailable("runtime down"))
        summary = EventWorker(self.conn, adapter=adapter).reconcile_events(
            execution.id
        )
        self.assertEqual(summary["status"], "unavailable")
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        # 恢复后同一对账可正常补偿
        adapter.error = None
        adapter.events = [
            {
                "type": "session.status_idle",
                "id": "lost-idle-2",
                "processed_at": "2026-12-30T00:00:03Z",
                "stop_reason": {"type": "end_turn"},
            }
        ]
        recovered = EventWorker(self.conn, adapter=adapter).reconcile_events(
            execution.id
        )
        self.assertEqual(recovered["status"], "ok")
        self.assertEqual(recovered["processed"], 1)
        self.assertEqual(
            self.executions.get_execution(execution.id).status, "completed"
        )


if __name__ == "__main__":
    unittest.main()
