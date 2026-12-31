"""§5.5 幂等与故障测试（CFAP-05 §5.5 八个场景）。

全部使用内存 fake adapter，不联网、不访问真 OpenMA。断言口径以 fake 的
内存计数为准（`start_calls` / runtime 侧执行对象数量 / 数据库 Execution 数）。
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

from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.errors import InvalidTransition, RuntimeRequestFailed, RuntimeUnavailable
from cfap.event_worker import EventWorker
from cfap.openma_adapter import OpenMAAdapter
from cfap.repo import events as events_repo
from cfap.runtime_adapter import RuntimeAdapter, StubRuntimeAdapter
from cfap.state_machine import EXECUTION_FINAL_STATUSES

# ---------------------------------------------------------------------------
# 内存 fake adapters
# ---------------------------------------------------------------------------


class _FakeAdapterBase(RuntimeAdapter):
    """最小 RuntimeAdapter 内存实现（不联网）。"""

    def __init__(self):
        self.sessions: dict[str, dict] = {}

    def health_check(self) -> bool:
        return True

    def create_session(self, request) -> dict:
        session_id = f"fake-session-{uuid.uuid4().hex[:12]}"
        self.sessions[session_id] = {
            "runtime_session_id": session_id,
            "status": "idle",
            "request": dict(request) if isinstance(request, dict) else request,
        }
        return dict(self.sessions[session_id])

    def get_session(self, runtime_session_id) -> dict:
        session = self.sessions.get(runtime_session_id)
        if session is None:
            return {
                "runtime_session_id": runtime_session_id,
                "status": "not_found",
            }
        return dict(session)

    def get_execution(self, runtime_execution_id) -> dict:
        return {
            "status": "not_found",
            "output": None,
            "error": f"runtime execution not found: {runtime_execution_id}",
            "error_code": "NOT_FOUND",
        }

    def cancel_execution(self, runtime_execution_id) -> dict:
        return {
            "runtime_execution_id": runtime_execution_id,
            "status": "cancelled",
        }


class _TimeoutStartAdapter(_FakeAdapterBase):
    """`start_execution` 超时（runtime 侧没有创建任何执行）。"""

    def __init__(self):
        super().__init__()
        self.start_calls = 0

    @property
    def runtime_count(self) -> int:
        return 0

    def find_execution(self, request):
        return None

    def start_execution(self, request) -> dict:
        self.start_calls += 1
        raise TimeoutError("adapter request timed out")


class _ErrorStartAdapter(_FakeAdapterBase):
    """`start_execution` 抛 HTTP 错误，或返回 {"error": ...} 非法响应。"""

    def __init__(self, *, error: Exception | None = None, response: dict | None = None):
        super().__init__()
        self.error = error
        self.response = response
        self.start_calls = 0

    @property
    def runtime_count(self) -> int:
        return 0

    def find_execution(self, request):
        return None

    def start_execution(self, request) -> dict:
        self.start_calls += 1
        if self.error is not None:
            raise self.error
        return dict(self.response or {"error": {"message": "unknown error"}})


class _LostResponseAdapter(_FakeAdapterBase):
    """模拟「OpenMA 已接受请求但 CFAP 没收到响应」。

    - `start_execution` 先在内存创建 runtime 执行对象，再按 `lose_responses`
      次数抛超时异常（响应丢失）。
    - `find_execution` 支持按 idempotency_key / execution_id 对账；可用
      `lookup_failures` 模拟前 N 次对账查询也不可用。
    - `start_execution` 对同一 idempotency_key 幂等复用（不创建第二个对象）。
    """

    def __init__(self, *, lose_responses: int = 1, lookup_failures: int = 0):
        super().__init__()
        self.lose_responses = lose_responses
        self.lookup_failures = lookup_failures
        self.start_calls = 0
        self.find_calls = 0
        self._executions: dict[str, dict] = {}
        self._by_key: dict[str, str] = {}

    @property
    def runtime_count(self) -> int:
        return len(self._executions)

    def start_execution(self, request) -> dict:
        self.start_calls += 1
        key = request.get("idempotency_key") if isinstance(request, dict) else None
        if key and key in self._by_key:
            rid = self._by_key[key]
            return {
                "runtime_execution_id": rid,
                "status": self._executions[rid]["status"],
                "idempotent_replay": True,
            }
        runtime_id = f"runtime-{uuid.uuid4().hex}"
        self._executions[runtime_id] = {
            "runtime_execution_id": runtime_id,
            "status": "running",
            "output": None,
            "error": None,
            "error_code": None,
            "idempotency_key": key,
            "execution_id": request.get("execution_id") if isinstance(request, dict) else None,
        }
        if key:
            self._by_key[key] = runtime_id
        if self.start_calls <= self.lose_responses:
            raise TimeoutError("response lost after runtime accepted")
        return {"runtime_execution_id": runtime_id, "status": "running"}

    def find_execution(self, request):
        self.find_calls += 1
        if self.lookup_failures > 0:
            self.lookup_failures -= 1
            raise RuntimeUnavailable("runtime lookup unavailable")
        if not isinstance(request, dict):
            return None
        key = request.get("idempotency_key")
        runtime_id = self._by_key.get(key) if key else None
        if runtime_id is None:
            execution_id = request.get("execution_id")
            for rid, record in self._executions.items():
                if str(record.get("execution_id")) == str(execution_id):
                    runtime_id = rid
                    break
        if runtime_id is None:
            return None
        record = self._executions[runtime_id]
        return {
            "runtime_execution_id": runtime_id,
            "status": record["status"],
            "idempotent_replay": True,
        }

    def get_execution(self, runtime_execution_id) -> dict:
        record = self._executions.get(runtime_execution_id)
        if record is None:
            return super().get_execution(runtime_execution_id)
        return {
            "status": record["status"],
            "output": record["output"],
            "error": record["error"],
            "error_code": record["error_code"],
        }

    def complete_execution(self, runtime_execution_id: str, output=None) -> dict:
        record = self._executions[runtime_execution_id]
        record["status"] = "completed"
        record["output"] = output if output is not None else {"fake": True}
        return dict(record)

    def fail_execution(
        self, runtime_execution_id: str, error: str | None = None, *, error_code: str = "FAKE_FAILED"
    ) -> dict:
        record = self._executions[runtime_execution_id]
        record["status"] = "failed"
        record["error"] = error or "fake failure"
        record["error_code"] = error_code
        return dict(record)


class _MappingFindAdapter(_FakeAdapterBase):
    """`find_execution` 返回固定 mapping（用于验证 M-5 语义）。"""

    def __init__(self, response):
        super().__init__()
        self.response = response
        self.find_calls = 0
        self.start_calls = 0

    def find_execution(self, request):
        self.find_calls += 1
        return self.response

    def start_execution(self, request) -> dict:
        self.start_calls += 1
        raise TimeoutError("runtime unavailable")


class _UnavailableFindAdapter(_FakeAdapterBase):
    """`find_execution` 永远不可用（用于验证 M-6 的 created 超时界限）。"""

    def __init__(self):
        super().__init__()
        self.find_calls = 0
        self.start_calls = 0

    def find_execution(self, request):
        self.find_calls += 1
        raise RuntimeUnavailable("runtime lookup unavailable")

    def start_execution(self, request) -> dict:
        self.start_calls += 1
        raise TimeoutError("runtime start unavailable")


class _FlakyGetAdapter(StubRuntimeAdapter):
    """`get_execution` 前 N 次抛连接错误（模拟 OpenMA 重启 / 短暂不可达）。"""

    def __init__(self, *, get_failures: int = 1, **kwargs):
        super().__init__(**kwargs)
        self.get_failures = get_failures
        self.get_calls = 0

    def get_execution(self, runtime_execution_id) -> dict:
        self.get_calls += 1
        if self.get_failures > 0:
            self.get_failures -= 1
            raise RuntimeUnavailable("connection refused (runtime restarting)")
        return super().get_execution(runtime_execution_id)


# ---------------------------------------------------------------------------
# 测试基类
# ---------------------------------------------------------------------------


class FaultTestBase(CfapDBTestCase):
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

    def _dispatcher(self, adapter, owner_id=None, **overrides) -> Dispatcher:
        owner_id = owner_id or f"fault-test-{uuid.uuid4().hex[:6]}"
        return Dispatcher(
            self.conn,
            adapter=adapter,
            owner_id=owner_id,
            config=self._config(**overrides),
        )

    def _expire_all_leases(self):
        future = self._utcnow_plus(hours=1)
        return self.leases.expire_stale(now=future)

    @staticmethod
    def _utcnow_plus(*, hours: int = 0):
        from cfap.db import utcnow

        return utcnow() + timedelta(hours=hours)

    def _running_execution(self, **task_overrides):
        task = self.create_queued_task(**task_overrides)
        self.tasks.transition_task(task.id, "dispatching")
        self.tasks.transition_task(task.id, "running")
        execution = self.executions.create_execution(task.id)
        self.executions.update_execution_status(execution.id, "submitted")
        execution = self.executions.update_execution_status(execution.id, "running")
        return task, execution

    def _assert_no_stuck_executions(self, task_id):
        executions = self.executions.list_executions(task_id)
        for execution in executions:
            self.assertIn(execution.status, EXECUTION_FINAL_STATUSES)


# ---------------------------------------------------------------------------
# 场景 1：同一任务重复提交
# ---------------------------------------------------------------------------


class Scenario1DuplicateSubmitTests(FaultTestBase):
    def test_duplicate_submit_same_task_and_two_dispatchers_do_not_duplicate(self):
        task = self.create_task(title="duplicate submit", timeout_seconds=600)
        first = self.tasks.submit_task(task.id)
        self.assertEqual(first.status, "queued")
        # 同一 task 第二次 submit：状态机拒绝，不产生第二个 Task / Execution
        with self.assertRaises(InvalidTransition):
            self.tasks.submit_task(task.id)
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        self.assertEqual(
            self.conn.execute(
                "SELECT count(*) AS n FROM tasks WHERE id = %s", (task.id,)
            ).fetchone()["n"],
            1,
        )

        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher_a = self._dispatcher(stub, owner_id="dispatcher-A")
        dispatcher_b = self._dispatcher(stub, owner_id="dispatcher-B")

        result_a = dispatcher_a.dispatch_once()
        result_b = dispatcher_b.dispatch_once()

        self.assertEqual(result_a.claimed, [task.id])
        self.assertEqual(result_a.started, [task.id])
        self.assertEqual(result_b.claimed, [])
        self.assertEqual(result_b.started, [])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].execution_no, 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

    def test_same_execution_idempotency_key_does_not_create_second_execution(self):
        task = self.create_queued_task(timeout_seconds=600)
        key = f"idem-{uuid.uuid4().hex}"
        first = self.executions.create_execution(task.id, idempotency_key=key)
        second = self.executions.create_execution(task.id, idempotency_key=key)
        self.assertEqual(first.id, second.id)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)


# ---------------------------------------------------------------------------
# 场景 2：Adapter 请求超时
# ---------------------------------------------------------------------------


class Scenario2AdapterTimeoutTests(FaultTestBase):
    def test_start_timeout_marks_execution_failed_and_task_retry_waiting(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        adapter = _TimeoutStartAdapter()
        dispatcher = self._dispatcher(adapter)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task.id])
        self.assertEqual(result.started, [])
        self.assertEqual(result.failed, [task.id])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "failed")
        self.assertEqual(execution.error_code, "START_FAILED")
        self.assertIn("timed out", execution.error_message)
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertIsNone(self.leases.get_active_lease(task.id))
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.runtime_count, 0)
        self._assert_no_stuck_executions(task.id)

    def test_timeout_retries_then_exhausts_without_half_execution(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=1)
        adapter = _TimeoutStartAdapter()
        dispatcher = self._dispatcher(adapter, retry_backoff_base_s=0.0)

        first = dispatcher.dispatch_once()
        self.assertEqual(first.failed, [task.id])
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")

        second = dispatcher.dispatch_once()
        self.assertEqual(second.claimed, [task.id])
        self.assertEqual(second.failed, [task.id])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 2)
        self.assertEqual(executions[0].status, "failed")
        self.assertEqual(executions[1].status, "failed")
        self.assertEqual(executions[1].retry_of, executions[0].id)
        updated = self.tasks.get_task(task.id)
        self.assertEqual(updated.status, "failed")
        self.assertEqual(updated.retry_count, 1)
        self.assertEqual(adapter.start_calls, 2)
        self._assert_no_stuck_executions(task.id)
        self.assertIsNone(self.leases.get_active_lease(task.id))


# ---------------------------------------------------------------------------
# 场景 3：OpenMA 返回错误
# ---------------------------------------------------------------------------


class Scenario3OpenMAErrorTests(FaultTestBase):
    def test_start_http_500_fails_with_readable_error_code_and_message(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=2)
        adapter = _ErrorStartAdapter(
            error=RuntimeRequestFailed(
                "OpenMA POST /v1/sessions 返回 HTTP 500: internal error",
                status_code=500,
            )
        )
        dispatcher = self._dispatcher(adapter)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.failed, [task.id])
        execution = self.executions.list_executions(task.id)[0]
        self.assertEqual(execution.status, "failed")
        self.assertEqual(execution.error_code, "START_FAILED")
        self.assertIn("500", execution.error_message)
        self.assertIn("internal error", execution.error_message)
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertEqual(adapter.start_calls, 1)
        self._assert_no_stuck_executions(task.id)

    def test_start_error_payload_without_runtime_id_marks_invalid_response(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=2)
        adapter = _ErrorStartAdapter(
            response={"error": {"type": "internal_error", "message": "server exploded"}}
        )
        dispatcher = self._dispatcher(adapter)

        result = dispatcher.dispatch_once()

        self.assertEqual(result.failed, [task.id])
        execution = self.executions.list_executions(task.id)[0]
        self.assertEqual(execution.status, "failed")
        self.assertEqual(execution.error_code, "START_RESPONSE_INVALID")
        self.assertIn("server exploded", execution.error_message)
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self._assert_no_stuck_executions(task.id)


# ---------------------------------------------------------------------------
# 场景 4：OpenMA 已接受请求但响应丢失（★特别验收）
# ---------------------------------------------------------------------------


class Scenario4AcceptedButResponseLostTests(FaultTestBase):
    def test_lost_response_is_adopted_by_reconcile_without_second_execution(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        adapter = _LostResponseAdapter(lose_responses=1)
        dispatcher = self._dispatcher(adapter)

        result = dispatcher.dispatch_once()

        # runtime 侧确实创建了 1 个执行，但 start_execution 抛了超时
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.runtime_count, 1)
        self.assertIn(task.id, result.started)
        # Dispatcher 通过对账认出 runtime 已接受，不使用失败的执行直接重试
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "running")
        self.assertIn(execution.status, ("running",))
        self.assertIsNotNone(execution.runtime_execution_id)
        self.assertIsNone(execution.error_code)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        # 没有盲建第二个 Execution / 第二个 runtime 执行
        self.assertNotEqual(self.tasks.get_task(task.id).status, "retry_waiting")

        # 后续按 runtime 对账收尾，全程仍只有 1 个 runtime 执行
        runtime_id = execution.runtime_execution_id
        adapter.complete_execution(runtime_id, {"answer": 42})
        second = dispatcher.dispatch_once()
        self.assertIn(task.id, second.completed)
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output, {"answer": 42})
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.runtime_count, 1)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)

    def test_lost_response_with_unavailable_lookup_stays_reconcilable(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        adapter = _LostResponseAdapter(lose_responses=1, lookup_failures=1)
        dispatcher = self._dispatcher(adapter)

        first = dispatcher.dispatch_once()

        # 第一次对账也不可用：Execution 不得落 failed，任务不得直接走 retry_waiting
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.runtime_count, 1)
        self.assertEqual(first.failed, [])
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertNotIn(execution.status, EXECUTION_FINAL_STATUSES)
        self.assertEqual(execution.status, "created")
        self.assertEqual(self.tasks.get_task(task.id).status, "dispatching")

        # 下一轮 dispatch 通过对账认出 runtime 已存在的执行，不重复提交
        second = dispatcher.dispatch_once()
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.runtime_count, 1)
        self.assertEqual(second.failed, [])
        self.assertIn(task.id, second.started)
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "running")
        self.assertIsNotNone(execution.runtime_execution_id)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

        adapter.complete_execution(execution.runtime_execution_id, {"ok": True})
        third = dispatcher.dispatch_once()
        self.assertIn(task.id, third.completed)
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.runtime_count, 1)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)


class _RecordingTransport:
    """OpenMAAdapter 测试用最小 transport（按 method + path 返回预置响应）。"""

    def __init__(self, routes: dict[tuple[str, str], object]):
        self.routes = routes
        self.requests: list[tuple[str, str]] = []

    def request(self, method, url, *, headers=None, json_body=None, timeout=30.0):
        from urllib.parse import urlparse

        path = urlparse(url).path
        self.requests.append((method, path))
        handler = self.routes.get((method, path))
        if handler is None:
            return 404, {"error": "not found"}
        if isinstance(handler, BaseException):
            raise handler
        return handler


class Scenario4AdapterLookupTests(unittest.TestCase):
    """对账查找（`find_execution`）在 Stub 与 OpenMAAdapter 上的行为。"""

    def test_stub_find_execution_matches_idempotency_key_and_execution_id(self):
        stub = StubRuntimeAdapter(pending_forever=True)
        started = stub.start_execution(
            {"idempotency_key": "idem-k1", "execution_id": "exec-1"}
        )
        runtime_id = started["runtime_execution_id"]
        self.assertEqual(
            stub.find_execution({"idempotency_key": "idem-k1"})["runtime_execution_id"],
            runtime_id,
        )
        self.assertEqual(
            stub.find_execution({"execution_id": "exec-1"})["runtime_execution_id"],
            runtime_id,
        )
        self.assertIsNone(stub.find_execution({"idempotency_key": "unknown"}))
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)

    def test_openma_find_execution_requires_submitted_turn_in_events(self):
        transport = _RecordingTransport(
            {
                ("GET", "/v1/sessions"): (
                    200,
                    {
                        "data": [
                            {
                                "id": "session_x",
                                "status": "running",
                                "metadata": {"cfap_execution_id": "exec-1"},
                            }
                        ]
                    },
                ),
                ("GET", "/v1/sessions/session_x/events"): (
                    200,
                    {"data": [{"id": "sevt_1", "type": "user.message"}]},
                ),
            }
        )
        adapter = OpenMAAdapter(
            "http://openma.invalid",
            default_agent_id="agent-x",
            default_environment_id="env-x",
            transport=transport,
        )
        found = adapter.find_execution({"execution_id": "exec-1", "idempotency_key": "k"})
        self.assertEqual(found["runtime_execution_id"], "session_x")
        self.assertTrue(found["idempotent_replay"])

    def test_openma_find_execution_returns_none_when_turn_not_submitted(self):
        transport = _RecordingTransport(
            {
                ("GET", "/v1/sessions"): (
                    200,
                    {
                        "data": [
                            {
                                "id": "session_x",
                                "status": "idle",
                                "metadata": {"cfap_execution_id": "exec-1"},
                            }
                        ]
                    },
                ),
                ("GET", "/v1/sessions/session_x/events"): (
                    200,
                    {"data": [{"id": "sevt_1", "type": "agent.message"}]},
                ),
            }
        )
        adapter = OpenMAAdapter(
            "http://openma.invalid",
            default_agent_id="agent-x",
            default_environment_id="env-x",
            transport=transport,
        )
        self.assertIsNone(adapter.find_execution({"execution_id": "exec-1"}))

    def test_openma_find_execution_propagates_runtime_unavailable(self):
        transport = _RecordingTransport(
            {("GET", "/v1/sessions"): RuntimeUnavailable("openma down")}
        )
        adapter = OpenMAAdapter(
            "http://openma.invalid",
            default_agent_id="agent-x",
            default_environment_id="env-x",
            transport=transport,
        )
        with self.assertRaises(RuntimeUnavailable):
            adapter.find_execution({"execution_id": "exec-1"})


class Scenario4LookupContractFixTests(FaultTestBase):
    """M-5：非空但缺 runtime id 的 mapping = 无法确认，空 mapping 才是确认不存在。"""

    def test_non_empty_mapping_without_runtime_id_is_unavailable(self):
        from cfap.dispatcher import _RUNTIME_UNAVAILABLE, DispatchResult

        task = self.create_queued_task(timeout_seconds=600)
        execution = self.executions.create_execution(task.id)
        adapter = _MappingFindAdapter({"status": "running"})
        dispatcher = self._dispatcher(adapter)
        found = dispatcher._lookup_runtime_execution(
            task, execution, None, DispatchResult()
        )
        self.assertIs(found, _RUNTIME_UNAVAILABLE)
        self.assertEqual(adapter.start_calls, 0)

    def test_empty_mapping_means_confirmed_absent(self):
        from cfap.dispatcher import DispatchResult

        task = self.create_queued_task(timeout_seconds=600)
        execution = self.executions.create_execution(task.id)
        adapter = _MappingFindAdapter({})
        dispatcher = self._dispatcher(adapter)
        found = dispatcher._lookup_runtime_execution(
            task, execution, None, DispatchResult()
        )
        self.assertIsNone(found)
        self.assertEqual(adapter.start_calls, 0)


class Scenario5RuntimeUnavailableTimeoutTests(FaultTestBase):
    """M-6：runtime 不可达时 created Execution 不能永久卡住并占用并发槽。"""

    def test_created_execution_times_out_when_runtime_unreachable(self):
        task = self.create_queued_task(timeout_seconds=1, max_retries=2)
        lease = self.leases.acquire(task.id, "dispatcher-A")
        self.tasks.transition_task(
            task.id,
            "dispatching",
            lease_token=lease.lease_token,
            require_lease=True,
            actor="dispatcher-A",
        )
        execution = self.executions.create_execution(task.id, actor="dispatcher-A")
        past = self._utcnow_plus(hours=-1)
        self.conn.execute(
            "UPDATE executions SET created_at = %s WHERE id = %s",
            (past, execution.id),
        )
        self._expire_all_leases()

        adapter = _UnavailableFindAdapter()
        dispatcher = self._dispatcher(adapter, owner_id="dispatcher-B")
        result = dispatcher.dispatch_once()

        self.assertEqual(adapter.start_calls, 0)
        self.assertIn(execution.id, result.timed_out)
        self.assertIn(task.id, result.failed)
        failed = self.executions.get_execution(execution.id)
        self.assertEqual(failed.status, "failed")
        self.assertEqual(failed.error_code, "TIMEOUT")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertIsNone(self.leases.get_active_lease(task.id))


# ---------------------------------------------------------------------------
# 场景 5：Dispatcher 在提交后崩溃
# ---------------------------------------------------------------------------


class Scenario5DispatcherCrashAfterSubmitTests(FaultTestBase):
    def test_new_dispatcher_adopts_already_submitted_runtime_execution(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        crashed = self._dispatcher(stub, owner_id="dispatcher-crashed")

        # 模拟崩溃前：已认领任务、建了 Execution、adapter 已成功提交 runtime，
        # 但还没把 runtime_execution_id / 状态落库，Dispatcher 实例直接丢弃。
        lease = self.leases.acquire(task.id, "dispatcher-crashed")
        self.tasks.transition_task(
            task.id,
            "dispatching",
            lease_token=lease.lease_token,
            require_lease=True,
            actor="dispatcher-crashed",
        )
        execution = self.executions.create_execution(task.id, actor="dispatcher-crashed")
        request = crashed._build_start_request(self.tasks.get_task(task.id), execution)
        response = stub.start_execution(request)
        runtime_id = response["runtime_execution_id"]
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertIsNone(self.executions.get_execution(execution.id).runtime_execution_id)
        self._expire_all_leases()
        del crashed

        newcomer = self._dispatcher(stub, owner_id="dispatcher-new")
        result = newcomer.dispatch_once()

        # 新 Dispatcher 按幂等键认出已提交的 runtime 执行，不重复 start
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        adopted = executions[0]
        self.assertEqual(adopted.id, execution.id)
        self.assertEqual(adopted.status, "running")
        self.assertEqual(adopted.runtime_execution_id, runtime_id)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(result.claimed, [])
        self.assertIn(task.id, result.started)
        self.assertIn(task.id, result.reconciled)

        stub.complete_execution(runtime_id, {"done": True})
        final = newcomer.dispatch_once()
        self.assertIn(task.id, final.completed)
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)


# ---------------------------------------------------------------------------
# 场景 6：Event Worker 在处理事件时崩溃
# ---------------------------------------------------------------------------


class Scenario6EventWorkerCrashTests(FaultTestBase):
    def test_event_worker_crash_mid_status_update_keeps_event_retryable(self):
        task, execution = self._running_execution(timeout_seconds=600, max_retries=3)
        worker = EventWorker(self.conn)
        msg = worker.receive_event(
            execution.id,
            {
                "id": "sevt-msg",
                "type": "agent.message",
                "processed_at": "2026-12-30T00:00:01Z",
                "content": [{"type": "text", "text": "final answer"}],
            },
        )
        idle_event = {
            "id": "sevt-idle",
            "type": "session.status_idle",
            "processed_at": "2026-12-30T00:00:02Z",
            "stop_reason": {"type": "end_turn"},
        }
        stored = worker.receive_event(execution.id, idle_event)
        self.assertIsNotNone(msg)
        self.assertIsNotNone(stored)
        self.assertEqual(worker.process_event(msg.id)["status"], "processed")

        def crashing_mark(*args, **kwargs):
            # 模拟状态已写入后 Worker 崩溃（标记 processed 前抛错）
            raise RuntimeError("event worker crashed mid-processing")

        with mock.patch.object(
            events_repo, "mark_execution_event_processed", side_effect=crashing_mark
        ):
            failed = worker.process_event(stored.id)

        self.assertEqual(failed["status"], "failed")
        self.assertFalse(failed["processed"])
        self.assertIn("event worker crashed", failed["error"])
        # 原始事件仍在、processed 仍为 FALSE；事务回滚，Execution/Task 状态没被改坏
        still = events_repo.get_execution_event(self.conn, stored.id)
        self.assertIsNotNone(still)
        self.assertFalse(still.processed)
        self.assertEqual(still.payload, idle_event)
        self.assertEqual(self.executions.get_execution(execution.id).status, "running")
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(
            len(
                [
                    e
                    for e in events_repo.list_execution_events(self.conn, execution.id)
                    if e.event_type == "result_recorded"
                ]
            ),
            0,
        )

        # 重跑不丢：事件被处理，执行与任务状态最终收口
        retried = worker.retry_failed_event(stored.id)
        self.assertEqual(retried["status"], "processed")
        self.assertTrue(retried["retried"])
        self.assertTrue(events_repo.get_execution_event(self.conn, stored.id).processed)
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output["text"], "final answer")
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        # 没有重复修改状态（初始 running + 一次 completed）
        self.assertEqual(
            len(
                [
                    e
                    for e in events_repo.list_execution_events(self.conn, execution.id)
                    if e.event_type == "result_recorded"
                ]
            ),
            1,
        )


# ---------------------------------------------------------------------------
# 场景 7：OpenMA 执行过程中重启
# ---------------------------------------------------------------------------


class Scenario7RuntimeRestartDuringExecutionTests(FaultTestBase):
    def test_runtime_restart_connection_error_preserves_state_then_recovers(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        adapter = _FlakyGetAdapter(get_failures=1, pending_forever=True)
        dispatcher = self._dispatcher(adapter)

        first = dispatcher.dispatch_once()
        self.assertEqual(first.started, [task.id])
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id
        self.assertEqual(execution.status, "running")
        self.assertEqual(self.tasks.get_task(task.id).status, "running")

        # OpenMA 重启：本轮 get_execution 抛连接错误 -> _RUNTIME_UNAVAILABLE
        second = dispatcher.dispatch_once()
        self.assertEqual(second.completed, [])
        self.assertEqual(second.failed, [])
        preserved = self.executions.get_execution(execution.id)
        self.assertEqual(preserved.status, "running")
        self.assertEqual(preserved.runtime_execution_id, runtime_id)
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.execution_count, 1)

        # 恢复后下一轮对账拿到 completed，最终任务完成，仍只有 1 个执行
        adapter.complete_execution(runtime_id, {"recovered": True})
        third = dispatcher.dispatch_once()
        self.assertIn(task.id, third.completed)
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output, {"recovered": True})
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(adapter.start_calls, 1)
        self.assertEqual(adapter.execution_count, 1)


# ---------------------------------------------------------------------------
# 场景 8：Flow 和 OpenMA 状态不一致
# ---------------------------------------------------------------------------


class Scenario8StateMismatchTests(FaultTestBase):
    def test_cfap_running_but_runtime_completed_is_corrected_without_duplicate(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id
        self.assertEqual(execution.status, "running")

        stub.complete_execution(runtime_id, {"answer": "runtime wins"})
        updated = dispatcher.reconcile_execution(execution.id)

        self.assertEqual(updated.status, "completed")
        self.assertEqual(updated.output, {"answer": "runtime wins"})
        self.assertEqual(self.executions.get_execution(execution.id).status, "completed")
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)

        # 再跑一轮 dispatch：不重复创建执行，不重复改状态
        again = dispatcher.dispatch_once()
        self.assertEqual(again.claimed, [])
        self.assertEqual(again.started, [])
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)

    def test_cfap_running_but_runtime_failed_is_corrected_without_duplicate(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        runtime_id = execution.runtime_execution_id

        stub.fail_execution(runtime_id, "runtime says failed", error_code="E_MISMATCH")
        updated = dispatcher.reconcile_execution(execution.id)

        self.assertEqual(updated.status, "failed")
        self.assertEqual(updated.error_code, "E_MISMATCH")
        self.assertEqual(self.tasks.get_task(task.id).status, "retry_waiting")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(adapter_execution_count(stub), 1)

    def test_cfap_terminal_completed_not_overwritten_by_runtime_still_running(self):
        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        dispatcher = self._dispatcher(stub)
        dispatcher.dispatch_once()
        execution = self.executions.list_executions(task.id)[0]
        # 反向不一致：CFAP 已 recorded completed，runtime 仍 running
        self.executions.record_execution_result(
            execution.id, {"already": "done"}, status="completed"
        )

        result = dispatcher.dispatch_once()

        # 以 CFAP 终态为准收尾（不崩溃、不重复提交、不覆盖终态结果）
        self.assertIn(task.id, result.completed)
        finished = self.executions.get_execution(execution.id)
        self.assertEqual(finished.status, "completed")
        self.assertEqual(finished.output, {"already": "done"})
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 1)


def adapter_execution_count(adapter) -> int:
    return getattr(adapter, "execution_count", 0)


if __name__ == "__main__":
    unittest.main()
