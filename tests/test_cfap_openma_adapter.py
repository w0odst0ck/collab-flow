"""OpenMAAdapter 测试（CFAP-03 §5 / CFAP-05 §5.2 P2）。

- 全部通过 **fake transport** 驱动，**不联网**（不访问 localhost:8787）。
- 覆盖：health_check / create_session（含 metadata 幂等复用）/ start_execution
  （user.message + Idempotency-Key）/ get_execution 判定（running / completed /
  failed / cancelled / terminated）/ cancel_execution / list_events / get_usage /
  capabilities / 错误转换 / Dispatcher 真库集成（adapter 仍用 fake transport）。
"""

from __future__ import annotations

import os
import sys
import unittest
import urllib.parse
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.errors import RuntimeRequestFailed, RuntimeUnavailable, ValidationError
from cfap.openma_adapter import OpenMAAdapter, UrllibTransport
from cfap.repo import agent_sessions as agent_sessions_repo
from cfap.repo import executions as executions_repo
from cfap.runtime_adapter import RuntimeAdapter

# CFAP-03 §5.4 能力集合的 10 个字段名
CAPABILITY_FIELDS = (
    "session_create",
    "execution_submit",
    "execution_cancel",
    "execution_query",
    "event_stream",
    "event_polling",
    "usage_reporting",
    "execution_resume",
    "workspace_persistence",
    "sandbox_support",
)

BASE_URL = "http://openma.test:8787"
SESSION_ID = "session_test_abc123"


class FakeTransport:
    """按 (method, path) 路由的内存 transport；记录全部请求。"""

    def __init__(self):
        self.routes: dict[tuple[str, str], object] = {}
        self.requests: list[dict] = []

    def add(self, method: str, path: str, response):
        self.routes[(method, path)] = response
        return self

    def request(self, method, url, *, headers=None, json_body=None, timeout=30.0):
        parsed = urllib.parse.urlsplit(url)
        entry = {
            "method": method,
            "url": url,
            "path": parsed.path,
            "query": urllib.parse.parse_qs(parsed.query),
            "headers": dict(headers or {}),
            "json_body": json_body,
            "timeout": timeout,
        }
        self.requests.append(entry)
        handler = self.routes.get((method, parsed.path))
        if handler is None:
            raise AssertionError(f"unexpected request: {method} {parsed.path}")
        if callable(handler):
            handler = handler(entry)
        if isinstance(handler, BaseException):
            raise handler
        return handler

    def calls(self, method=None, path=None) -> list[dict]:
        return [
            request
            for request in self.requests
            if (method is None or request["method"] == method)
            and (path is None or request["path"] == path)
        ]


def _event(event_type: str, *, event_id: str | None = None, **fields) -> dict:
    event = {"id": event_id or f"sevt_{event_type}", "type": event_type}
    event.update(fields)
    return event


def _session(status: str = "idle", **fields) -> dict:
    data = {"id": SESSION_ID, "status": status, "usage": {"input_tokens": 0, "output_tokens": 0}}
    data.update(fields)
    return data


class OpenMAAdapterTestBase(unittest.TestCase):
    def setUp(self):
        self.transport = FakeTransport()
        self.adapter = OpenMAAdapter(
            BASE_URL,
            timeout_s=7.5,
            default_agent_id="agent_default",
            default_environment_id="env_default",
            transport=self.transport,
        )

    def request_for(self, **overrides) -> dict:
        request = {
            "task_id": "task-uuid-1",
            "task_code": "CFAP-TASK-000001",
            "execution_id": "exec-uuid-1",
            "execution_code": "CFAP-EXEC-000001",
            "idempotency_key": "task-uuid-1:1",
            "title": "测试任务",
            "description": "执行目标：打印 hello",
            "task_type": "coding",
            "execution_config": {
                "openma_agent": "agent_cfg",
                "environment_id": "env_cfg",
            },
            "metadata": {},
        }
        request.update(overrides)
        return request

    def register_events(self, session_id: str, events_desc: list, *, status: int = 200):
        self.transport.add(
            "GET", f"/v1/sessions/{session_id}/events", (status, {"data": events_desc})
        )

    def register_session(self, session_id: str, session: dict, *, status: int = 200):
        self.transport.add("GET", f"/v1/sessions/{session_id}", (status, session))


# ---------------------------------------------------------------------------
# health_check
# ---------------------------------------------------------------------------


class OpenMAAdapterHealthTests(OpenMAAdapterTestBase):
    def test_health_ok(self):
        self.transport.add("GET", "/health", (200, {"status": "ok", "runtime": "node"}))
        self.assertTrue(self.adapter.health_check())
        self.assertEqual(self.transport.requests[0]["url"], f"{BASE_URL}/health")
        self.assertEqual(self.transport.requests[0]["method"], "GET")

    def test_health_degraded_returns_false(self):
        self.transport.add("GET", "/health", (200, {"status": "degraded"}))
        self.assertFalse(self.adapter.health_check())

    def test_health_http_error_returns_false(self):
        self.transport.add("GET", "/health", (503, {"status": "error"}))
        self.assertFalse(self.adapter.health_check())

    def test_health_connection_error_returns_false(self):
        self.transport.add("GET", "/health", RuntimeUnavailable("connection refused"))
        self.assertFalse(self.adapter.health_check())

    def test_health_timeout_returns_false(self):
        self.transport.add("GET", "/health", TimeoutError("timed out"))
        self.assertFalse(self.adapter.health_check())

    def test_health_non_mapping_returns_false(self):
        self.transport.add("GET", "/health", (200, "ok"))
        self.assertFalse(self.adapter.health_check())


# ---------------------------------------------------------------------------
# create_session
# ---------------------------------------------------------------------------


class OpenMAAdapterCreateSessionTests(OpenMAAdapterTestBase):
    def _register_empty_list(self):
        self.transport.add("GET", "/v1/sessions", (200, {"data": []}))

    def test_requires_mapping(self):
        with self.assertRaises(ValidationError):
            self.adapter.create_session("not-a-mapping")

    def test_requires_execution_id(self):
        self._register_empty_list()
        with self.assertRaises(ValidationError) as ctx:
            self.adapter.create_session({"task_id": "t1"})
        self.assertIn("execution_id", str(ctx.exception))

    def test_missing_agent_raises_validation_error(self):
        adapter = OpenMAAdapter(BASE_URL, default_environment_id="env_default", transport=self.transport)
        self._register_empty_list()
        with self.assertRaises(ValidationError) as ctx:
            adapter.create_session(self.request_for(execution_config={"environment_id": "env_cfg"}))
        self.assertIn("agent", str(ctx.exception))

    def test_missing_environment_raises_validation_error(self):
        adapter = OpenMAAdapter(BASE_URL, default_agent_id="agent_default", transport=self.transport)
        self._register_empty_list()
        with self.assertRaises(ValidationError) as ctx:
            adapter.create_session(self.request_for(execution_config={"openma_agent": "agent_cfg"}))
        self.assertIn("environment", str(ctx.exception))

    def test_creates_session_with_config_targets_and_metadata(self):
        self._register_empty_list()
        self.transport.add(
            "POST", "/v1/sessions", (201, {"id": SESSION_ID, "status": "idle"})
        )
        result = self.adapter.create_session(self.request_for())

        self.assertEqual(result["runtime_session_id"], SESSION_ID)
        self.assertEqual(result["runtime_execution_id"], SESSION_ID)
        self.assertFalse(result["idempotent_replay"])
        post = self.transport.calls("POST", "/v1/sessions")[0]["json_body"]
        self.assertEqual(post["agent"], "agent_cfg")
        self.assertEqual(post["environment_id"], "env_cfg")
        self.assertEqual(post["title"], "测试任务")
        self.assertEqual(
            post["metadata"],
            {"cfap_execution_id": "exec-uuid-1", "cfap_task_id": "task-uuid-1"},
        )
        # 列表查询带 include_archived=true（找归档 session）
        list_call = self.transport.calls("GET", "/v1/sessions")[0]
        self.assertEqual(list_call["query"].get("include_archived"), ["true"])

    def test_falls_back_to_default_agent_and_environment(self):
        self._register_empty_list()
        self.transport.add("POST", "/v1/sessions", (201, {"id": SESSION_ID, "status": "idle"}))
        self.adapter.create_session(self.request_for(execution_config={}))
        post = self.transport.calls("POST", "/v1/sessions")[0]["json_body"]
        self.assertEqual(post["agent"], "agent_default")
        self.assertEqual(post["environment_id"], "env_default")

    def test_idempotent_reuse_by_metadata(self):
        existing = {
            "id": "session_existing",
            "status": "idle",
            "metadata": {"cfap_execution_id": "exec-uuid-1", "cfap_task_id": "task-uuid-1"},
        }
        self.transport.add("GET", "/v1/sessions", (200, {"data": [existing]}))
        result = self.adapter.create_session(self.request_for())
        self.assertEqual(result["runtime_session_id"], "session_existing")
        self.assertTrue(result["idempotent_replay"])
        self.assertEqual(self.transport.calls("POST", "/v1/sessions"), [])

    def test_metadata_mismatch_creates_new_session(self):
        other = {"id": "session_other", "status": "idle", "metadata": {"cfap_execution_id": "exec-other"}}
        self.transport.add("GET", "/v1/sessions", (200, {"data": [other]}))
        self.transport.add("POST", "/v1/sessions", (201, {"id": SESSION_ID, "status": "idle"}))
        result = self.adapter.create_session(self.request_for())
        self.assertEqual(result["runtime_session_id"], SESSION_ID)
        self.assertFalse(result["idempotent_replay"])

    def test_post_without_id_fails(self):
        self._register_empty_list()
        self.transport.add("POST", "/v1/sessions", (201, {"status": "idle"}))
        with self.assertRaises(RuntimeRequestFailed):
            self.adapter.create_session(self.request_for())

    def test_http_error_raises_request_failed_with_status(self):
        self._register_empty_list()
        self.transport.add("POST", "/v1/sessions", (500, {"error": {"message": "boom"}}))
        with self.assertRaises(RuntimeRequestFailed) as ctx:
            self.adapter.create_session(self.request_for())
        self.assertEqual(ctx.exception.status_code, 500)


# ---------------------------------------------------------------------------
# start_execution
# ---------------------------------------------------------------------------


class OpenMAAdapterStartExecutionTests(OpenMAAdapterTestBase):
    def _register_create(self, session_id: str = SESSION_ID):
        self.transport.add("GET", "/v1/sessions", (200, {"data": []}))
        self.transport.add("POST", "/v1/sessions", (201, {"id": session_id, "status": "idle"}))
        self.transport.add(
            "POST",
            f"/v1/sessions/{session_id}/events",
            (200, {"data": [{"id": "sevt_1", "type": "user.message"}]}),
        )

    def test_creates_session_then_posts_user_message(self):
        self._register_create()
        result = self.adapter.start_execution(self.request_for())

        self.assertEqual(result["runtime_execution_id"], SESSION_ID)
        self.assertEqual(result["runtime_session_id"], SESSION_ID)
        post = self.transport.calls("POST", f"/v1/sessions/{SESSION_ID}/events")[0]
        body = post["json_body"]
        self.assertEqual(body["events"][0]["type"], "user.message")
        text = body["events"][0]["content"][0]["text"]
        self.assertEqual(text, "测试任务\n执行目标：打印 hello")
        self.assertEqual(post["headers"].get("Idempotency-Key"), "task-uuid-1:1")

    def test_uses_runtime_session_id_from_request_without_create(self):
        self._register_create()
        self.adapter.start_execution(self.request_for())
        self.transport.routes.clear()
        self.transport.requests.clear()
        self.transport.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            (200, {"data": [{"id": "sevt_2", "type": "user.message"}]}),
        )
        result = self.adapter.start_execution(
            self.request_for(runtime_session_id=SESSION_ID, runtime_execution_id=SESSION_ID)
        )
        self.assertEqual(result["runtime_execution_id"], SESSION_ID)
        self.assertEqual(self.transport.calls("GET", "/v1/sessions"), [])
        self.assertEqual(self.transport.calls("POST", "/v1/sessions"), [])

    def test_reuses_session_cached_by_previous_create(self):
        self._register_create()
        created = self.adapter.create_session(self.request_for())
        self.assertEqual(created["runtime_session_id"], SESSION_ID)
        result = self.adapter.start_execution(self.request_for())
        self.assertEqual(result["runtime_execution_id"], SESSION_ID)
        # 只建过一次 session
        self.assertEqual(len(self.transport.calls("POST", "/v1/sessions")), 1)

    def test_empty_title_and_description_falls_back_to_task_code(self):
        self._register_create()
        self.adapter.start_execution(self.request_for(title="", description=None))
        body = self.transport.calls("POST", f"/v1/sessions/{SESSION_ID}/events")[0]["json_body"]
        self.assertEqual(body["events"][0]["content"][0]["text"], "CFAP-TASK-000001")

    def test_missing_idempotency_key_omits_header(self):
        self._register_create()
        request = self.request_for()
        request.pop("idempotency_key")
        self.adapter.start_execution(request)
        headers = self.transport.calls("POST", f"/v1/sessions/{SESSION_ID}/events")[0]["headers"]
        self.assertNotIn("Idempotency-Key", headers)

    def test_events_http_400_raises_request_failed(self):
        self._register_create()
        self.transport.add(
            "POST", f"/v1/sessions/{SESSION_ID}/events", (400, {"error": {"message": "bad"}})
        )
        with self.assertRaises(RuntimeRequestFailed) as ctx:
            self.adapter.start_execution(self.request_for())
        self.assertEqual(ctx.exception.status_code, 400)

    def test_retry_after_lost_response_reuses_session_and_idempotency_key(self):
        """OpenMA 已接受但响应丢失：新 Adapter 实例重试时不重复建 session。"""
        first = FakeTransport()
        first.add("GET", "/v1/sessions", (200, {"data": []}))
        first.add("POST", "/v1/sessions", (201, {"id": SESSION_ID, "status": "idle"}))
        first.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            RuntimeUnavailable("connection reset while reading response"),
        )
        adapter_a = OpenMAAdapter(
            BASE_URL,
            default_agent_id="agent_default",
            default_environment_id="env_default",
            transport=first,
        )
        with self.assertRaises(RuntimeUnavailable):
            adapter_a.start_execution(self.request_for())

        # 第二个实例（模拟进程重启）：OpenMA 侧已有带 metadata 的 session
        second = FakeTransport()
        second.add(
            "GET",
            "/v1/sessions",
            (
                200,
                {
                    "data": [
                        {
                            "id": SESSION_ID,
                            "status": "running",
                            "metadata": {"cfap_execution_id": "exec-uuid-1"},
                        }
                    ]
                },
            ),
        )
        second.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            (200, {"data": [{"id": "sevt_1", "type": "user.message"}]}),
        )
        adapter_b = OpenMAAdapter(
            BASE_URL,
            default_agent_id="agent_default",
            default_environment_id="env_default",
            transport=second,
        )
        result = adapter_b.start_execution(self.request_for())
        self.assertEqual(result["runtime_execution_id"], SESSION_ID)
        self.assertEqual(second.calls("POST", "/v1/sessions"), [])
        post = second.calls("POST", f"/v1/sessions/{SESSION_ID}/events")[0]
        self.assertEqual(post["headers"].get("Idempotency-Key"), "task-uuid-1:1")


# ---------------------------------------------------------------------------
# get_execution 判定
# ---------------------------------------------------------------------------


class OpenMAAdapterGetExecutionTests(OpenMAAdapterTestBase):
    def test_running_session(self):
        self.register_session(SESSION_ID, _session("running"))
        self.register_events(SESSION_ID, [_event("session.status_running")])
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "running")

    def test_rescheduling_session_is_running(self):
        self.register_session(SESSION_ID, _session("rescheduling"))
        self.register_events(SESSION_ID, [])
        self.assertEqual(self.adapter.get_execution(SESSION_ID)["status"], "running")

    def test_idle_end_turn_returns_completed_with_last_message_text(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_idle", stop_reason={"type": "end_turn"}),
                _event("session.usage", usage={"input_tokens": 10, "output_tokens": 5}),
                _event(
                    "agent.message",
                    event_id="sevt_msg_2",
                    content=[{"type": "text", "text": "最新回答"}],
                ),
                _event(
                    "agent.message",
                    event_id="sevt_msg_1",
                    content=[{"type": "text", "text": "旧回答"}],
                ),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["output"]["text"], "最新回答")
        self.assertEqual(result["output"]["message_event_id"], "sevt_msg_2")
        self.assertIsNone(result["error"])
        self.assertEqual(result["runtime_execution_id"], SESSION_ID)
        # 事件按 order=desc 拉取
        events_call = self.transport.calls("GET", f"/v1/sessions/{SESSION_ID}/events")[0]
        self.assertEqual(events_call["query"].get("order"), ["desc"])

    def test_idle_end_turn_without_message_completes_without_output(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID, [_event("session.status_idle", stop_reason={"type": "end_turn"})]
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "completed")
        self.assertIsNone(result["output"])

    def test_idle_end_turn_after_interrupt_returns_cancelled(self):
        """真库实测：user.interrupt 后为 idle + end_turn 且没有 agent.message。"""
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_idle", stop_reason={"type": "end_turn"}),
                _event("session.usage", usage={"input_tokens": 0, "output_tokens": 0}),
                _event("span.model_request_end", model_usage={"input_tokens": 0, "output_tokens": 0}),
                _event("user.interrupt"),
                _event("span.model_request_start"),
                _event("session.status_running"),
                _event("user.message"),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(result["error_code"], "OPENMA_INTERRUPTED")
        self.assertIsNone(result["output"])

    def test_interrupt_followed_by_final_message_is_completed(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_idle", stop_reason={"type": "end_turn"}),
                _event(
                    "agent.message",
                    content=[{"type": "text", "text": "重新回答"}],
                ),
                _event("user.interrupt"),
                _event("session.status_running"),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["output"]["text"], "重新回答")

    def test_exhausted_error_returns_failed(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_idle", stop_reason={"type": "retries_exhausted"}),
                _event(
                    "session.error",
                    error={
                        "type": "model_request_failed_error",
                        "message": "Pi provider request failed",
                        "retry_status": {"type": "exhausted"},
                    },
                ),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_SESSION_ERROR")
        self.assertIn("Pi provider request failed", result["error"])

    def test_exhausted_error_without_idle_event_returns_failed(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event(
                    "session.error",
                    error={
                        "type": "unknown_error",
                        "message": "boom",
                        "retry_status": {"type": "exhausted"},
                    },
                )
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_SESSION_ERROR")

    def test_budget_reached_returns_failed(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID, [_event("session.status_idle", stop_reason={"type": "budget_reached"})]
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_BUDGET_REACHED")

    def test_terminated_without_interrupt_returns_failed(self):
        self.register_session(SESSION_ID, _session("terminated"))
        self.register_events(SESSION_ID, [_event("session.status_terminated")])
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_SESSION_TERMINATED")

    def test_terminated_with_interrupt_returns_cancelled(self):
        self.register_session(SESSION_ID, _session("terminated"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_terminated"),
                _event("user.interrupt"),
                _event("session.status_running"),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(result["error_code"], "OPENMA_INTERRUPTED")

    def test_idle_without_terminal_event_stays_running(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(SESSION_ID, [])
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "running")

    def test_stale_idle_before_new_user_message_stays_running(self):
        """M-5：复用 session 时旧 turn 的 idle 不能当成本 turn 结束。"""
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                # 倒序（最新在前）：新 turn 的 user.message 之后还没有任何收尾事件
                _event("user.message"),
                _event("session.status_idle", stop_reason={"type": "end_turn"}),
                _event(
                    "agent.message",
                    event_id="sevt_prev_msg",
                    content=[{"type": "text", "text": "上一轮回答"}],
                ),
                _event("session.status_running"),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "running")
        self.assertIsNone(result["output"])
        self.assertIsNone(result["error"])

    def test_message_event_picked_only_after_latest_user_message(self):
        """M-5：本 turn 的 output 只取最新 user.message 之后的 agent.message。"""
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_idle", stop_reason={"type": "end_turn"}),
                _event(
                    "agent.message",
                    event_id="sevt_msg_new",
                    content=[{"type": "text", "text": "本轮回答"}],
                ),
                _event("user.message"),
                _event(
                    "agent.message",
                    event_id="sevt_msg_old",
                    content=[{"type": "text", "text": "上一轮回答"}],
                ),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["output"]["text"], "本轮回答")
        self.assertEqual(result["output"]["message_event_id"], "sevt_msg_new")

    def test_idle_end_turn_after_new_user_message_completes(self):
        self.register_session(SESSION_ID, _session("idle"))
        self.register_events(
            SESSION_ID,
            [
                _event("session.status_idle", stop_reason={"type": "end_turn"}),
                _event(
                    "agent.message",
                    content=[{"type": "text", "text": "本轮回答"}],
                ),
                _event("user.message"),
            ],
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["output"]["text"], "本轮回答")

    def test_session_404_returns_failed_dict(self):
        self.transport.add(
            "GET",
            f"/v1/sessions/{SESSION_ID}",
            (404, {"error": {"message": "Session not found"}}),
        )
        result = self.adapter.get_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_SESSION_NOT_FOUND")

    def test_get_execution_http_500_propagates(self):
        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}", (500, {"error": {"message": "boom"}})
        )
        with self.assertRaises(RuntimeRequestFailed):
            self.adapter.get_execution(SESSION_ID)

    def test_invalid_runtime_execution_id(self):
        with self.assertRaises(ValidationError):
            self.adapter.get_execution("")


# ---------------------------------------------------------------------------
# cancel_execution
# ---------------------------------------------------------------------------


class OpenMAAdapterCancelTests(OpenMAAdapterTestBase):
    def test_posts_user_interrupt(self):
        self.transport.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            (200, {"data": [{"id": "sevt_int", "type": "user.interrupt"}]}),
        )
        result = self.adapter.cancel_execution(SESSION_ID)
        self.assertEqual(result["status"], "cancel_requested")
        self.assertTrue(result["interrupt_accepted"])
        post = self.transport.calls("POST", f"/v1/sessions/{SESSION_ID}/events")[0]
        self.assertEqual(post["json_body"], {"events": [{"type": "user.interrupt"}]})

    def test_transport_failure_returns_error_dict(self):
        self.transport.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            RuntimeUnavailable("connection refused"),
        )
        result = self.adapter.cancel_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_CANCEL_FAILED")
        self.assertIn("connection refused", result["error"])

    def test_http_conflict_returns_error_dict(self):
        self.transport.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            (409, {"error": {"message": "conflict"}}),
        )
        result = self.adapter.cancel_execution(SESSION_ID)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_CANCEL_FAILED")

    def test_empty_id_returns_error_dict(self):
        result = self.adapter.cancel_execution("")
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error_code"], "OPENMA_CANCEL_FAILED")


# ---------------------------------------------------------------------------
# list_events / get_usage / get_session
# ---------------------------------------------------------------------------


class OpenMAAdapterListEventsAndUsageTests(OpenMAAdapterTestBase):
    def test_list_events_returns_raw_events(self):
        events = [_event("user.message"), _event("agent.message")]
        self.register_events(SESSION_ID, events)
        result = self.adapter.list_events(SESSION_ID)
        self.assertEqual(result, events)
        call = self.transport.calls("GET", f"/v1/sessions/{SESSION_ID}/events")[0]
        self.assertEqual(call["query"].get("limit"), ["100"])

    def test_list_events_with_cursor_passes_page(self):
        self.register_events(SESSION_ID, [])
        self.adapter.list_events(SESSION_ID, cursor="cursor_1")
        call = self.transport.calls("GET", f"/v1/sessions/{SESSION_ID}/events")[0]
        self.assertEqual(call["query"].get("page"), ["cursor_1"])

    def test_list_events_malformed_response_raises(self):
        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}/events", (200, {"data": "not-a-list"})
        )
        with self.assertRaises(RuntimeRequestFailed):
            self.adapter.list_events(SESSION_ID)

    def test_get_usage_from_session_field(self):
        self.register_session(
            SESSION_ID, _session("idle", usage={"input_tokens": 1596, "output_tokens": 88})
        )
        usage = self.adapter.get_usage(SESSION_ID)
        self.assertEqual(usage["runtime_execution_id"], SESSION_ID)
        self.assertEqual(usage["input_tokens"], 1596)
        self.assertEqual(usage["output_tokens"], 88)
        self.assertEqual(usage["usage_source"], "runtime_reported")

    def test_get_usage_falls_back_to_usage_event(self):
        self.register_session(SESSION_ID, _session("idle", usage={}))
        self.register_events(
            SESSION_ID,
            [_event("session.usage", usage={"input_tokens": 20, "output_tokens": 9})],
        )
        usage = self.adapter.get_usage(SESSION_ID)
        self.assertEqual(usage["input_tokens"], 20)
        self.assertEqual(usage["output_tokens"], 9)
        self.assertEqual(usage["usage_source"], "runtime_reported")

    def test_get_usage_unknown_when_no_usage_anywhere(self):
        self.register_session(SESSION_ID, _session("idle", usage={}))
        self.register_events(SESSION_ID, [])
        usage = self.adapter.get_usage(SESSION_ID)
        self.assertEqual(usage["input_tokens"], 0)
        self.assertEqual(usage["output_tokens"], 0)
        self.assertEqual(usage["usage_source"], "unknown")

    def test_get_session_returns_raw_session(self):
        self.register_session(SESSION_ID, _session("running"))
        session = self.adapter.get_session(SESSION_ID)
        self.assertEqual(session["id"], SESSION_ID)
        self.assertEqual(session["runtime_session_id"], SESSION_ID)
        self.assertEqual(session["status"], "running")

    def test_get_session_404_returns_not_found(self):
        self.transport.add("GET", f"/v1/sessions/{SESSION_ID}", (404, {}))
        session = self.adapter.get_session(SESSION_ID)
        self.assertEqual(session["status"], "not_found")

    def test_get_usage_session_404_returns_zero_unknown(self):
        """M-4：404 session 按基类约定降级为零 / unknown 用量，不抛异常。"""
        self.transport.add("GET", f"/v1/sessions/{SESSION_ID}", (404, {}))
        usage = self.adapter.get_usage(SESSION_ID)
        self.assertEqual(
            usage,
            {
                "runtime_execution_id": SESSION_ID,
                "input_tokens": 0,
                "output_tokens": 0,
                "cached_input_tokens": 0,
                "usage_source": "unknown",
            },
        )
        # 没有再去拉事件
        self.assertEqual(
            self.transport.calls("GET", f"/v1/sessions/{SESSION_ID}/events"), []
        )

    def test_get_usage_events_404_returns_zero_unknown(self):
        self.register_session(SESSION_ID, _session("idle", usage={}))
        self.transport.add("GET", f"/v1/sessions/{SESSION_ID}/events", (404, {}))
        usage = self.adapter.get_usage(SESSION_ID)
        self.assertEqual(usage["runtime_execution_id"], SESSION_ID)
        self.assertEqual(usage["input_tokens"], 0)
        self.assertEqual(usage["output_tokens"], 0)
        self.assertEqual(usage["usage_source"], "unknown")

    def test_get_usage_events_500_still_propagates(self):
        self.register_session(SESSION_ID, _session("idle", usage={}))
        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}/events", (500, {"error": {"message": "boom"}})
        )
        with self.assertRaises(RuntimeRequestFailed):
            self.adapter.get_usage(SESSION_ID)


# ---------------------------------------------------------------------------
# 错误转换
# ---------------------------------------------------------------------------


class OpenMAAdapterErrorTranslationTests(OpenMAAdapterTestBase):
    def _session_create_transport(self, error):
        self.transport.add("GET", "/v1/sessions", (200, {"data": []}))
        self.transport.add("POST", "/v1/sessions", error)

    def test_connection_error_becomes_runtime_unavailable(self):
        self._session_create_transport(OSError("connection refused"))
        with self.assertRaises(RuntimeUnavailable):
            self.adapter.create_session(self.request_for())

    def test_timeout_becomes_runtime_unavailable(self):
        self._session_create_transport(TimeoutError("timed out"))
        with self.assertRaises(RuntimeUnavailable):
            self.adapter.create_session(self.request_for())

    def test_http_4xx_becomes_runtime_request_failed(self):
        self._session_create_transport((400, {"error": {"message": "invalid field"}}))
        with self.assertRaises(RuntimeRequestFailed) as ctx:
            self.adapter.create_session(self.request_for())
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(ctx.exception.details, {"error": {"message": "invalid field"}})

    def test_http_5xx_becomes_runtime_request_failed(self):
        self._session_create_transport((502, "bad gateway"))
        with self.assertRaises(RuntimeRequestFailed) as ctx:
            self.adapter.create_session(self.request_for())
        self.assertEqual(ctx.exception.status_code, 502)

    def test_adapter_timeout_passed_to_transport(self):
        self.register_session(SESSION_ID, _session("running"))
        self.register_events(SESSION_ID, [])
        self.adapter.get_execution(SESSION_ID)
        for request in self.transport.requests:
            self.assertEqual(request["timeout"], 7.5)

    def test_urllib_transport_is_default(self):
        adapter = OpenMAAdapter(BASE_URL)
        self.assertIsInstance(adapter._transport, UrllibTransport)


# ---------------------------------------------------------------------------
# capabilities / 接口契约
# ---------------------------------------------------------------------------


class OpenMAAdapterCapabilityTests(OpenMAAdapterTestBase):
    def test_adapter_implements_runtime_adapter(self):
        self.assertIsInstance(self.adapter, RuntimeAdapter)

    def test_capabilities_fields_match_cfap_03_section_5_4(self):
        capabilities = self.adapter.capabilities()
        self.assertEqual(set(capabilities.keys()), set(CAPABILITY_FIELDS))
        self.assertEqual(len(capabilities), 10)

    def test_capability_values_are_honest(self):
        capabilities = self.adapter.capabilities()
        self.assertIs(capabilities["session_create"], True)
        self.assertIs(capabilities["execution_submit"], True)
        self.assertIs(capabilities["execution_query"], True)
        self.assertIs(capabilities["event_stream"], True)
        self.assertIs(capabilities["event_polling"], True)
        self.assertIs(capabilities["usage_reporting"], True)
        # P0 未验证 / 未具备的能力必须为 False / None
        self.assertIs(capabilities["execution_resume"], False)
        self.assertIsNone(capabilities["workspace_persistence"])
        self.assertIs(capabilities["sandbox_support"], True)
        # 取消能力：2026-12-30 真库演练实测（user.interrupt 中止运行中 turn）→ True
        self.assertIs(capabilities["execution_cancel"], True)

    def test_each_call_returns_independent_dict(self):
        first = self.adapter.capabilities()
        first["session_create"] = False
        second = self.adapter.capabilities()
        self.assertIs(second["session_create"], True)


# ---------------------------------------------------------------------------
# Dispatcher 集成（真库 + fake transport）
# ---------------------------------------------------------------------------


class OpenMAAdapterDispatcherIntegrationTests(CfapDBTestCase):
    def _config(self):
        from cfap.dispatcher import DispatcherConfig

        return DispatcherConfig(
            poll_interval_s=0.0,
            max_concurrency=10,
            max_concurrency_per_agent=10,
            max_concurrency_per_model=10,
            lease_ttl_ms=60_000,
            retry_backoff_base_s=60.0,
            retry_backoff_factor=2.0,
            retry_backoff_cap_s=300.0,
        )

    def _new_transport(self):
        transport = FakeTransport()
        transport.add("GET", "/v1/sessions", (200, {"data": []}))
        transport.add("POST", "/v1/sessions", (201, {"id": SESSION_ID, "status": "idle"}))
        transport.add(
            "POST",
            f"/v1/sessions/{SESSION_ID}/events",
            (200, {"data": [{"id": "sevt_1", "type": "user.message"}]}),
        )
        return transport

    def _adapter(self, transport):
        return OpenMAAdapter(
            BASE_URL,
            default_agent_id="agent_default",
            default_environment_id="env_default",
            transport=transport,
        )

    def test_dispatch_once_submits_to_openma_and_records_session_mapping(self):
        from cfap.dispatcher import Dispatcher

        transport = self._new_transport()
        adapter = self._adapter(transport)
        task = self.create_queued_task(
            execution_config={"openma_agent": "agent_cfg", "environment_id": "env_cfg"}
        )
        dispatcher = Dispatcher(
            self.conn, adapter=adapter, owner_id="openma-dispatch", config=self._config()
        )
        result = dispatcher.dispatch_once()

        self.assertEqual(result.counts()["started"], 1)
        self.assertEqual(len(transport.calls("POST", "/v1/sessions")), 1)
        events_post = transport.calls("POST", f"/v1/sessions/{SESSION_ID}/events")
        self.assertEqual(len(events_post), 1)
        self.assertIn("Idempotency-Key", events_post[0]["headers"])

        executions = executions_repo.list_by_task(self.conn, task.id)
        self.assertEqual(len(executions), 1)
        execution = executions[0]
        self.assertEqual(execution.status, "running")
        self.assertEqual(execution.runtime_execution_id, SESSION_ID)

        mapping = agent_sessions_repo.get_agent_session_by_execution(self.conn, execution.id)
        self.assertIsNotNone(mapping)
        self.assertEqual(mapping.runtime_session_id, SESSION_ID)
        self.assertEqual(mapping.task_id, task.id)
        self.assertEqual(mapping.execution_id, execution.id)
        self.assertEqual(mapping.agent_id, self.agent_id)
        self.assertEqual(mapping.session_type, "openma")

    def test_reconcile_completes_task_with_openma_output(self):
        from cfap.dispatcher import Dispatcher

        transport = self._new_transport()
        adapter = self._adapter(transport)
        task = self.create_queued_task(
            execution_config={"openma_agent": "agent_cfg", "environment_id": "env_cfg"}
        )
        dispatcher = Dispatcher(
            self.conn, adapter=adapter, owner_id="openma-reconcile", config=self._config()
        )
        dispatcher.dispatch_once()

        transport.add(
            "GET",
            f"/v1/sessions/{SESSION_ID}",
            (
                200,
                {
                    "id": SESSION_ID,
                    "status": "idle",
                    "usage": {"input_tokens": 1596, "output_tokens": 88},
                },
            ),
        )
        transport.add(
            "GET",
            f"/v1/sessions/{SESSION_ID}/events",
            (
                200,
                {
                    "data": [
                        _event("session.status_idle", stop_reason={"type": "end_turn"}),
                        _event("session.usage", usage={"input_tokens": 1596, "output_tokens": 88}),
                        _event(
                            "agent.message",
                            content=[{"type": "text", "text": "任务完成：hello"}],
                        ),
                    ]
                },
            ),
        )
        second = dispatcher.dispatch_once()

        self.assertEqual(second.counts()["completed"], 1)
        execution = executions_repo.list_by_task(self.conn, task.id)[0]
        self.assertEqual(execution.status, "completed")
        self.assertEqual(execution.output["text"], "任务完成：hello")
        fresh_task = self.tasks.get_task(task.id)
        self.assertEqual(fresh_task.status, "completed")

    def test_reconcile_marks_failed_on_exhausted_error(self):
        from cfap.dispatcher import Dispatcher

        transport = self._new_transport()
        adapter = self._adapter(transport)
        task = self.create_queued_task(
            execution_config={"openma_agent": "agent_cfg", "environment_id": "env_cfg"},
            max_retries=0,
        )
        dispatcher = Dispatcher(
            self.conn, adapter=adapter, owner_id="openma-failure", config=self._config()
        )
        dispatcher.dispatch_once()

        transport.add("GET", f"/v1/sessions/{SESSION_ID}", (200, {"id": SESSION_ID, "status": "idle"}))
        transport.add(
            "GET",
            f"/v1/sessions/{SESSION_ID}/events",
            (
                200,
                {
                    "data": [
                        _event("session.status_idle", stop_reason={"type": "retries_exhausted"}),
                        _event(
                            "session.error",
                            error={
                                "type": "model_request_failed_error",
                                "message": "Pi provider request failed",
                                "retry_status": {"type": "exhausted"},
                            },
                        ),
                    ]
                },
            ),
        )
        result = dispatcher.dispatch_once()

        self.assertEqual(result.counts()["failed"], 1)
        execution = executions_repo.list_by_task(self.conn, task.id)[0]
        self.assertEqual(execution.status, "failed")
        self.assertEqual(execution.error_code, "OPENMA_SESSION_ERROR")
        self.assertEqual(self.tasks.get_task(task.id).status, "failed")

    def test_agent_sessions_insert_is_idempotent_by_runtime_session_id(self):
        task = self.create_queued_task(
            execution_config={"openma_agent": "agent_cfg", "environment_id": "env_cfg"}
        )
        execution = self.executions.create_execution(task.id, actor="test")
        first = agent_sessions_repo.insert_agent_session(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            agent_id=self.agent_id,
            runtime_session_id="session_dup",
            session_type="openma",
        )
        second = agent_sessions_repo.insert_agent_session(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            agent_id=self.agent_id,
            runtime_session_id="session_dup",
            session_type="openma",
        )
        self.assertEqual(first.id, second.id)
        self.assertEqual(
            agent_sessions_repo.get_agent_session_by_execution(self.conn, execution.id).id,
            first.id,
        )

    def test_agent_sessions_requires_runtime_session_id(self):
        task = self.create_queued_task(
            execution_config={"openma_agent": "agent_cfg", "environment_id": "env_cfg"}
        )
        execution = self.executions.create_execution(task.id, actor="test")
        with self.assertRaises(ValidationError):
            agent_sessions_repo.insert_agent_session(
                self.conn,
                task_id=task.id,
                execution_id=execution.id,
                agent_id=self.agent_id,
                runtime_session_id="",
            )




# ---------------------------------------------------------------------------
# H-16 / M-11 / M-12：分页与「不存在」语义修复
# ---------------------------------------------------------------------------


class OpenMAPaginationFixTests(OpenMAAdapterTestBase):
    def _register_session_list_with_target_on_second_page(self):
        def handler(entry):
            page = entry["query"].get("page", [None])[0]
            if page is None:
                return (
                    200,
                    {
                        "data": [
                            {
                                "id": "session_other",
                                "status": "idle",
                                "metadata": {"cfap_execution_id": "exec-other"},
                            }
                        ],
                        "next_page": "sess_p2",
                    },
                )
            if page == "sess_p2":
                return (
                    200,
                    {
                        "data": [
                            {
                                "id": SESSION_ID,
                                "status": "idle",
                                "metadata": {"cfap_execution_id": "exec-uuid-1"},
                            }
                        ],
                        "next_page": None,
                    },
                )
            return (200, {"data": [], "next_page": None})

        self.transport.add("GET", "/v1/sessions", handler)

    def test_h16_find_execution_paginates_events_to_oldest_page(self):
        self.transport.add(
            "GET",
            "/v1/sessions",
            (
                200,
                {
                    "data": [
                        {
                            "id": SESSION_ID,
                            "status": "idle",
                            "metadata": {"cfap_execution_id": "exec-uuid-1"},
                        }
                    ]
                },
            ),
        )

        def events_handler(entry):
            page = entry["query"].get("page", [None])[0]
            if page is None:
                return (
                    200,
                    {
                        "data": [{"id": "m1", "type": "agent.message"}],
                        "next_page": "ev_p2",
                    },
                )
            if page == "ev_p2":
                return (
                    200,
                    {
                        "data": [{"id": "u1", "type": "user.message"}],
                        "next_page": None,
                    },
                )
            return (200, {"data": [], "next_page": None})

        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}/events", events_handler
        )
        found = self.adapter.find_execution({"execution_id": "exec-uuid-1"})
        self.assertEqual(found["runtime_execution_id"], SESSION_ID)
        calls = self.transport.calls("GET", f"/v1/sessions/{SESSION_ID}/events")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0]["query"].get("order"), ["desc"])
        self.assertEqual(calls[1]["query"].get("page"), ["ev_p2"])

    def test_h16_find_execution_raises_when_event_pages_exhausted(self):
        self.transport.add(
            "GET",
            "/v1/sessions",
            (
                200,
                {
                    "data": [
                        {
                            "id": SESSION_ID,
                            "status": "idle",
                            "metadata": {"cfap_execution_id": "exec-uuid-1"},
                        }
                    ]
                },
            ),
        )

        def events_handler(entry):
            return (
                200,
                {
                    "data": [{"id": "m1", "type": "agent.message"}],
                    "next_page": "more",
                },
            )

        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}/events", events_handler
        )
        with mock.patch("cfap.openma_adapter.MAX_EVENT_PAGES", 2):
            with self.assertRaises(RuntimeUnavailable):
                self.adapter.find_execution({"execution_id": "exec-uuid-1"})

    def test_h16_find_execution_treats_running_session_as_submitted(self):
        self.transport.add(
            "GET",
            "/v1/sessions",
            (
                200,
                {
                    "data": [
                        {
                            "id": SESSION_ID,
                            "status": "running",
                            "metadata": {"cfap_execution_id": "exec-uuid-1"},
                        }
                    ]
                },
            ),
        )
        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}/events", (200, {"data": []})
        )
        found = self.adapter.find_execution({"execution_id": "exec-uuid-1"})
        self.assertEqual(found["runtime_execution_id"], SESSION_ID)

    def test_h16_find_execution_idle_without_user_message_is_absent(self):
        self.transport.add(
            "GET",
            "/v1/sessions",
            (
                200,
                {
                    "data": [
                        {
                            "id": SESSION_ID,
                            "status": "idle",
                            "metadata": {"cfap_execution_id": "exec-uuid-1"},
                        }
                    ]
                },
            ),
        )
        self.transport.add(
            "GET", f"/v1/sessions/{SESSION_ID}/events", (200, {"data": []})
        )
        self.assertIsNone(
            self.adapter.find_execution({"execution_id": "exec-uuid-1"})
        )

    def test_m11_create_session_paginates_session_list(self):
        self._register_session_list_with_target_on_second_page()
        result = self.adapter.create_session(self.request_for())
        self.assertEqual(result["runtime_session_id"], SESSION_ID)
        self.assertTrue(result["idempotent_replay"])
        calls = self.transport.calls("GET", "/v1/sessions")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1]["query"].get("page"), ["sess_p2"])

    def test_m11_find_session_raises_when_page_cap_hit(self):
        def handler(entry):
            return (
                200,
                {
                    "data": [
                        {
                            "id": "session_other",
                            "status": "idle",
                            "metadata": {"cfap_execution_id": "other"},
                        }
                    ],
                    "next_page": "more",
                },
            )

        self.transport.add("GET", "/v1/sessions", handler)
        with mock.patch("cfap.openma_adapter.MAX_SESSION_PAGES", 2):
            with self.assertRaises(RuntimeUnavailable):
                self.adapter._find_session_by_execution("exec-uuid-1")

    def test_m12_list_events_page_exposes_next_cursor(self):
        self.transport.add(
            "GET",
            f"/v1/sessions/{SESSION_ID}/events",
            (
                200,
                {
                    "data": [{"id": "e1", "type": "user.message"}],
                    "next_page": "cursor_2",
                },
            ),
        )
        page = self.adapter.list_events_page(SESSION_ID)
        self.assertEqual(page["events"], [{"id": "e1", "type": "user.message"}])
        self.assertEqual(page["next_cursor"], "cursor_2")
        # list_events 仍返回单页原始事件列表（保持旧接口）
        self.assertEqual(
            self.adapter.list_events(SESSION_ID),
            [{"id": "e1", "type": "user.message"}],
        )


if __name__ == "__main__":
    unittest.main()
