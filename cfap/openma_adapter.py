"""OpenMA RuntimeAdapter —— 真 Runtime 接入（CFAP-03 §5 / CFAP-05 §5.2）。

OpenMA（open-managed-agents）没有独立的 "execution" 资源：**一次执行 = 一个 session
的一个 turn**。因此本适配器采用以下映射（详见 CFAP-05 P2 任务书与 P0 技术验证记录）：

    CFAP Execution  <->  OpenMA Session（1 : 1）
    runtime_execution_id := runtime_session_id := OpenMA session id（如 `session_xxx`）

主要 API（本机 `~/opt/openma` 源码与 P0 实测核实）：

    GET  /health                                     健康检查
    POST /v1/sessions                                建 session（body: agent + environment_id）
    GET  /v1/sessions                                列 session（含 metadata）
    GET  /v1/sessions/{sid}                          查 session（status / usage）
    GET  /v1/sessions/{sid}/events                   查事件（order / limit / page）
    POST /v1/sessions/{sid}/events                   发 user.message / user.interrupt
                                                     （支持 Idempotency-Key header）

结果判定（P0 实测的事件链）：

    - session.status == "running" / "rescheduling"               -> running
    - session.status == "idle" 且最后是 session.status_idle
      stop_reason.type == "end_turn"                             -> completed
      （output 取最后一条 agent.message 的文本）
    - 最近一次 session.error 且 retry_status.type == "exhausted" -> failed
    - session.status == "terminated"  -> cancelled（有 user.interrupt）/ failed（否则）

异常约定：
    - 所有 urllib/网络/超时异常都被转换成 `cfap.errors.RuntimeUnavailable`，
      不会把 urllib 异常裸抛给 Dispatcher。
    - HTTP 4xx/5xx 与非法响应结构转换成 `cfap.errors.RuntimeRequestFailed`
      （带 `status_code` / `details`）。
    - `health_check()` 按接口约定只返回 bool，所有异常吞成 False。
    - `cancel_execution()` 按接口约定失败返回错误 dict，不抛异常。
    - `get_execution()` 遇到 session 404 返回 failed dict（`OPENMA_SESSION_NOT_FOUND`），
      让 Dispatcher 走既有失败路径而不是无限等待。
"""

from __future__ import annotations

import json
import logging
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from typing import Any

from .errors import RuntimeRequestFailed, RuntimeUnavailable, ValidationError
from .runtime_adapter import RuntimeAdapter

__all__ = [
    "DEFAULT_BASE_URL",
    "OpenMAAdapter",
    "OpenMARuntimeCapabilities",
    "UrllibTransport",
]

DEFAULT_BASE_URL = "http://localhost:8787"

logger = logging.getLogger(__name__)

# CFAP-03 §5.4 能力集合（固定 10 个字段）
CAPABILITY_FIELDS: tuple[str, ...] = (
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

# 取消能力是否经过真实 OpenMA 验证（P2 真库演练后确定，未验前保持 False）。
# 2026-12-30 真库演练：向运行中的 session 发 user.interrupt → 200 且记录
# user.interrupt 事件；随后 span.model_request_end（0 tokens）→ session.status_idle，
# 运行中的 turn 被实际中止（session_o-vyiSLvPvI7XaYlxlGQL）。故设为 True。
# 注意：OpenMA 没有独立的 "cancelled" session 状态，取消后仍为 idle + end_turn，
# 需要靠 user.interrupt 事件识别（见 `_derive_result`）。
_EXECUTION_CANCEL_VERIFIED = True

# OpenMA session 生命周期状态（源码 contracts/sessions.ts）
_SESSION_RUNNING_STATUSES = frozenset({"running", "rescheduling"})

# 事件默认页大小（OpenMA 默认 20，这里放大到 50 以便一次拿到收尾事件）
_DEFAULT_EVENT_PAGE_SIZE = 50
# 会话列表页大小（OpenMA /v1/sessions 单页上限 100）
_DEFAULT_SESSION_PAGE_SIZE = 100
# 分页扫描上限（防止无限循环；命中上限视为「无法确认」而不是「确认不存在」）
MAX_SESSION_PAGES = 50
MAX_EVENT_PAGES = 50


class OpenMARuntimeCapabilities:
    """CFAP-03 §5.4 能力集合的字段名集合（供调用方/测试引用）。"""

    fields = CAPABILITY_FIELDS

    def __init__(self, **overrides: Any):
        values: dict[str, Any] = {
            "session_create": True,
            "execution_submit": True,
            "execution_cancel": _EXECUTION_CANCEL_VERIFIED,
            "execution_query": True,
            "event_stream": True,
            "event_polling": True,
            "usage_reporting": True,
            "execution_resume": False,
            "workspace_persistence": None,
            "sandbox_support": True,
        }
        values.update(overrides)
        for key, value in values.items():
            setattr(self, key, value)

    def as_dict(self) -> dict:
        return {name: getattr(self, name) for name in CAPABILITY_FIELDS}


# ---------------------------------------------------------------------------
# Transport
# ---------------------------------------------------------------------------


def _decode_body(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return raw.decode("utf-8", errors="replace")


_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def _open_url(request: urllib.request.Request, *, timeout: float):
    """打开 HTTP 请求；本机回环地址绕开 HTTP_PROXY（本机服务不应走代理）。"""
    host = urllib.parse.urlparse(request.full_url).hostname or ""
    if host.lower() in _LOOPBACK_HOSTS:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        return opener.open(request, timeout=timeout)
    return urllib.request.urlopen(request, timeout=timeout)


class UrllibTransport:
    """默认 HTTP transport（标准库 urllib.request，本环境无 requests）。

    `request()` 返回 `(status_code, decoded_json_or_text)`；只有网络层错误
    （连接失败 / 超时）抛 `RuntimeUnavailable`，HTTP 状态码原样返回给适配器判定。
    """

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: Any = None,
        timeout: float = 30.0,
    ) -> tuple[int, Any]:
        data = None
        request_headers = dict(headers or {})
        if json_body is not None:
            data = json.dumps(json_body).encode("utf-8")
            request_headers.setdefault("Content-Type", "application/json")
        request_headers.setdefault("Accept", "application/json")
        req = urllib.request.Request(url, data=data, headers=request_headers, method=method)
        try:
            with _open_url(req, timeout=timeout) as response:
                return int(response.status), _decode_body(response.read())
        except urllib.error.HTTPError as exc:  # 4xx / 5xx
            body = None
            try:
                body = _decode_body(exc.read())
            except Exception:  # noqa: BLE001 - 读取错误体失败不覆盖 HTTP 错误本身
                body = None
            return int(exc.code), body
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RuntimeUnavailable(f"OpenMA 请求失败: {method} {url}: {exc}") from exc


# ---------------------------------------------------------------------------
# OpenMAAdapter
# ---------------------------------------------------------------------------


class OpenMAAdapter(RuntimeAdapter):
    """OpenMA 真 Runtime 适配器（CFAP-03 §5.3）。"""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        timeout_s: float = 30.0,
        default_agent_id: str | None = None,
        default_environment_id: str | None = None,
        transport: Any | None = None,
    ):
        if not isinstance(base_url, str) or not base_url.strip():
            raise ValidationError("base_url 必须是非空字符串")
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or timeout_s <= 0:
            raise ValidationError(f"timeout_s 必须是正数: {timeout_s!r}")
        self.base_url = base_url.strip().rstrip("/")
        self.timeout_s = float(timeout_s)
        self.default_agent_id = default_agent_id
        self.default_environment_id = default_environment_id
        self._transport = transport if transport is not None else UrllibTransport()
        # execution_id -> runtime_session_id（create_session 结果缓存，避免重复建 session）
        self._sessions_by_execution: dict[str, str] = {}
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ 内部工具
    def _transport_request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> tuple[int, Any]:
        timeout_s = self.timeout_s if timeout is None else timeout
        try:
            result = self._transport.request(
                method, url, headers=headers, json_body=json_body, timeout=timeout_s
            )
        except RuntimeUnavailable:
            raise
        except (OSError, TimeoutError) as exc:
            raise RuntimeUnavailable(f"OpenMA 请求失败: {method} {url}: {exc}") from exc
        except Exception as exc:  # transport 内部异常统一转换
            raise RuntimeUnavailable(f"OpenMA 请求失败: {method} {url}: {exc}") from exc
        if isinstance(result, tuple) and len(result) == 2:
            status, payload = result
        else:
            raise RuntimeRequestFailed(
                f"OpenMA transport 返回了非法结果: {result!r}", details=result
            )
        if isinstance(status, bool) or not isinstance(status, int):
            raise RuntimeRequestFailed(
                f"OpenMA transport 返回了非法 HTTP 状态: {status!r}", details=payload
            )
        return status, payload

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        query: Mapping[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Any:
        url = f"{self.base_url}{path}"
        if query:
            filtered = {k: v for k, v in query.items() if v is not None}
            if filtered:
                url = f"{url}?{urllib.parse.urlencode(filtered)}"
        status, payload = self._transport_request(
            method, url, headers=headers, json_body=body, timeout=timeout
        )
        if status >= 400:
            raise RuntimeRequestFailed(
                f"OpenMA {method} {path} 返回 HTTP {status}: {_brief(payload)}",
                status_code=status,
                details=payload,
            )
        return payload

    @staticmethod
    def _session_path(session_id: str, suffix: str = "") -> str:
        quoted = urllib.parse.quote(str(session_id), safe="")
        return f"/v1/sessions/{quoted}{suffix}"

    @staticmethod
    def _require_mapping(request: Any, method: str) -> Mapping[str, Any]:
        if not isinstance(request, Mapping):
            raise ValidationError(f"{method} request 必须是 mapping: {request!r}")
        return request

    def _remember_session(self, execution_id: Any, session_id: str) -> None:
        if execution_id is None:
            return
        with self._lock:
            self._sessions_by_execution[str(execution_id)] = session_id

    def _recall_session(self, execution_id: Any) -> str | None:
        if execution_id is None:
            return None
        with self._lock:
            return self._sessions_by_execution.get(str(execution_id))

    def _resolve_targets(self, request: Mapping[str, Any]) -> tuple[str, str]:
        """解析 OpenMA agent / environment 目标；缺哪个就在错误里写清楚。"""
        config = request.get("execution_config") or {}
        if not isinstance(config, Mapping):
            raise ValidationError("execution_config 必须是 JSON 对象（mapping）")
        agent_id = (
            config.get("openma_agent")
            or request.get("openma_agent")
            or self.default_agent_id
        )
        environment_id = (
            config.get("environment_id")
            or request.get("environment_id")
            or self.default_environment_id
        )
        if not isinstance(agent_id, str) or not agent_id.strip():
            raise ValidationError(
                "缺少 OpenMA agent：execution_config.openma_agent 未设置且未提供 default_agent_id"
            )
        if not isinstance(environment_id, str) or not environment_id.strip():
            raise ValidationError(
                "缺少 OpenMA environment：execution_config.environment_id 未设置且"
                "未提供 default_environment_id"
            )
        return agent_id.strip(), environment_id.strip()

    def _find_session_by_execution(self, execution_id: str) -> dict | None:
        """按 metadata.cfap_execution_id 在已有 session 里找（幂等复用）。

        M-11：沿 OpenMA 的 `next_page` 游标分页直到翻完，确保返回 None 真的等于
        「找过了没有」。翻到 `MAX_SESSION_PAGES` 仍未扫完时抛 `RuntimeUnavailable`
        （无法确认），由调用方保持可对账状态而不是误判为不存在。
        """
        page = None
        for _ in range(MAX_SESSION_PAGES):
            query: dict[str, Any] = {
                "limit": _DEFAULT_SESSION_PAGE_SIZE,
                "include_archived": "true",
                "order": "desc",
            }
            if page is not None:
                query["page"] = page
            payload = self._request("GET", "/v1/sessions", query=query)
            data = payload.get("data") if isinstance(payload, Mapping) else None
            if not isinstance(data, list):
                raise RuntimeRequestFailed(
                    f"OpenMA 查询 session 列表返回非数组: {_brief(payload)}",
                    details=payload,
                )
            for session in data:
                if not isinstance(session, Mapping):
                    continue
                metadata = session.get("metadata") or {}
                if not isinstance(metadata, Mapping):
                    continue
                if str(metadata.get("cfap_execution_id")) == str(execution_id):
                    return dict(session)
            next_page = _next_page_token(payload, page)
            if next_page is None:
                return None
            page = next_page
        raise RuntimeUnavailable(
            f"OpenMA session 分页超过上限 {MAX_SESSION_PAGES} 页，无法确认 execution {execution_id} 是否存在"
        )

    # ------------------------------------------------------------------ RuntimeAdapter：健康检查
    def health_check(self) -> bool:
        try:
            payload = self._request("GET", "/health", timeout=min(self.timeout_s, 10.0))
        except Exception as exc:  # noqa: BLE001 - 接口约定：任何失败都返回 False
            logger.warning("OpenMA 健康检查失败: base_url=%s error=%s", self.base_url, exc)
            return False
        if not isinstance(payload, Mapping):
            logger.warning("OpenMA 健康检查返回非对象: base_url=%s", self.base_url)
            return False
        ok = str(payload.get("status", "")).strip().lower() == "ok"
        if not ok:
            logger.warning(
                "OpenMA 健康检查状态异常: base_url=%s status=%s",
                self.base_url,
                payload.get("status"),
            )
        return ok

    # ------------------------------------------------------------------ RuntimeAdapter：Session
    def create_session(self, request) -> dict:
        """创建（或复用）OpenMA Session。

        幂等：metadata 写入 {"cfap_execution_id", "cfap_task_id"}，先按
        metadata.cfap_execution_id 查已有 session，找到就复用（防「已接受但响应丢失」）。
        """
        req = self._require_mapping(request, "create_session")
        execution_id = req.get("execution_id")
        if execution_id is None or str(execution_id).strip() == "":
            raise ValidationError("create_session request 缺少 execution_id")
        task_id = req.get("task_id")
        agent_id, environment_id = self._resolve_targets(req)

        existing = self._find_session_by_execution(str(execution_id))
        if existing is not None and existing.get("id"):
            session_id = str(existing["id"])
            self._remember_session(execution_id, session_id)
            logger.info(
                "复用已有 OpenMA session: execution_id=%s session_id=%s",
                execution_id,
                session_id,
            )
            return {
                "runtime_session_id": session_id,
                "runtime_execution_id": session_id,
                "status": existing.get("status"),
                "idempotent_replay": True,
                "session": existing,
            }

        metadata = {"cfap_execution_id": str(execution_id)}
        if task_id is not None:
            metadata["cfap_task_id"] = str(task_id)
        body: dict[str, Any] = {
            "agent": agent_id,
            "environment_id": environment_id,
            "metadata": metadata,
        }
        title = req.get("title")
        if isinstance(title, str) and title.strip():
            body["title"] = title

        payload = self._request("POST", "/v1/sessions", body=body)
        if not isinstance(payload, Mapping) or not payload.get("id"):
            raise RuntimeRequestFailed(
                f"OpenMA 创建 session 返回缺少 id: {_brief(payload)}", details=payload
            )
        session_id = str(payload["id"])
        self._remember_session(execution_id, session_id)
        logger.info(
            "创建 OpenMA session: execution_id=%s session_id=%s agent=%s environment_id=%s",
            execution_id,
            session_id,
            agent_id,
            environment_id,
        )
        return {
            "runtime_session_id": session_id,
            "runtime_execution_id": session_id,
            "status": payload.get("status"),
            "idempotent_replay": False,
            "session": dict(payload),
        }

    def get_session(self, runtime_session_id) -> dict:
        if not isinstance(runtime_session_id, str) or not runtime_session_id.strip():
            raise ValidationError("runtime_session_id 必须是非空字符串")
        session_id = runtime_session_id.strip()
        try:
            payload = self._request("GET", self._session_path(session_id))
        except RuntimeRequestFailed as exc:
            if exc.status_code == 404:
                return {
                    "runtime_session_id": session_id,
                    "status": "not_found",
                    "error": f"runtime session not found: {session_id}",
                }
            raise
        if not isinstance(payload, Mapping):
            raise RuntimeRequestFailed(
                f"OpenMA 查询 session 返回非对象: {_brief(payload)}", details=payload
            )
        result = dict(payload)
        result["runtime_session_id"] = session_id
        return result

    def find_execution(self, request) -> dict | None:
        """按 `metadata.cfap_execution_id` 查找已提交的运行时执行（响应丢失对账）。

        - 先查内部缓存，再分页查 `GET /v1/sessions`（按 metadata.cfap_execution_id）。
        - 分页扫描事件流（新->旧）确认 `user.message`（turn 已提交）；翻完仍无
          `user.message` 且 session 非 running/rescheduling 时返回 None，让
          Dispatcher 用同一个 Execution 重试 `start_execution`。
        - 查询失败 / 分页超过上限时向上抛 `RuntimeUnavailable` /
          `RuntimeRequestFailed`（不可确认 ≠ 不存在），由 Dispatcher 保持可对账
          状态而不是重复提交。
        """
        req = self._require_mapping(request, "find_execution")
        execution_id = req.get("execution_id")
        if execution_id is None or str(execution_id).strip() == "":
            return None
        session_id = self._recall_session(execution_id)
        session_status: str | None = None
        if session_id is None:
            existing = self._find_session_by_execution(str(execution_id))
            if not isinstance(existing, Mapping) or not existing.get("id"):
                return None
            session_id = str(existing["id"])
            session_status = str(existing.get("status") or "").strip().lower()
            self._remember_session(execution_id, session_id)
        try:
            has_turn = self._session_has_user_message(session_id)
        except RuntimeRequestFailed as exc:
            if exc.status_code == 404:
                return None
            raise
        # H-16：事件流里没有 user.message 时，若 session 正在运行也说明 turn 已提交；
        # 只有「翻完所有页仍无 user.message 且 session 非运行态」才确认未提交。
        if not has_turn and session_status not in _SESSION_RUNNING_STATUSES:
            return None
        return {
            "runtime_execution_id": session_id,
            "runtime_session_id": session_id,
            "status": "submitted",
            "idempotent_replay": True,
        }

    def _session_has_user_message(self, session_id: str) -> bool:
        """H-16：分页扫描事件（新->旧）确认是否存在 user.message。

        `user.message` 是 session 最老的事件之一，只取最新一页会漏判。按
        `next_page` 游标一直翻到旧页；命中 `MAX_EVENT_PAGES` 仍未找到时抛
        `RuntimeUnavailable`（无法确认，不能回答「不存在」）。
        """
        page = None
        for _ in range(MAX_EVENT_PAGES):
            query: dict[str, Any] = {
                "limit": _DEFAULT_EVENT_PAGE_SIZE,
                "order": "desc",
                "types[]": "user.message",
            }
            if page is not None:
                query["page"] = page
            payload = self._request(
                "GET", self._session_path(session_id, "/events"), query=query
            )
            data = payload.get("data") if isinstance(payload, Mapping) else None
            if not isinstance(data, list):
                raise RuntimeRequestFailed(
                    f"OpenMA 查询事件返回非数组: {_brief(payload)}", details=payload
                )
            if any(
                isinstance(event, Mapping) and event.get("type") == "user.message"
                for event in data
            ):
                return True
            next_page = _next_page_token(payload, page)
            if next_page is None:
                return False
            page = next_page
        raise RuntimeUnavailable(
            f"OpenMA 事件分页超过上限 {MAX_EVENT_PAGES} 页，无法确认 session {session_id} 是否已提交 turn"
        )

    # ------------------------------------------------------------------ RuntimeAdapter：执行（= session turn）
    def start_execution(self, request) -> dict:
        """向 session 发 `user.message`（= 提交一次执行）。

        - runtime_execution_id 直接用 session id（一 execution 一 session）。
        - session 来源：request.runtime_session_id / request.runtime_execution_id /
          内部缓存 / 现场 create_session（含 metadata 幂等复用）。
        - 带 `Idempotency-Key: request["idempotency_key"]`，OpenMA 对相同键 + 相同
          输入重复提交会返回原事件而不重复派发（源码 session-events/application.ts）。
        """
        req = self._require_mapping(request, "start_execution")
        execution_id = req.get("execution_id")
        session_id = None
        for key in ("runtime_session_id", "runtime_execution_id"):
            candidate = req.get(key)
            if isinstance(candidate, str) and candidate.strip():
                session_id = candidate.strip()
                break
        if session_id is None:
            session_id = self._recall_session(execution_id)
        if session_id is None:
            created = self.create_session(req)
            session_id = str(created["runtime_session_id"])
        elif execution_id is not None:
            self._remember_session(execution_id, session_id)

        text = _build_message_text(req)
        headers: dict[str, str] = {}
        idempotency_key = req.get("idempotency_key")
        if isinstance(idempotency_key, str) and idempotency_key.strip():
            headers["Idempotency-Key"] = idempotency_key.strip()
        body = {
            "events": [
                {
                    "type": "user.message",
                    "content": [{"type": "text", "text": text}],
                }
            ]
        }
        payload = self._request(
            "POST",
            self._session_path(session_id, "/events"),
            body=body,
            headers=headers or None,
        )
        events = payload.get("data") if isinstance(payload, Mapping) else None
        logger.info(
            "提交 OpenMA 执行: execution_id=%s session_id=%s event_count=%s",
            execution_id,
            session_id,
            len(events) if isinstance(events, list) else 0,
        )
        return {
            "runtime_execution_id": session_id,
            "runtime_session_id": session_id,
            "status": "submitted",
            "idempotency_key": idempotency_key if headers else None,
            "event_count": len(events) if isinstance(events, list) else 0,
            "response": payload,
        }

    def _fetch_events_desc(self, session_id: str, *, limit: int = _DEFAULT_EVENT_PAGE_SIZE) -> list:
        payload = self._request(
            "GET",
            self._session_path(session_id, "/events"),
            query={"limit": limit, "order": "desc"},
        )
        data = payload.get("data") if isinstance(payload, Mapping) else None
        if not isinstance(data, list):
            raise RuntimeRequestFailed(
                f"OpenMA 查询事件返回非数组: {_brief(payload)}", details=payload
            )
        return [event for event in data if isinstance(event, Mapping)]

    def get_execution(self, runtime_execution_id) -> dict:
        """推导一次执行的结果（session 状态 + 最新事件）。"""
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id.strip():
            raise ValidationError("runtime_execution_id 必须是非空字符串")
        session_id = runtime_execution_id.strip()
        try:
            payload = self._request("GET", self._session_path(session_id))
        except RuntimeRequestFailed as exc:
            if exc.status_code == 404:
                return {
                    "runtime_execution_id": session_id,
                    "runtime_session_id": session_id,
                    "status": "failed",
                    "output": None,
                    "error": f"runtime session not found: {session_id}",
                    "error_code": "OPENMA_SESSION_NOT_FOUND",
                }
            raise
        if not isinstance(payload, Mapping):
            raise RuntimeRequestFailed(
                f"OpenMA 查询 session 返回非对象: {_brief(payload)}", details=payload
            )
        events = self._fetch_events_desc(session_id)
        return self._derive_result(session_id, payload, events)

    def _derive_result(self, session_id: str, session: Mapping[str, Any], events: list) -> dict:
        session_status = str(session.get("status") or "").strip().lower()
        base: dict[str, Any] = {
            "runtime_execution_id": session_id,
            "runtime_session_id": session_id,
            "session_status": session.get("status"),
            "usage": session.get("usage"),
        }

        if session_status in _SESSION_RUNNING_STATUSES:
            return {
                **base,
                "status": "running",
                "output": None,
                "error": None,
                "error_code": None,
            }

        if session_status == "terminated":
            interrupted = next(
                (event for event in events if event.get("type") == "user.interrupt"), None
            )
            if interrupted is not None:
                return {
                    **base,
                    "status": "cancelled",
                    "output": None,
                    "error": "OpenMA session terminated after user.interrupt",
                    "error_code": "OPENMA_INTERRUPTED",
                }
            return {
                **base,
                "status": "failed",
                "output": None,
                "error": "OpenMA session terminated",
                "error_code": "OPENMA_SESSION_TERMINATED",
            }

        # events 为倒序（最新在前）。
        # M-5：复用 session 时上一 turn 的 idle / agent.message 仍在事件流里，
        # 必须用「最新 user.message 之后」的事件判定本 turn 结果，否则在 POST 200
        # 后、OpenMA 还没翻 running 的窗口会读到旧 idle 误判 completed。
        # 事件流里没有 user.message 时无法关联 turn，保持原行为（全部事件）。
        last_user_message = _first_event(events, "user.message")
        turn_start = (
            _event_index(events, last_user_message) if last_user_message is not None else -1
        )
        turn_events = events[:turn_start] if turn_start >= 0 else events
        last_idle = _first_event(turn_events, "session.status_idle")
        last_error = _first_event(events, "session.error")
        exhausted_error = None
        if last_error is not None:
            retry_status = (last_error.get("error") or {}).get("retry_status") or {}
            if str(retry_status.get("type") or "").strip().lower() == "exhausted":
                exhausted_error = last_error
        if exhausted_error is not None and _is_newer(events, exhausted_error, last_idle):
            return _failed(
                base,
                "OPENMA_SESSION_ERROR",
                _error_message(exhausted_error, "OpenMA session error (retries exhausted)"),
                session_id,
                event=exhausted_error,
            )

        if session_status == "idle":
            if last_idle is not None:
                stop_reason = last_idle.get("stop_reason") or {}
                stop_type = str(stop_reason.get("type") or "").strip().lower()
                if stop_type == "end_turn":
                    message_event = next(
                        (
                            event
                            for event in turn_events
                            if event.get("type") == "agent.message" and _message_text(event)
                        ),
                        None,
                    )
                    # 真库实测：user.interrupt 会中止正在进行的 turn，OpenMA 随后仍发
                    # session.status_idle(stop_reason=end_turn) 且不产生 agent.message。
                    # 因此「最新的 user.interrupt 晚于最后一条 agent.message（或根本没有
                    # agent.message）」判定为 cancelled，而不是 completed。
                    interrupt_event = _first_event(turn_events, "user.interrupt")
                    if interrupt_event is not None and (
                        message_event is None
                        or _event_index(turn_events, interrupt_event)
                        < _event_index(turn_events, message_event)
                    ):
                        return {
                            **base,
                            "status": "cancelled",
                            "output": None,
                            "error": "OpenMA session turn interrupted by user.interrupt",
                            "error_code": "OPENMA_INTERRUPTED",
                        }
                    output = None
                    if message_event is not None:
                        output = {
                            "text": _message_text(message_event),
                            "content": message_event.get("content"),
                            "message_event_id": message_event.get("id"),
                            "runtime_session_id": session_id,
                        }
                    return {
                        **base,
                        "status": "completed",
                        "output": output,
                        "error": None,
                        "error_code": None,
                    }
                if stop_type == "retries_exhausted":
                    return _failed(
                        base,
                        "OPENMA_SESSION_ERROR",
                        _error_message(
                            last_error if last_error is not None else last_idle,
                            "OpenMA session stopped: retries_exhausted",
                        ),
                        session_id,
                        event=last_error or last_idle,
                    )
                if stop_type == "budget_reached":
                    return _failed(
                        base,
                        "OPENMA_BUDGET_REACHED",
                        "OpenMA session stopped: budget_reached",
                        session_id,
                        event=last_idle,
                    )
                return _failed(
                    base,
                    f"OPENMA_STOP_REASON_{(stop_type or 'unknown').upper()}"[:64],
                    f"OpenMA session stopped with stop_reason={stop_type or 'unknown'}",
                    session_id,
                    event=last_idle,
                )
            # idle 但没有任何收尾事件（例如刚建好还没发消息）：仍在等待
            return {
                **base,
                "status": "running",
                "output": None,
                "error": None,
                "error_code": None,
            }

        # 未知 / 空 session 状态：保守视为仍在运行，由 Dispatcher 超时兜底
        return {
            **base,
            "status": "running",
            "output": None,
            "error": None,
            "error_code": None,
        }

    def cancel_execution(self, runtime_execution_id) -> dict:
        """请求取消：发 `user.interrupt` 事件（失败返回错误 dict，不抛异常）。"""
        session_id = str(runtime_execution_id or "").strip()
        if not session_id:
            return {
                "runtime_execution_id": runtime_execution_id,
                "status": "failed",
                "error": "runtime_execution_id 为空",
                "error_code": "OPENMA_CANCEL_FAILED",
            }
        try:
            payload = self._request(
                "POST",
                self._session_path(session_id, "/events"),
                body={"events": [{"type": "user.interrupt"}]},
            )
        except Exception as exc:  # noqa: BLE001 - 接口约定：失败返回错误 dict
            return {
                "runtime_execution_id": session_id,
                "status": "failed",
                "error": f"OpenMA cancel 失败: {exc}",
                "error_code": "OPENMA_CANCEL_FAILED",
                "details": getattr(exc, "details", None),
            }
        return {
            "runtime_execution_id": session_id,
            "runtime_session_id": session_id,
            "status": "cancel_requested",
            "interrupt_accepted": True,
            "response": payload,
        }

    # ------------------------------------------------------------------ 可选能力
    def list_events_page(self, runtime_execution_id, cursor=None) -> dict:
        """拉取一页 session 事件并返回 `{events, next_cursor}`。

        M-12：把 OpenMA 的 `next_page` 游标透出给调用方（EventWorker 循环翻页），
        避免只拿第一页 100 条却报告全量成功。
        """
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id.strip():
            raise ValidationError("runtime_execution_id 必须是非空字符串")
        session_id = runtime_execution_id.strip()
        payload = self._request(
            "GET",
            self._session_path(session_id, "/events"),
            query={
                "limit": _DEFAULT_EVENT_PAGE_SIZE * 2,
                "page": cursor if isinstance(cursor, str) and cursor else None,
            },
        )
        data = payload.get("data") if isinstance(payload, Mapping) else None
        if not isinstance(data, list):
            raise RuntimeRequestFailed(
                f"OpenMA 查询事件返回非数组: {_brief(payload)}", details=payload
            )
        next_cursor = payload.get("next_page") if isinstance(payload, Mapping) else None
        if not isinstance(next_cursor, str) or not next_cursor:
            next_cursor = None
        return {"events": list(data), "next_cursor": next_cursor}

    def list_events(self, runtime_execution_id, cursor=None) -> list:
        """拉取 session 事件（原始 dict 列表）。`cursor` 对应 OpenMA `page` 参数。"""
        return self.list_events_page(runtime_execution_id, cursor=cursor)["events"]

    def get_usage(self, runtime_execution_id) -> dict:
        """读取用量：优先 session.usage 字段，缺失时回退到 session.usage 事件。"""
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id.strip():
            raise ValidationError("runtime_execution_id 必须是非空字符串")
        session_id = runtime_execution_id.strip()
        input_tokens = 0
        output_tokens = 0
        cached_input_tokens = 0
        source = "unknown"
        session = self.get_session(session_id)
        # M-4：session 已不存在（404 -> status=not_found）时按基类约定返回
        # 零 / unknown 用量，而不是继续拉事件并抛 RuntimeRequestFailed。
        if not isinstance(session, Mapping) or session.get("status") == "not_found":
            return {
                "runtime_execution_id": session_id,
                "input_tokens": 0,
                "output_tokens": 0,
                "cached_input_tokens": 0,
                "usage_source": "unknown",
            }
        usage = session.get("usage")
        if isinstance(usage, Mapping) and (
            "input_tokens" in usage or "output_tokens" in usage
        ):
            input_tokens = _as_int(usage.get("input_tokens"))
            output_tokens = _as_int(usage.get("output_tokens"))
            cached_input_tokens = _as_int(usage.get("cached_input_tokens"))
            source = "runtime_reported"
        else:
            try:
                events = self._fetch_events_desc(session_id)
            except RuntimeRequestFailed as exc:
                # 事件接口 404（session 刚被清理）：同样降级为 unknown 用量
                if exc.status_code != 404:
                    raise
                events = []
            usage_event = _first_event(events, "session.usage")
            event_usage = (
                (usage_event or {}).get("usage")
                if isinstance(usage_event, Mapping)
                else None
            )
            if isinstance(event_usage, Mapping):
                input_tokens = _as_int(event_usage.get("input_tokens"))
                output_tokens = _as_int(event_usage.get("output_tokens"))
                cached_input_tokens = _as_int(event_usage.get("cached_input_tokens"))
                source = "runtime_reported"
        return {
            "runtime_execution_id": session_id,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cached_input_tokens": cached_input_tokens,
            "usage_source": source,
        }

    # ------------------------------------------------------------------ 能力探测
    def capabilities(self) -> dict:
        """CFAP-03 §5.4 能力集合（10 个固定字段）。

        取值依据（全部来自 P0 实测 / P2 真库演练，未验证的一律 False/None）：
        - session_create / execution_submit / execution_query：P0 实测通
        - event_polling / event_stream：P0 实测 GET events + SSE 均可用
        - usage_reporting：P0 实测 session.usage（tokens 可读）
        - execution_resume：False（P0：lease 丢失后整 turn 重跑，非断点续）
        - workspace_persistence：None（P0 未测文件工具/工作区保留）
        - sandbox_support：True（P0 实测 opensandbox + docker 路线）
        - execution_cancel：见 `_EXECUTION_CANCEL_VERIFIED`（真库演练后才为 True）
        """
        return OpenMARuntimeCapabilities().as_dict()


# ---------------------------------------------------------------------------
# 模块级小工具
# ---------------------------------------------------------------------------


def _next_page_token(payload: Any, current_page: Any) -> str | None:
    """取下一页游标：优先 OpenMA `next_page`；兼容 `next_cursor` 与 `has_more`。"""
    if not isinstance(payload, Mapping):
        return None
    token = payload.get("next_page") or payload.get("next_cursor")
    if isinstance(token, str) and token:
        return token
    if payload.get("has_more") is True:
        try:
            current = int(current_page) if isinstance(current_page, str) and current_page.isdigit() else 1
        except (TypeError, ValueError):
            current = 1
        return str(current + 1)
    return None


def _brief(payload: Any, *, limit: int = 300) -> str:
    try:
        text = json.dumps(payload, ensure_ascii=False)
    except (TypeError, ValueError):
        text = repr(payload)
    return text if len(text) <= limit else f"{text[:limit]}..."


def _build_message_text(request: Mapping[str, Any]) -> str:
    """把 task 的 title / description 拼成一条 user.message 文本。"""
    parts: list[str] = []
    for key in ("title", "description"):
        value = request.get(key)
        if isinstance(value, str) and value.strip():
            parts.append(value.strip())
    if not parts:
        fallback = request.get("task_code") or request.get("execution_id") or "CFAP task"
        parts.append(str(fallback))
    return "\n".join(parts)


def _message_text(event: Mapping[str, Any]) -> str:
    content = event.get("content")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    chunks: list[str] = []
    for block in content:
        if isinstance(block, Mapping):
            text = block.get("text")
            if isinstance(text, str):
                chunks.append(text)
        elif isinstance(block, str):
            chunks.append(block)
    return "".join(chunks)


def _first_event(events: list, event_type: str) -> Mapping[str, Any] | None:
    for event in events:
        if isinstance(event, Mapping) and event.get("type") == event_type:
            return event
    return None


def _event_index(events: list, event: Mapping[str, Any]) -> int:
    """事件在倒序列表里的位置（越小越新）；找不到返回一个很大的值。"""
    for index, candidate in enumerate(events):
        if candidate is event:
            return index
    return len(events) + 1


def _is_newer(
    events: list,
    error_event: Mapping[str, Any],
    other_event: Mapping[str, Any] | None,
) -> bool:
    """判断 error_event 是否比 other_event 更新（events 为倒序列表）。"""
    if other_event is None:
        return True
    return _event_index(events, error_event) < _event_index(events, other_event)


def _error_message(event: Mapping[str, Any] | None, default: str) -> str:
    if isinstance(event, Mapping):
        error = event.get("error")
        if isinstance(error, Mapping):
            message = error.get("message")
            if isinstance(message, str) and message.strip():
                error_type = error.get("type")
                if isinstance(error_type, str) and error_type.strip():
                    return f"{error_type}: {message.strip()}"[:2000]
                return message.strip()[:2000]
    return default


def _failed(
    base: Mapping[str, Any],
    error_code: str,
    error_message: str,
    session_id: str,
    *,
    event: Mapping[str, Any] | None = None,
) -> dict:
    result = {
        **base,
        "runtime_execution_id": session_id,
        "status": "failed",
        "output": None,
        "error": error_message,
        "error_code": error_code,
    }
    if event is not None and event.get("id") is not None:
        result["error_event_id"] = event.get("id")
    return result


def _as_int(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0
