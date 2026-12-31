"""EventWorker —— OpenMA 事件接收/持久化/映射/状态同步（CFAP-03 §6）。

核心流程（CFAP-02 §6.3 持久化后处理）：

    接收事件 -> validate_event -> 写入 execution_events（(execution_id, runtime_event_id) 去重）
             -> process_event 消费 -> 按 processed 标记幂等 -> 更新 Execution / Task

约束（CFAP-03 §6.4）：

- **重复事件**：依赖 `execution_events (execution_id, runtime_event_id)` 唯一约束；
  `runtime_event_id` 取 OpenMA 事件的 `id`，缺失时按 `type + sequence/processed_at`
  稳定生成（最后兜底为规范化 payload 的 sha256）。
- **乱序/迟到**：已进入终态（completed/failed/cancelled）的 Execution 不会被迟到事件
  改回去（ExecutionManager 终态守卫 + 本模块的终态/新旧判定）。事件新旧依据：
  OpenMA `processed_at`（ISO 时间）优先，其次 `sequence_no`，最后本地 `received_at`。
- **处理失败**：保留原始 payload 与 `processed=FALSE`，`process_event` 返回失败 dict
  不崩溃；`retry_failed_event` 再处理一次。
- **幂等**：事件消费与状态/用量写入在同一事务（savepoint）内，最后才标记 `processed`；
  同一 event_id 重复处理直接 `already_processed`，不会重复落 usage / 重复改状态。
- **状态更新**：一律经 ExecutionManager（`update_execution_status` /
  `record_execution_result` / `record_execution_error` / `cancel_execution`）与
  TaskManager；不直接 UPDATE executions.status。

模型用量选 `span.model_request_end` 为**唯一来源**：`model_usages` 一行对应一次模型请求
（`model_usage` 字段）；`session.usage` 是会话累计快照（一个 turn 内多次出现），只落
`execution_events` 不落 `model_usages`，避免重复计量。用量去重键：
`execution_id + runtime_event_id`（事件层唯一约束）+ `provider_request_id=runtime_event_id`
的预检查（同一事件重复处理不会插入第二行）。
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from . import db
from .approval_manager import ApprovalManager
from .cost_manager import CostManager
from .errors import (
    ExecutionClosed,
    InvalidTransition,
    LeaseLost,
    NotFoundError,
    ValidationError,
)
from .execution_manager import ExecutionManager
from .models import ExecutionEvent, jsonable
from .repo import agent_sessions as agent_sessions_repo
from .repo import as_uuid
from .repo import cost as cost_repo
from .repo import events as events_repo
from .repo import executions as executions_repo
from .repo import tasks as tasks_repo
from .state_machine import EXECUTION_FINAL_STATUSES
from .task_manager import TaskManager

__all__ = ["EventWorker"]

logger = logging.getLogger(__name__)

# OpenMA 原始事件 type -> execution_events.event_type（CFAP 语义名；未知类型保留原文）
_EVENT_TYPE_MAP: dict[str, str] = {
    "user.message": "user_message",
    "session.status_running": "session_running",
    "agent.tool_use": "tool_called",
    "user.tool_result": "tool_completed",
    "agent.tool_result": "tool_completed",
    "span.model_request_start": "model_called",
    "span.model_request_end": "model_completed",
    "agent.message": "agent_message",
    "session.usage": "session_usage",
    "session.status_idle": "session_idle",
    "session.error": "session_error",
    "user.interrupt": "user_interrupt",
}

# 只记录、不直接驱动 Execution 状态的事件
_RECORD_ONLY_TYPES: frozenset[str] = frozenset(
    {
        "user.message",
        "session.status_running",
        "agent.tool_use",
        "user.tool_result",
        "agent.tool_result",
        "span.model_request_start",
        "agent.message",
        "user.interrupt",
    }
)

_MAX_EVENT_TYPE_LEN = 64
_MAX_RUNTIME_EVENT_ID_LEN = 255
_MAX_ERROR_CODE_LEN = 64
_MAX_ERROR_MESSAGE_LEN = 2000

# M-8：终态/当前 turn 判定只扫描最新的 1000 条事件（而不是最旧的 1000 条）
_HISTORY_SCAN_LIMIT = 1000
# M-12：reconcile_events 分页拉取事件的最大页数（命中上限标记 truncated/partial）
_MAX_EVENT_PAGES = 50
# M-14：瞬时失败事件的重试退避（写入 processed_at 的未来时间，查询时跳过）
FAILURE_RETRY_BACKOFF_S = 30.0
# M-14：确定性失败（重试也不会成功）直接死信（processed=TRUE），让队头通过
_PERMANENT_FAILURE_TYPES = (ValidationError,)


# ---------------------------------------------------------------------------
# 模块级小工具
# ---------------------------------------------------------------------------


def _openma_type_of(payload: Mapping[str, Any] | None, fallback: str = "") -> str:
    """从 payload 取 OpenMA 原始事件 type，缺失时回退到落库 event_type。"""
    if isinstance(payload, Mapping):
        raw = payload.get("type")
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
        for key in ("event_type", "eventType"):
            raw = payload.get(key)
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
    return fallback


def _extract_sequence(event: Mapping[str, Any]) -> int | None:
    for key in ("sequence", "sequence_no", "seq"):
        value = event.get(key)
        if value is None:
            continue
        if isinstance(value, bool):
            continue
        if isinstance(value, int):
            return value
        if isinstance(value, str) and value.strip().lstrip("-").isdigit():
            return int(value.strip())
    return None


def _extract_processed_at(event: Mapping[str, Any]):
    for key in ("processed_at", "processedAt", "timestamp"):
        value = event.get(key)
        if value is not None and value != "":
            return value
    return None


def _parse_datetime(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            dt = datetime.fromtimestamp(float(value), UTC)
        except (OverflowError, OSError, ValueError):
            return None
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _extract_cursor(event: Mapping[str, Any]) -> str | None:
    for key in ("cursor", "event_cursor"):
        value = event.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _as_nonneg_int(value, field_name: str) -> int:
    if value is None:
        return 0
    if isinstance(value, bool):
        raise ValidationError(f"{field_name} 必须是非负整数: {value!r}")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str) and value.strip().isdigit():
        result = int(value.strip())
    else:
        raise ValidationError(f"{field_name} 必须是非负整数: {value!r}")
    if result < 0:
        raise ValidationError(f"{field_name} 必须是非负整数: {value!r}")
    return result


def _message_text(event: Mapping[str, Any]) -> str:
    """取 agent.message 的文本（兼容 content 为字符串 / block list）。"""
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


def _clamp_runtime_event_id(value: str) -> str:
    if len(value) <= _MAX_RUNTIME_EVENT_ID_LEN:
        return value
    digest = hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()[:32]
    prefix_len = _MAX_RUNTIME_EVENT_ID_LEN - len(digest) - 1
    return f"{value[:prefix_len]}:{digest}"


def _canonical_event_digest(event: Mapping[str, Any]) -> str:
    canonical = json.dumps(
        jsonable(dict(event)), sort_keys=True, ensure_ascii=False, default=str
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def _derive_runtime_event_id(event: Mapping[str, Any], position: int | None = None) -> str:
    """生成稳定的 runtime_event_id（去重键）。

    1. 有 `id` 用 `id`（OpenMA 事件 ID）。
    2. 否则 `gen:<type>:seq:<sequence>`。
    3. 否则 `gen:<type>:at:<processed_at>`。
    4. 最后兜底为规范化 payload 的 sha256（同样内容会被稳定去重）。

    M-7：`position` 是 `list_events` 原始数组下标，会随新事件到达而漂移
    （两轮里不同事件撞同一 id、同一事件换新 id），不能作为事件身份，故忽略。
    保留参数仅为兼容旧调用方签名。
    """
    raw_id = event.get("id")
    if isinstance(raw_id, str) and raw_id.strip():
        return _clamp_runtime_event_id(raw_id.strip())
    raw_type = str(event.get("type") or "unknown").strip() or "unknown"
    sequence = _extract_sequence(event)
    if sequence is not None:
        return _clamp_runtime_event_id(f"gen:{raw_type}:seq:{sequence}")
    processed_at = _extract_processed_at(event)
    if processed_at is not None:
        return _clamp_runtime_event_id(f"gen:{raw_type}:at:{processed_at}")
    digest = _canonical_event_digest(event)
    return _clamp_runtime_event_id(f"gen:{raw_type}:sha:{digest}")


def _raw_event_sort_key(event: Mapping[str, Any], position: int):
    """reconcile 入库前对原始事件排序：processed_at 优先，其次 sequence，最后原数组下标。"""
    if not isinstance(event, Mapping):
        return (datetime.min.replace(tzinfo=UTC), -1, position)
    dt = _parse_datetime(_extract_processed_at(event))
    seq = _extract_sequence(event)
    return (
        dt or datetime.min.replace(tzinfo=UTC),
        seq if seq is not None else -1,
        position,
    )


def _event_order_key(event: ExecutionEvent):
    """判断事件新旧的排序键（越小越早）。

    依据顺序：OpenMA `processed_at`（payload） -> 本地 `received_at`；
    同一时间下再按 `sequence_no`、事件 id 稳定排序。
    """
    payload = event.payload if isinstance(event.payload, Mapping) else {}
    dt = _parse_datetime(_extract_processed_at(payload))
    if dt is None:
        received = event.received_at
        if isinstance(received, datetime):
            dt = received if received.tzinfo is not None else received.replace(tzinfo=UTC)
            dt = dt.astimezone(UTC)
    if dt is None:
        dt = datetime.min.replace(tzinfo=UTC)
    seq = event.sequence_no
    if seq is None:
        seq = _extract_sequence(payload)
    return (dt, int(seq) if seq is not None else -1, str(event.id))


def _requires_post_execution_approval(task) -> bool:
    policy = task.approval_policy if isinstance(task.approval_policy, Mapping) else {}
    for key in ("final_acceptance", "post_execution"):
        if key not in policy:
            continue
        value = policy[key]
        if isinstance(value, bool):
            return value
        if isinstance(value, Mapping):
            if value.get("required") or value.get("enabled"):
                return True
        elif isinstance(value, str):
            if value.strip().lower() in {"true", "1", "yes", "required"}:
                return True
        elif value:
            return True
    return False


# ---------------------------------------------------------------------------
# EventWorker
# ---------------------------------------------------------------------------


class EventWorker:
    def __init__(self, conn, *, adapter=None, actor: str = "event_worker"):
        if not isinstance(actor, str) or not actor:
            raise ValidationError("actor 必须是非空字符串")
        if len(actor) > 128:
            raise ValidationError("actor 长度不能超过 128")
        self.conn = conn
        self.adapter = adapter
        self.actor = actor
        self.executions = ExecutionManager(conn)
        self.tasks = TaskManager(conn)

    # ------------------------------------------------------------------ 校验 / 持久化
    def validate_event(self, event) -> None:
        """校验 OpenMA 事件结构；非法抛 ValidationError。未知事件类型是合法的。"""
        if not isinstance(event, Mapping):
            raise ValidationError("事件必须是 mapping（JSON 对象）")
        raw_type = event.get("type")
        if not isinstance(raw_type, str) or not raw_type.strip():
            raise ValidationError("事件缺少非空字符串 type")
        if len(raw_type.strip()) > _MAX_EVENT_TYPE_LEN:
            raise ValidationError(f"事件 type 长度不能超过 {_MAX_EVENT_TYPE_LEN}")
        if "id" in event and event.get("id") is not None:
            event_id = event.get("id")
            if not isinstance(event_id, str) or not event_id.strip():
                raise ValidationError("事件 id 必须是非空字符串")
            if len(event_id) > _MAX_RUNTIME_EVENT_ID_LEN:
                raise ValidationError(
                    f"事件 id 长度不能超过 {_MAX_RUNTIME_EVENT_ID_LEN}"
                )
        seq = event.get("sequence", event.get("sequence_no"))
        if seq is not None and (isinstance(seq, bool) or not isinstance(seq, int)):
            raise ValidationError(f"事件 sequence 必须是整数: {seq!r}")
        for key in ("model_usage", "usage"):
            value = event.get(key)
            if value is not None and not isinstance(value, Mapping):
                raise ValidationError(f"事件 {key} 必须是 JSON 对象（mapping）")
        for key in ("stop_reason", "stopReason", "error"):
            value = event.get(key)
            if value is not None and not isinstance(value, Mapping):
                raise ValidationError(f"事件 {key} 必须是 JSON 对象（mapping）")

    def receive_event(self, execution_id, event, *, processed: bool = False) -> ExecutionEvent | None:
        """接收一条事件：校验 -> 持久化（去重）。重复事件返回 None。"""
        self.validate_event(event)
        return self._persist_internal(execution_id, event, processed=processed)

    def persist_event(self, execution_id, event) -> ExecutionEvent | None:
        """持久化原始事件到 execution_events（未处理状态；重复返回 None）。"""
        self.validate_event(event)
        return self._persist_internal(execution_id, event, processed=False)

    def _persist_internal(
        self,
        execution_id,
        event: Mapping[str, Any],
        *,
        processed: bool = False,
        position: int | None = None,
    ) -> ExecutionEvent | None:
        with db.transaction(self.conn):
            execution = executions_repo.get(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            raw_type = str(event.get("type")).strip()
            event_type = _EVENT_TYPE_MAP.get(raw_type, raw_type)
            if len(event_type) > _MAX_EVENT_TYPE_LEN:
                event_type = event_type[:_MAX_EVENT_TYPE_LEN]
            runtime_event_id = _derive_runtime_event_id(event, position=position)
            sequence_no = _extract_sequence(event)
            return events_repo.append_execution_event(
                self.conn,
                execution_id,
                event_type,
                runtime_event_id,
                payload=dict(event),
                sequence_no=sequence_no,
                event_cursor=_extract_cursor(event),
                processed=processed,
            )

    # ------------------------------------------------------------------ 消费
    def process_event(self, event_id) -> dict:
        """处理单条事件（幂等）。失败返回失败 dict，不抛崩溃（事件行不存在除外）。

        M-13：只有「事件行本身不存在」才抛 `NotFoundError`；`_apply_event` 内部
        抛出的 `NotFoundError`（如 Execution 行缺失）按普通失败处理并返回 dict。

        M-14：DDL 只允许更新 `processed` / `processed_at`：
        - 确定性失败（`ValidationError` 等：重试永远不会成功，如 token 非法）→
          标记 `processed=TRUE` 死信，让队头通过；失败信息在返回 dict 的
          `error` / `error_type` / `dead_lettered=True` 里并写 warning 日志
          （payload 不可改，保持原始事件）。
        - 瞬时失败 → 保持 `processed=FALSE` 可重试，同时把 `processed_at` 设为
          退避后的重试时间（`list_unprocessed_execution_events` 跳过未到期的行）。
        """
        as_uuid(event_id, "event_id")
        event: ExecutionEvent | None = None
        event_missing = False
        try:
            with db.transaction(self.conn):
                event = events_repo.get_execution_event(self.conn, event_id, for_update=True)
                if event is None:
                    event_missing = True
                    raise NotFoundError(f"Execution 事件不存在: {event_id}")
                if event.processed:
                    return self._result(event, status="already_processed", applied=False)
                actions: list[dict] = []
                outcome = self._apply_event(event, actions)
                events_repo.mark_execution_event_processed(self.conn, event.id)
                fresh_execution = executions_repo.get(self.conn, event.execution_id)
                result = self._result(
                    event,
                    status="processed",
                    applied=bool(actions),
                    actions=actions,
                    execution_status=fresh_execution.status if fresh_execution else None,
                )
                result["outcome"] = outcome
                logger.info(
                    "事件已处理: event_id=%s execution_id=%s event_type=%s "
                    "outcome=%s execution_status=%s",
                    event.id,
                    event.execution_id,
                    event.event_type,
                    outcome,
                    fresh_execution.status if fresh_execution else None,
                )
                return result
        except Exception as exc:
            if event_missing:
                raise
            permanent = isinstance(exc, _PERMANENT_FAILURE_TYPES)
            fresh = None
            dead_lettered = False
            retry_at = None
            try:
                with db.transaction(self.conn):
                    fresh = events_repo.get_execution_event(self.conn, event_id)
                    if fresh is not None and not fresh.processed:
                        if permanent:
                            # 死信：标记 processed=TRUE（触发器允许的唯一终态）
                            fresh = events_repo.mark_execution_event_processed(
                                self.conn, fresh.id
                            ) or fresh
                            dead_lettered = True
                        else:
                            # 退避：保持 processed=FALSE，用 processed_at 记下次可重试时间
                            retry_at = db.utcnow() + timedelta(
                                seconds=FAILURE_RETRY_BACKOFF_S
                            )
                            fresh = events_repo.set_execution_event_retry_at(
                                self.conn, fresh.id, retry_at=retry_at
                            ) or fresh
            except Exception:  # noqa: BLE001 - 记录失败状态失败不影响失败结果
                fresh = None
                dead_lettered = False
                retry_at = None
            result = self._result(
                fresh,
                status="failed",
                applied=False,
                event_id=event_id,
                error=f"{exc.__class__.__name__}: {exc}",
            )
            result["processed"] = bool(fresh.processed) if fresh is not None else False
            result["error_type"] = exc.__class__.__name__
            result["dead_lettered"] = dead_lettered
            if dead_lettered:
                result["processed"] = True
                logger.warning(
                    "事件确定性失败，已死信（processed=TRUE）: event_id=%s error=%s",
                    event_id,
                    result["error"],
                )
            elif retry_at is not None:
                result["retry_at"] = retry_at.isoformat()
            return result

    def process_pending(self, *, limit: int = 100) -> dict:
        """消费未处理事件（`list_unprocessed_execution_events`）。可被调度器循环调用。

        M-10：先用短事务只取待处理事件列表并立即结束，然后逐条
        `process_event(event.id)`（每条各自事务/savepoint），避免整批行锁
        （for_update）一直持有到整批 commit。
        """
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValidationError(f"limit 必须是非负整数: {limit!r}")
        results: list[dict] = []
        processed = failed = already = 0
        with db.transaction(self.conn):
            events = events_repo.list_unprocessed_execution_events(self.conn, limit=limit)
        events = sorted(events, key=_event_order_key)
        examined = len(events)
        for event in events:
            res = self.process_event(event.id)
            results.append(res)
            status = res.get("status")
            if status == "processed":
                processed += 1
            elif status == "failed":
                failed += 1
            elif status == "already_processed":
                already += 1
        return {
            "examined": examined,
            "processed": processed,
            "already_processed": already,
            "failed": failed,
            "results": results,
        }

    def retry_failed_event(self, event_id) -> dict:
        """重新处理一条失败（或未处理）事件；已处理事件幂等返回 already_processed。"""
        result = self.process_event(event_id)
        result["retried"] = True
        return result

    def reconcile_events(self, execution_id) -> dict:
        """用 `adapter.list_events` 拉取运行时全量事件：落库、去重、驱动状态。"""
        if self.adapter is None:
            raise ValidationError("reconcile_events 需要 adapter")
        with db.transaction(self.conn):
            execution = executions_repo.get(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
        runtime_execution_id = execution.runtime_execution_id
        if not runtime_execution_id:
            with db.transaction(self.conn):
                session = agent_sessions_repo.get_agent_session_by_execution(
                    self.conn, execution.id
                )
            if session is not None:
                runtime_execution_id = session.runtime_session_id
        summary: dict[str, Any] = {
            "execution_id": str(execution.id),
            "runtime_execution_id": runtime_execution_id,
            "status": "ok",
            "fetched": 0,
            "persisted": 0,
            "duplicates": 0,
            "processed": 0,
            "already_processed": 0,
            "failed": 0,
            "results": [],
            "errors": [],
        }
        if not runtime_execution_id:
            summary["status"] = "no_runtime_execution"
            return summary
        fetch_page = getattr(self.adapter, "list_events_page", None)
        if fetch_page is None and not hasattr(self.adapter, "list_events"):
            summary["status"] = "unsupported"
            return summary
        # M-12：按 cursor 循环翻页直到游标耗尽；命中页上限时标记 truncated/partial
        events: list = []
        pages = 0
        truncated = False
        cursor = None
        while True:
            if pages >= _MAX_EVENT_PAGES:
                truncated = True
                break
            try:
                if fetch_page is not None:
                    raw_page = fetch_page(runtime_execution_id, cursor=cursor)
                    if isinstance(raw_page, Mapping):
                        page_events = raw_page.get("events")
                        if page_events is None:
                            page_events = raw_page.get("data")
                        next_cursor = raw_page.get("next_cursor") or raw_page.get(
                            "next_page"
                        )
                        if (
                            not isinstance(next_cursor, str) or not next_cursor
                        ) and raw_page.get("has_more") is True:
                            current = (
                                int(cursor)
                                if isinstance(cursor, str) and cursor.isdigit()
                                else 1
                            )
                            next_cursor = str(current + 1)
                    elif isinstance(raw_page, list):
                        page_events = list(raw_page)
                        next_cursor = None
                    else:
                        page_events = None
                        next_cursor = None
                else:
                    raw_page = self.adapter.list_events(
                        runtime_execution_id, cursor=cursor
                    )
                    if isinstance(raw_page, Mapping) and isinstance(
                        raw_page.get("data"), list
                    ):
                        page_events = list(raw_page["data"])
                        next_cursor = raw_page.get("next_page") or raw_page.get(
                            "next_cursor"
                        )
                        if (
                            not isinstance(next_cursor, str) or not next_cursor
                        ) and raw_page.get("has_more") is True:
                            current = (
                                int(cursor)
                                if isinstance(cursor, str) and cursor.isdigit()
                                else 1
                            )
                            next_cursor = str(current + 1)
                    elif isinstance(raw_page, list):
                        page_events = list(raw_page)
                        next_cursor = None
                    else:
                        page_events = None
                        next_cursor = None
            except Exception as exc:  # noqa: BLE001 - runtime 不可达不崩溃，等下一轮对账
                summary["status"] = "unavailable"
                summary["error"] = f"{exc.__class__.__name__}: {exc}"
                return summary
            pages += 1
            if not isinstance(page_events, list):
                summary["status"] = "invalid_response"
                summary["error"] = f"unexpected list_events result: {raw_page!r}"[:300]
                return summary
            events.extend(page_events)
            if not isinstance(next_cursor, str) or not next_cursor:
                break
            cursor = next_cursor
        summary["fetched"] = len(events)
        summary["pages"] = pages
        summary["truncated"] = truncated
        if truncated:
            summary["status"] = "partial"
            summary["partial"] = True
        ordered = sorted(
            enumerate(events), key=lambda pair: _raw_event_sort_key(pair[1], pair[0])
        )
        for position, event in ordered:
            try:
                self.validate_event(event)
                persisted = self._persist_internal(
                    execution.id, event, processed=False, position=position
                )
            except Exception as exc:  # noqa: BLE001 - 单条非法事件不阻断其它事件
                summary["errors"].append(
                    {"index": position, "error": f"{exc.__class__.__name__}: {exc}"}
                )
                continue
            if persisted is None:
                summary["duplicates"] += 1
            else:
                summary["persisted"] += 1
        with db.transaction(self.conn):
            pending = events_repo.list_unprocessed_execution_events(
                self.conn, limit=10000, execution_id=execution.id
            )
        pending = sorted(pending, key=_event_order_key)
        for event in pending:
            res = self.process_event(event.id)
            summary["results"].append(res)
            status = res.get("status")
            if status == "processed":
                summary["processed"] += 1
            elif status == "already_processed":
                summary["already_processed"] += 1
            elif status == "failed":
                summary["failed"] += 1
        return summary

    # 可选别名：调用方按语义选择 sync_execution / poll
    def sync_execution(self, execution_id) -> dict:
        return self.reconcile_events(execution_id)

    def poll(self, execution_id) -> dict:
        return self.reconcile_events(execution_id)

    # ------------------------------------------------------------------ 内部：事件映射
    def _result(
        self,
        event: ExecutionEvent | None,
        *,
        status: str,
        applied: bool,
        actions: list[dict] | None = None,
        execution_status: str | None = None,
        event_id=None,
        error: str | None = None,
    ) -> dict:
        return {
            "event_id": str(event.id) if event is not None else (
                str(event_id) if event_id is not None else None
            ),
            "execution_id": str(event.execution_id) if event is not None else None,
            "event_type": event.event_type if event is not None else None,
            "runtime_event_id": event.runtime_event_id if event is not None else None,
            "status": status,
            "processed": status in ("processed", "already_processed"),
            "applied": applied,
            "actions": list(actions or []),
            "execution_status": execution_status,
            "outcome": None,
            "error": error,
        }

    def _apply_event(self, event: ExecutionEvent, actions: list[dict]) -> str:
        payload = event.payload if isinstance(event.payload, Mapping) else {}
        raw_type = _openma_type_of(payload, event.event_type)

        if raw_type == "span.model_request_end":
            outcome = self._record_usage(event, payload, actions)
            actions.append({"action": "recorded", "openma_type": raw_type})
            return outcome
        if raw_type == "session.usage":
            # 用量来源固定为 span.model_request_end；session.usage 只落事件避免重复计量
            actions.append(
                {
                    "action": "recorded",
                    "openma_type": raw_type,
                    "usage_ignored": True,
                    "reason": "usage_source=span.model_request_end",
                }
            )
            return "recorded"
        if raw_type == "session.status_idle":
            return self._handle_idle(event, payload, actions)
        if raw_type == "session.error":
            return self._handle_session_error(event, payload, actions)
        if raw_type in _RECORD_ONLY_TYPES:
            actions.append({"action": "recorded", "openma_type": raw_type})
            return "recorded"
        # 未知类型：记录原文 event_type，不改状态、不报错
        actions.append({"action": "recorded_unknown", "openma_type": raw_type})
        return "recorded"

    # ------------------------------------------------------------------ 内部：用量
    def _record_usage(
        self, event: ExecutionEvent, payload: Mapping[str, Any], actions: list[dict]
    ) -> str:
        execution = executions_repo.get(self.conn, event.execution_id)
        if execution is None:
            raise NotFoundError(f"Execution 不存在: {event.execution_id}")
        raw_usage = payload.get("model_usage")
        if isinstance(raw_usage, Mapping) and raw_usage:
            usage_source = "runtime_reported"
            input_tokens = _as_nonneg_int(raw_usage.get("input_tokens"), "input_tokens")
            output_tokens = _as_nonneg_int(raw_usage.get("output_tokens"), "output_tokens")
            cached_input_tokens = _as_nonneg_int(
                raw_usage.get("cached_input_tokens"), "cached_input_tokens"
            )
            raw_usage_dict = dict(raw_usage)
        else:
            usage_source = "unknown"
            input_tokens = output_tokens = cached_input_tokens = 0
            raw_usage_dict = {}
        request_id = payload.get("model_request_id")
        if not isinstance(request_id, str) or not request_id.strip():
            request_id = event.runtime_event_id
        provider_request_id = request_id.strip()[:255]
        # 幂等保护：同一事件（provider_request_id）不重复落 usage。
        # M-9：定向查询 (execution_id, provider_request_id)，不再全表拉 10000 行线性扫
        existing = cost_repo.get_model_usage_by_provider_request_id(
            self.conn,
            execution_id=event.execution_id,
            provider_request_id=provider_request_id,
        )
        if existing is not None:
            actions.append(
                {
                    "action": "usage_duplicate",
                    "usage_id": str(existing.id),
                    "provider_request_id": provider_request_id,
                }
            )
            return "usage_duplicate"
        provider = payload.get("provider")
        provider = provider.strip()[:64] if isinstance(provider, str) and provider.strip() else None
        occurred_at = _parse_datetime(_extract_processed_at(payload))
        usage = cost_repo.insert_model_usage(
            self.conn,
            event.execution_id,
            model_id=execution.model_id,
            provider=provider,
            provider_request_id=provider_request_id,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cached_input_tokens=cached_input_tokens,
            usage_source=usage_source,
            raw_usage=raw_usage_dict,
            occurred_at=occurred_at,
        )
        actions.append(
            {
                "action": "usage_recorded",
                "usage_id": str(usage.id),
                "usage_source": usage_source,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
            }
        )
        # 成本治理：用量落库后立即计算成本并写 Cost Ledger（幂等；缺定价则记为待核算）。
        finalized = CostManager(self.conn).process_usage(usage)
        actions.append(
            {
                "action": "cost_recorded",
                "usage_id": str(usage.id),
                "amount": finalized["cost"].get("amount"),
                "known": finalized["cost"].get("known"),
                "ledger_entry_id": finalized["ledger_entry_id"],
            }
        )
        return "usage_recorded"

    # ------------------------------------------------------------------ 内部：终态判定
    def _handle_idle(
        self, event: ExecutionEvent, payload: Mapping[str, Any], actions: list[dict]
    ) -> str:
        execution = executions_repo.get(self.conn, event.execution_id)
        if execution is None:
            raise NotFoundError(f"Execution 不存在: {event.execution_id}")
        if execution.status in EXECUTION_FINAL_STATUSES:
            actions.append(
                {
                    "action": "ignored_terminal_status",
                    "current_status": execution.status,
                    "openma_type": "session.status_idle",
                }
            )
            return "ignored_terminal"
        if self._is_stale_terminal_event(event):
            actions.append(
                {
                    "action": "ignored_stale_event",
                    "reason": "older_than_processed_terminal_event",
                }
            )
            return "ignored_stale"
        stop_reason = payload.get("stop_reason") or payload.get("stopReason") or {}
        stop_type = ""
        if isinstance(stop_reason, Mapping):
            stop_type = str(stop_reason.get("type") or "").strip().lower()
        if stop_type == "end_turn":
            interrupt_event, message_event = self._turn_interrupt_and_message(event)
            if interrupt_event is not None and (
                message_event is None
                or _event_order_key(interrupt_event) > _event_order_key(message_event)
            ):
                actions.append(
                    {
                        "action": "cancel_requested",
                        "reason": "user.interrupt newer than agent.message",
                    }
                )
                updated = self._apply_terminal(
                    execution, "cancelled", actions=actions
                )
                return f"execution_{updated.status}" if updated is not None else "cancelled"
            output = None
            if message_event is not None:
                msg_payload = (
                    message_event.payload
                    if isinstance(message_event.payload, Mapping)
                    else {}
                )
                output = {
                    "text": _message_text(msg_payload),
                    "content": msg_payload.get("content"),
                    "message_event_id": msg_payload.get("id")
                    or message_event.runtime_event_id,
                    "runtime_session_id": execution.runtime_execution_id,
                }
            updated = self._apply_terminal(
                execution, "completed", output=output, actions=actions
            )
            return f"execution_{updated.status}" if updated is not None else "completed"

        if stop_type == "budget_reached":
            error_code = "OPENMA_BUDGET_REACHED"
            error_message = "OpenMA session stopped: budget_reached"
        elif stop_type == "retries_exhausted":
            error_code = "OPENMA_SESSION_ERROR"
            error_message = "OpenMA session stopped: retries_exhausted"
        else:
            error_code = f"OPENMA_STOP_REASON_{(stop_type or 'unknown').upper()}"[
                :_MAX_ERROR_CODE_LEN
            ]
            error_message = f"OpenMA session stopped with stop_reason={stop_type or 'unknown'}"
        updated = self._apply_terminal(
            execution,
            "failed",
            error_code=error_code,
            error_message=error_message[: _MAX_ERROR_MESSAGE_LEN],
            actions=actions,
        )
        return f"execution_{updated.status}" if updated is not None else "failed"

    def _handle_session_error(
        self, event: ExecutionEvent, payload: Mapping[str, Any], actions: list[dict]
    ) -> str:
        execution = executions_repo.get(self.conn, event.execution_id)
        if execution is None:
            raise NotFoundError(f"Execution 不存在: {event.execution_id}")
        error_obj = payload.get("error") if isinstance(payload.get("error"), Mapping) else {}
        retry_status = error_obj.get("retry_status") or error_obj.get("retryStatus")
        if not isinstance(retry_status, Mapping):
            retry_status = payload.get("retry_status")
        if not isinstance(retry_status, Mapping):
            retry_status = {}
        retry_type = str(retry_status.get("type") or "").strip().lower()
        if retry_type != "exhausted":
            actions.append(
                {
                    "action": "recorded",
                    "openma_type": "session.error",
                    "retry_status": retry_type or None,
                }
            )
            return "recorded"
        if execution.status in EXECUTION_FINAL_STATUSES:
            actions.append(
                {
                    "action": "ignored_terminal_status",
                    "current_status": execution.status,
                    "openma_type": "session.error",
                }
            )
            return "ignored_terminal"
        if self._is_stale_terminal_event(event):
            actions.append(
                {
                    "action": "ignored_stale_event",
                    "reason": "older_than_processed_terminal_event",
                }
            )
            return "ignored_stale"
        message = error_obj.get("message")
        if (not isinstance(message, str) or not message.strip()) and isinstance(
            payload.get("error"), str
        ):
            message = payload.get("error")
        error_message = (
            message.strip()[: _MAX_ERROR_MESSAGE_LEN]
            if isinstance(message, str) and message.strip()
            else "OpenMA session error (retries exhausted)"
        )
        updated = self._apply_terminal(
            execution,
            "failed",
            error_code="OPENMA_SESSION_ERROR",
            error_message=error_message,
            actions=actions,
        )
        return f"execution_{updated.status}" if updated is not None else "failed"

    def _is_terminal_driver(self, event: ExecutionEvent) -> bool:
        payload = event.payload if isinstance(event.payload, Mapping) else {}
        raw_type = _openma_type_of(payload, event.event_type)
        if raw_type == "session.status_idle":
            return True
        if raw_type == "session.error":
            error_obj = payload.get("error") if isinstance(payload.get("error"), Mapping) else {}
            retry_status = error_obj.get("retry_status") or error_obj.get("retryStatus")
            if not isinstance(retry_status, Mapping):
                retry_status = payload.get("retry_status")
            if not isinstance(retry_status, Mapping):
                retry_status = {}
            return str(retry_status.get("type") or "").strip().lower() == "exhausted"
        return False

    def _is_stale_terminal_event(self, event: ExecutionEvent) -> bool:
        """当前终态事件是否比已处理过的终态事件更早（迟到事件不得覆盖新结果）。"""
        current_key = _event_order_key(event)
        with db.transaction(self.conn):
            # M-8：已处理的终态事件通常在最新端，取最新 n 条而非最旧 n 条
            events = events_repo.list_recent_execution_events(
                self.conn, event.execution_id, limit=_HISTORY_SCAN_LIMIT
            )
        processed_terminal = [
            ev
            for ev in events
            if ev.id != event.id and ev.processed and self._is_terminal_driver(ev)
        ]
        if not processed_terminal:
            return False
        return max(_event_order_key(ev) for ev in processed_terminal) > current_key

    def _turn_interrupt_and_message(self, idle_event: ExecutionEvent):
        """返回该 turn（idle 事件之前、最近 user.message 之后）最新的 interrupt/message。"""
        with db.transaction(self.conn):
            # M-8：当前 turn 的 message / interrupt / idle 在最新端
            events = events_repo.list_recent_execution_events(
                self.conn, idle_event.execution_id, limit=_HISTORY_SCAN_LIMIT
            )
        idle_key = _event_order_key(idle_event)
        ordered = sorted(events, key=_event_order_key)
        eligible = [ev for ev in ordered if _event_order_key(ev) <= idle_key]
        turn_start = -1
        for index, ev in enumerate(eligible):
            payload = ev.payload if isinstance(ev.payload, Mapping) else {}
            if _openma_type_of(payload, ev.event_type) == "user.message":
                turn_start = index
        turn = eligible[turn_start + 1 :] if turn_start >= 0 else eligible
        interrupt_event = None
        message_event = None
        for ev in turn:
            payload = ev.payload if isinstance(ev.payload, Mapping) else {}
            raw_type = _openma_type_of(payload, ev.event_type)
            if raw_type == "user.interrupt":
                interrupt_event = ev
            elif raw_type == "agent.message" and _message_text(payload):
                message_event = ev
        return interrupt_event, message_event

    # ------------------------------------------------------------------ 内部：状态落盘
    def _ensure_running(self, execution, actions: list[dict]):
        current = execution
        for _ in range(4):
            if current.status == "running":
                return current
            target = {
                "created": "submitted",
                "submitted": "running",
                "waiting": "running",
                "interrupted": "recovery_pending",
                "recovery_pending": "running",
            }.get(current.status)
            if target is None:
                return current
            current = self.executions.update_execution_status(
                current.id, target, actor=self.actor
            )
            actions.append(
                {
                    "action": "execution_status_changed",
                    "to_status": target,
                }
            )
        return current

    def _apply_terminal(
        self,
        execution,
        target_status: str,
        *,
        output: Any = None,
        error_code: str | None = None,
        error_message: str | None = None,
        actions: list[dict],
    ):
        current = self.executions.get_execution(execution.id)
        if current.status in EXECUTION_FINAL_STATUSES:
            actions.append(
                {
                    "action": "ignored_terminal_status",
                    "current_status": current.status,
                    "requested_status": target_status,
                }
            )
            return current
        try:
            if current.status == "cancelling":
                # M-15：cancelling 只允许 -> cancelled。收到终态事件时显式确认取消，
                # 把 Execution 收口到 cancelled 并同步 Task，避免永久卡在 cancelling。
                current = self.executions.cancel_execution(
                    current.id, confirmed=True, actor=self.actor
                )
                actions.append(
                    {
                        "action": "cancel_confirmed",
                        "requested_status": target_status,
                        "to_status": current.status,
                    }
                )
                actions.append(
                    {"action": "execution_status_changed", "to_status": current.status}
                )
            elif target_status == "cancelled":
                if current.status not in ("running", "cancelling"):
                    current = self._ensure_running(current, actions)
                if current.status == "running":
                    current = self.executions.cancel_execution(
                        current.id, actor=self.actor
                    )
                    actions.append(
                        {"action": "execution_status_changed", "to_status": current.status}
                    )
                if current.status == "cancelling":
                    current = self.executions.cancel_execution(
                        current.id, confirmed=True, actor=self.actor
                    )
                    actions.append(
                        {"action": "execution_status_changed", "to_status": current.status}
                    )
            elif target_status == "completed":
                if current.status != "running":
                    current = self._ensure_running(current, actions)
                if current.status == "running":
                    current = self.executions.record_execution_result(
                        current.id,
                        output,
                        status="completed",
                        actor=self.actor,
                    )
                    actions.append(
                        {"action": "execution_status_changed", "to_status": current.status}
                    )
            elif target_status == "failed":
                if current.status != "running":
                    current = self._ensure_running(current, actions)
                if current.status == "running":
                    current = self.executions.record_execution_error(
                        current.id,
                        (error_code or "OPENMA_SESSION_ERROR")[:_MAX_ERROR_CODE_LEN],
                        error_message,
                        status="failed",
                        actor=self.actor,
                    )
                    actions.append(
                        {"action": "execution_status_changed", "to_status": current.status}
                    )
        except (InvalidTransition, ExecutionClosed) as exc:
            actions.append(
                {
                    "action": "execution_transition_skipped",
                    "reason": f"{exc.__class__.__name__}: {exc}",
                }
            )
            return self.executions.get_execution(current.id)
        if current.status in EXECUTION_FINAL_STATUSES:
            self._sync_task_for_execution(current, actions)
        return current

    def _request_final_acceptance_approval(self, task, execution, actions: list[dict]) -> None:
        """最终验收：任务进入 awaiting_approval 时幂等创建 final_acceptance 审批记录。"""
        try:
            approval = ApprovalManager(self.conn).create_approval(
                task.id,
                "final_acceptance",
                execution_id=execution.id,
                requested_by=self.actor,
            )
            actions.append(
                {
                    "action": "approval_requested",
                    "approval_id": str(approval.id),
                    "approval_type": approval.approval_type,
                }
            )
        except Exception:
            logger.warning(
                "创建最终验收审批记录失败（不影响任务状态同步）: task_id=%s",
                task.id,
                exc_info=True,
            )
            actions.append({"action": "approval_request_failed"})

    def _sync_task_for_execution(self, execution, actions: list[dict]) -> None:
        task = tasks_repo.get(self.conn, execution.task_id)
        if task is None:
            return
        try:
            if execution.status == "completed":
                if task.status == "awaiting_approval" and _requires_post_execution_approval(
                    task
                ):
                    self._request_final_acceptance_approval(task, execution, actions)
                if task.status == "dispatching":
                    task = self.tasks.transition_task(
                        task.id,
                        "running",
                        actor=self.actor,
                        event_type="execution_started",
                        event_data={
                            "execution_id": str(execution.id),
                            "runtime_execution_id": execution.runtime_execution_id,
                        },
                    )
                    actions.append(
                        {"action": "task_status_changed", "to_status": task.status}
                    )
                if task.status == "running":
                    task = self.tasks.transition_task(
                        task.id,
                        "completed",
                        actor=self.actor,
                        event_type="execution_completed",
                        event_data={
                            "execution_id": str(execution.id),
                            "runtime_execution_id": execution.runtime_execution_id,
                        },
                    )
                    actions.append(
                        {"action": "task_status_changed", "to_status": task.status}
                    )
                    if _requires_post_execution_approval(task):
                        task = self.tasks.transition_task(
                            task.id,
                            "awaiting_approval",
                            actor=self.actor,
                            event_type="awaiting_approval",
                            event_data={"reason": "final_acceptance"},
                        )
                        actions.append(
                            {"action": "task_status_changed", "to_status": task.status}
                        )
                        self._request_final_acceptance_approval(task, execution, actions)
            elif execution.status == "failed":
                if task.status in ("dispatching", "running"):
                    target = (
                        "retry_waiting"
                        if task.retry_count < task.max_retries
                        else "failed"
                    )
                    task = self.tasks.transition_task(
                        task.id,
                        target,
                        actor=self.actor,
                        event_type="execution_failed",
                        event_data={
                            "error_code": execution.error_code,
                            "error_message": execution.error_message,
                            "execution_id": str(execution.id),
                            "retry_count": task.retry_count,
                            "max_retries": task.max_retries,
                            "will_retry": target == "retry_waiting",
                        },
                    )
                    actions.append(
                        {"action": "task_status_changed", "to_status": task.status}
                    )
            elif execution.status == "cancelled":
                if task.status == "dispatching":
                    task = self.tasks.transition_task(
                        task.id,
                        "running",
                        actor=self.actor,
                        event_type="execution_started",
                        event_data={"execution_id": str(execution.id)},
                    )
                    actions.append(
                        {"action": "task_status_changed", "to_status": task.status}
                    )
                if task.status in ("running", "queued"):
                    task = self.tasks.transition_task(
                        task.id,
                        "cancelled",
                        actor=self.actor,
                        event_type="execution_cancelled",
                        event_data={
                            "execution_id": str(execution.id),
                            "runtime_execution_id": execution.runtime_execution_id,
                        },
                    )
                    actions.append(
                        {"action": "task_status_changed", "to_status": task.status}
                    )
        except (InvalidTransition, LeaseLost, NotFoundError, ValidationError) as exc:
            actions.append(
                {
                    "action": "task_sync_skipped",
                    "reason": f"{exc.__class__.__name__}: {exc}",
                }
            )
