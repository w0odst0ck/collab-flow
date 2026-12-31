"""task_events / execution_events 仓储（CFAP-02 §3.7-3.8、§6.3）。

两类事件均为追加写入：
- task_events 不允许 UPDATE/DELETE（DDL 中有 append-only 触发器兜底）。
- execution_events 仅允许更新 processed / processed_at：processed 只能从
  False 单向标记为 True（DDL 触发器拒绝 TRUE -> FALSE 与清空 processed_at）；
  未处理事件可用 processed_at 记录「下次允许重试时间」（M-14 退避）。
  并接受 (execution_id, runtime_event_id) 唯一去重。
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Any

from ..db import utcnow
from ..errors import ValidationError
from ..models import ExecutionEvent, TaskEvent, jsonable
from . import as_uuid, jsonb


def append_task_event(
    conn,
    task_id,
    event_type: str,
    *,
    from_status: str | None = None,
    to_status: str | None = None,
    event_data: Mapping[str, Any] | None = None,
    actor: str | None = None,
) -> TaskEvent:
    """追加一条 Task 事件（同事务与状态更新一起写）。"""
    row = conn.execute(
        "INSERT INTO task_events (task_id, event_type, from_status, to_status, event_data, actor, created_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING *",
        (
            as_uuid(task_id, "task_id"),
            event_type,
            from_status,
            to_status,
            jsonb(jsonable(dict(event_data or {}))),
            actor,
            utcnow(),
        ),
    ).fetchone()
    return TaskEvent.from_row(row)


def get_last_task_event(
    conn,
    task_id,
    *,
    to_status: str | None = None,
    event_type: str | None = None,
) -> TaskEvent | None:
    """返回某 Task 最近一条匹配事件（Dispatcher 计算重试退避时间源）。"""
    sql = "SELECT * FROM task_events WHERE task_id = %s"
    params: list[Any] = [as_uuid(task_id, "task_id")]
    if to_status is not None:
        sql += " AND to_status = %s"
        params.append(to_status)
    if event_type is not None:
        sql += " AND event_type = %s"
        params.append(event_type)
    sql += " ORDER BY created_at DESC, id DESC LIMIT 1"
    row = conn.execute(sql, params).fetchone()
    return TaskEvent.from_row(row) if row else None


def list_task_events(conn, task_id, *, limit: int = 200) -> list[TaskEvent]:
    rows = conn.execute(
        "SELECT * FROM task_events WHERE task_id = %s ORDER BY created_at ASC, id ASC LIMIT %s",
        (as_uuid(task_id, "task_id"), limit),
    ).fetchall()
    return [TaskEvent.from_row(r) for r in rows]


def append_execution_event(
    conn,
    execution_id,
    event_type: str,
    runtime_event_id: str | None = None,
    *,
    payload: Mapping[str, Any] | None = None,
    sequence_no: int | None = None,
    event_cursor: str | None = None,
    processed: bool = False,
    processed_at: datetime | None = None,
) -> ExecutionEvent | None:
    """追加一条 Execution 事件。

    `(execution_id, runtime_event_id)` 重复时由唯一约束去重并返回 None
    （事件已存在，调用方不得重复处理）。
    """
    if runtime_event_id is None:
        raise ValueError("append_execution_event 需要 runtime_event_id（去重键）")
    if processed and processed_at is None:
        processed_at = utcnow()
    row = conn.execute(
        "INSERT INTO execution_events "
        "(execution_id, runtime_event_id, event_type, sequence_no, event_cursor, payload, "
        " processed, received_at, processed_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (execution_id, runtime_event_id) DO NOTHING RETURNING *",
        (
            as_uuid(execution_id, "execution_id"),
            runtime_event_id,
            event_type,
            sequence_no,
            event_cursor,
            jsonb(jsonable(dict(payload or {}))),
            bool(processed),
            utcnow(),
            processed_at,
        ),
    ).fetchone()
    return ExecutionEvent.from_row(row) if row else None


def mark_execution_event_processed(
    conn, event_id, *, processed: bool = True, processed_at: datetime | None = None
) -> ExecutionEvent | None:
    """标记事件处理结果（只允许改 processed / processed_at，且 processed 只能 FALSE -> TRUE）。"""
    if not processed:
        raise ValidationError(
            "execution_events.processed 只允许 FALSE -> TRUE，不允许改回未处理"
        )
    if processed_at is None:
        processed_at = utcnow()
    row = conn.execute(
        "UPDATE execution_events SET processed = %s, processed_at = %s WHERE id = %s RETURNING *",
        (bool(processed), processed_at, as_uuid(event_id, "event_id")),
    ).fetchone()
    return ExecutionEvent.from_row(row) if row else None


def set_execution_event_retry_at(
    conn, event_id, *, retry_at: datetime
) -> ExecutionEvent | None:
    """为尚未处理的事件写入退避时间（只改 processed_at，DDL 允许）。

    M-14：失败事件保持 `processed=FALSE` 可重试，但把 `processed_at` 设为下一次
    允许重试的时间；`list_unprocessed_execution_events` 会跳过尚未到期的行，
    避免失败事件死占队头。注意 `processed` 仍为 FALSE，`mark_*_processed` 成功时
    会把 processed_at 覆盖为实际处理时间。
    """
    row = conn.execute(
        "UPDATE execution_events SET processed_at = %s "
        "WHERE id = %s AND processed = FALSE RETURNING *",
        (retry_at, as_uuid(event_id, "event_id")),
    ).fetchone()
    return ExecutionEvent.from_row(row) if row else None


def get_execution_event_by_runtime_id(conn, execution_id, runtime_event_id: str) -> ExecutionEvent | None:
    row = conn.execute(
        "SELECT * FROM execution_events WHERE execution_id = %s AND runtime_event_id = %s",
        (as_uuid(execution_id, "execution_id"), runtime_event_id),
    ).fetchone()
    return ExecutionEvent.from_row(row) if row else None


def get_execution_event(conn, event_id, *, for_update: bool = False) -> ExecutionEvent | None:
    """按主键读取 Execution 事件；`for_update=True` 时加行锁（EventWorker 消费用）。"""
    sql = "SELECT * FROM execution_events WHERE id = %s"
    if for_update:
        sql += " FOR UPDATE"
    row = conn.execute(sql, (as_uuid(event_id, "event_id"),)).fetchone()
    return ExecutionEvent.from_row(row) if row else None


def list_execution_events(conn, execution_id, *, limit: int = 200) -> list[ExecutionEvent]:
    rows = conn.execute(
        "SELECT * FROM execution_events WHERE execution_id = %s "
        "ORDER BY received_at ASC, id ASC LIMIT %s",
        (as_uuid(execution_id, "execution_id"), limit),
    ).fetchall()
    return [ExecutionEvent.from_row(r) for r in rows]


def list_recent_execution_events(
    conn, execution_id, *, limit: int = 200
) -> list[ExecutionEvent]:
    """返回该 Execution **最新** 的 `limit` 条事件（按时间正序返回）。

    M-8：`list_execution_events` 取最旧的 n 条，而终态/当前 turn 判定需要最新端。
    先按 `received_at DESC, id DESC` 取最新 n 条，再在 Python 里反转成时间正序。
    """
    rows = conn.execute(
        "SELECT * FROM execution_events WHERE execution_id = %s "
        "ORDER BY received_at DESC, id DESC LIMIT %s",
        (as_uuid(execution_id, "execution_id"), limit),
    ).fetchall()
    events = [ExecutionEvent.from_row(r) for r in rows]
    events.reverse()
    return events


def list_unprocessed_execution_events(
    conn, *, limit: int = 100, execution_id=None, now: datetime | None = None
) -> list[ExecutionEvent]:
    """列出未处理事件（`execution_id` 给定时只取该 Execution 的事件）。

    M-14：失败事件可能把 `processed_at` 设为下一次允许重试的时间（退避），
    查询时跳过尚未到期的行；`processed_at IS NULL` 或已到期的事件才返回。
    """
    if now is None:
        now = utcnow()
    sql = (
        "SELECT * FROM execution_events WHERE processed = FALSE "
        "AND (processed_at IS NULL OR processed_at <= %s)"
    )
    params: list[Any] = [now]
    if execution_id is not None:
        sql += " AND execution_id = %s"
        params.append(as_uuid(execution_id, "execution_id"))
    sql += " ORDER BY received_at ASC, id ASC LIMIT %s"
    params.append(limit)
    rows = conn.execute(sql, params).fetchall()
    return [ExecutionEvent.from_row(r) for r in rows]
