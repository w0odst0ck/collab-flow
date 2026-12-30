"""agent_sessions 表仓储（CFAP-02 §3.4：Session 映射表）。

一张表把 CFAP 的 Task / Execution 与 Runtime（OpenMA）的 Session 绑在一起：

    execution_id -> runtime_session_id（P2 起 runtime_execution_id == runtime_session_id）

约束：`runtime_session_id` 全局唯一（`uq_agent_sessions_runtime_session_id`），
同一个 OpenMA Session 不得重复建立映射。因此 `insert_agent_session` 采用
`ON CONFLICT (runtime_session_id) DO NOTHING`，冲突时回读已有映射返回（幂等）。
"""

from __future__ import annotations

from datetime import datetime

from ..errors import ValidationError
from ..models import AgentSession
from . import as_uuid

__all__ = [
    "get_agent_session_by_execution",
    "get_agent_session_by_runtime_session_id",
    "insert_agent_session",
]

# runtime_session_id 列是 VARCHAR(255)
_MAX_RUNTIME_SESSION_ID = 255


def _validate_runtime_session_id(value) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValidationError("runtime_session_id 必须是非空字符串")
    value = value.strip()
    if len(value) > _MAX_RUNTIME_SESSION_ID:
        raise ValidationError(
            f"runtime_session_id 长度不能超过 {_MAX_RUNTIME_SESSION_ID}: {len(value)}"
        )
    return value


def _validate_optional_text(value, name: str):
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValidationError(f"{name} 必须是字符串")
    return value


def insert_agent_session(
    conn,
    *,
    task_id,
    execution_id,
    agent_id=None,
    runtime_session_id,
    session_status: str = "active",
    session_type: str | None = None,
    workspace_path: str | None = None,
    last_event_cursor: str | None = None,
    last_activity_at: datetime | None = None,
) -> AgentSession | None:
    """写入 Session 映射；`runtime_session_id` 冲突时返回已有映射（幂等）。"""
    session_id = _validate_runtime_session_id(runtime_session_id)
    session_status = _validate_optional_text(session_status, "session_status")
    session_type = _validate_optional_text(session_type, "session_type")
    workspace_path = _validate_optional_text(workspace_path, "workspace_path")
    last_event_cursor = _validate_optional_text(last_event_cursor, "last_event_cursor")

    row = conn.execute(
        "INSERT INTO agent_sessions ("
        "task_id, execution_id, agent_id, runtime_session_id, session_status, "
        "session_type, workspace_path, last_event_cursor, last_activity_at"
        ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (runtime_session_id) DO NOTHING RETURNING *",
        (
            as_uuid(task_id, "task_id"),
            as_uuid(execution_id, "execution_id"),
            as_uuid(agent_id, "agent_id") if agent_id is not None else None,
            session_id,
            session_status,
            session_type,
            workspace_path,
            last_event_cursor,
            last_activity_at,
        ),
    ).fetchone()
    if row is not None:
        return AgentSession.from_row(row)
    return get_agent_session_by_runtime_session_id(conn, session_id)


def get_agent_session_by_runtime_session_id(conn, runtime_session_id) -> AgentSession | None:
    session_id = _validate_runtime_session_id(runtime_session_id)
    row = conn.execute(
        "SELECT * FROM agent_sessions WHERE runtime_session_id = %s",
        (session_id,),
    ).fetchone()
    return AgentSession.from_row(row) if row else None


def get_agent_session_by_execution(conn, execution_id) -> AgentSession | None:
    """按 execution_id 取映射（同一 execution 多行时返回最新一条）。"""
    row = conn.execute(
        "SELECT * FROM agent_sessions WHERE execution_id = %s "
        "ORDER BY created_at DESC, id DESC LIMIT 1",
        (as_uuid(execution_id, "execution_id"),),
    ).fetchone()
    return AgentSession.from_row(row) if row else None
