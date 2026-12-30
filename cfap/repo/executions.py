"""executions 表仓储（CFAP-02 §3.2）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ..db import utcnow
from ..errors import ValidationError
from ..models import Execution, jsonable
from . import as_uuid, jsonb

# 允许更新的列；input_snapshot / task_id / execution_no / idempotency_key / retry_of
# 创建后不可修改（CFAP-03 §3.3「执行开始后，输入快照不可直接修改」）。
UPDATABLE_COLUMNS: frozenset[str] = frozenset(
    {
        "status",
        "runtime_type",
        "runtime_execution_id",
        "agent_id",
        "model_id",
        "executor_id",
        "output",
        "error_code",
        "error_message",
        "estimated_cost",
        "actual_cost",
        "started_at",
        "finished_at",
    }
)

_JSONB_COLUMNS = {"input_snapshot", "output"}
_UUID_COLUMNS = {"agent_id", "model_id", "executor_id", "task_id", "retry_of"}


def _prepare_fields(fields: Mapping[str, Any], allowed: frozenset[str]) -> dict[str, Any]:
    prepared: dict[str, Any] = {}
    for key, value in fields.items():
        if key not in allowed:
            raise ValidationError(f"executions 不允许写入未知/只读列: {key}")
        if key in _JSONB_COLUMNS:
            # JSONB 契约由仓储层统一负责：规范化 Decimal/UUID/datetime 等并做深拷贝
            prepared[key] = jsonb(jsonable(value))
        elif key in _UUID_COLUMNS:
            prepared[key] = as_uuid(value, key) if value is not None else None
        else:
            prepared[key] = value
    return prepared


def insert(conn, fields: Mapping[str, Any]) -> Execution | None:
    """插入 Execution；`idempotency_key` 冲突时返回 None（由调用方回读幂等结果）。"""
    allowed = UPDATABLE_COLUMNS | {
        "execution_code",
        "task_id",
        "execution_no",
        "idempotency_key",
        "input_snapshot",
        "retry_of",
        "created_at",
    }
    prepared = _prepare_fields(fields, allowed)
    names = ", ".join(prepared.keys())
    placeholders = ", ".join(["%s"] * len(prepared))
    sql = (
        f"INSERT INTO executions ({names}) VALUES ({placeholders}) "
        "ON CONFLICT (idempotency_key) DO NOTHING RETURNING *"
    )
    row = conn.execute(sql, list(prepared.values())).fetchone()
    return Execution.from_row(row) if row else None


def get(conn, execution_id) -> Execution | None:
    row = conn.execute(
        "SELECT * FROM executions WHERE id = %s",
        (as_uuid(execution_id, "execution_id"),),
    ).fetchone()
    return Execution.from_row(row) if row else None


def get_for_update(conn, execution_id) -> Execution | None:
    row = conn.execute(
        "SELECT * FROM executions WHERE id = %s FOR UPDATE",
        (as_uuid(execution_id, "execution_id"),),
    ).fetchone()
    return Execution.from_row(row) if row else None


def get_by_idempotency_key(conn, key: str) -> Execution | None:
    if key is None:
        return None
    row = conn.execute(
        "SELECT * FROM executions WHERE idempotency_key = %s", (key,)
    ).fetchone()
    return Execution.from_row(row) if row else None


def list_by_task(conn, task_id) -> list[Execution]:
    rows = conn.execute(
        "SELECT * FROM executions WHERE task_id = %s ORDER BY execution_no ASC",
        (as_uuid(task_id, "task_id"),),
    ).fetchall()
    return [Execution.from_row(r) for r in rows]


def get_by_task_and_no(conn, task_id, execution_no: int) -> Execution | None:
    row = conn.execute(
        "SELECT * FROM executions WHERE task_id = %s AND execution_no = %s",
        (as_uuid(task_id, "task_id"), int(execution_no)),
    ).fetchone()
    return Execution.from_row(row) if row else None


def list_by_statuses(conn, statuses, *, limit: int = 1000) -> list[Execution]:
    """按状态集合查询 Execution（Dispatcher 非终态扫描 / 超时检查用）。"""
    statuses = tuple(statuses)
    if not statuses:
        return []
    placeholders = ", ".join(["%s"] * len(statuses))
    rows = conn.execute(
        f"SELECT * FROM executions WHERE status IN ({placeholders}) "
        "ORDER BY created_at ASC, id ASC LIMIT %s",
        [*statuses, int(limit)],
    ).fetchall()
    return [Execution.from_row(r) for r in rows]


def list_timeout_candidates(conn, statuses, *, now=None, limit: int = 1000) -> list[Execution]:
    """返回已到超时截止时间的非终态 Execution（Dispatcher 超时扫描专用）。

    有效超时 = COALESCE(tasks.timeout_seconds, executors.timeout_seconds)；
    started_at 为空或任何地方都没有配置超时的行不会返回，避免每轮全量扫描。
    """
    statuses = tuple(statuses)
    if not statuses:
        return []
    if now is None:
        now = utcnow()
    placeholders = ", ".join(["%s"] * len(statuses))
    rows = conn.execute(
        "SELECT e.* FROM executions e "
        "JOIN tasks t ON t.id = e.task_id "
        "LEFT JOIN executors x ON x.id = t.executor_id "
        f"WHERE e.status IN ({placeholders}) "
        "AND e.started_at IS NOT NULL "
        "AND COALESCE(t.timeout_seconds, x.timeout_seconds) IS NOT NULL "
        "AND e.started_at + (COALESCE(t.timeout_seconds, x.timeout_seconds) "
        "* INTERVAL '1 second') <= %s "
        "ORDER BY e.started_at ASC, e.id ASC LIMIT %s",
        [*statuses, now, int(limit)],
    ).fetchall()
    return [Execution.from_row(r) for r in rows]


def next_execution_no(conn, task_id) -> int:
    """下一个任务内执行序号；调用方应已对 tasks 行加 FOR UPDATE 锁。"""
    row = conn.execute(
        "SELECT COALESCE(MAX(execution_no), 0) + 1 AS n FROM executions WHERE task_id = %s",
        (as_uuid(task_id, "task_id"),),
    ).fetchone()
    return int(row["n"])


def next_execution_code(conn) -> str:
    seq = conn.execute("SELECT nextval('cfap_execution_code_seq') AS n").fetchone()["n"]
    return f"CFAP-EXEC-{int(seq):06d}"


def update_fields(conn, execution_id, fields: Mapping[str, Any]) -> Execution | None:
    prepared = _prepare_fields(fields, UPDATABLE_COLUMNS)
    if not prepared:
        raise ValidationError("update_fields 没有需要更新的字段")
    assignments = ", ".join(f"{name} = %s" for name in prepared)
    params = list(prepared.values()) + [as_uuid(execution_id, "execution_id")]
    row = conn.execute(
        f"UPDATE executions SET {assignments} WHERE id = %s RETURNING *", params
    ).fetchone()
    return Execution.from_row(row) if row else None


def update_status(conn, execution_id, *, from_status: str, to_status: str, extra_fields: Mapping[str, Any] | None = None) -> Execution | None:
    """带当前状态守卫的状态更新（WHERE status = from_status）。"""
    fields = {"status": to_status}
    if extra_fields:
        fields.update(extra_fields)
    prepared = _prepare_fields(fields, UPDATABLE_COLUMNS)
    assignments = ", ".join(f"{name} = %s" for name in prepared)
    params = list(prepared.values()) + [as_uuid(execution_id, "execution_id"), from_status]
    row = conn.execute(
        f"UPDATE executions SET {assignments} WHERE id = %s AND status = %s RETURNING *",
        params,
    ).fetchone()
    return Execution.from_row(row) if row else None
