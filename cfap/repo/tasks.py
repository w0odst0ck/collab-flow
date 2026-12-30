"""tasks 表仓储（CFAP-02 §3.1）。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ..errors import ValidationError
from ..models import Task
from . import as_uuid, jsonb

# update_fields 允许更新的列（其它列禁止通过通用更新入口修改）
UPDATABLE_COLUMNS: frozenset[str] = frozenset(
    {
        "title",
        "description",
        "task_type",
        "status",
        "priority",
        "model_id",
        "agent_id",
        "executor_id",
        "budget_limit",
        "actual_cost",
        "max_retries",
        "retry_count",
        "timeout_seconds",
        "approval_policy",
        "execution_config",
        "metadata",
        "updated_at",
        "started_at",
        "completed_at",
    }
)

_JSONB_COLUMNS = {"approval_policy", "execution_config", "metadata"}
_UUID_COLUMNS = {"model_id", "agent_id", "executor_id"}

LIST_FILTER_KEYS = {
    "status",
    "agent_id",
    "model_id",
    "executor_id",
    "task_type",
    "priority",
    "task_code",
    "request_id",
    "limit",
    "offset",
}


def _prepare_fields(fields: Mapping[str, Any], allowed: frozenset[str] = UPDATABLE_COLUMNS) -> dict[str, Any]:
    prepared: dict[str, Any] = {}
    for key, value in fields.items():
        if key not in allowed:
            raise ValidationError(f"tasks 不允许更新未知列: {key}")
        if key in _JSONB_COLUMNS:
            prepared[key] = jsonb(value)
        elif key in _UUID_COLUMNS:
            prepared[key] = as_uuid(value, key) if value is not None else None
        else:
            prepared[key] = value
    return prepared


_INSERTABLE_COLUMNS: frozenset[str] = UPDATABLE_COLUMNS | {"task_code", "request_id", "created_at"}


def _check_insertable(fields: Mapping[str, Any]) -> None:
    unknown = sorted(set(fields) - _INSERTABLE_COLUMNS)
    if unknown:
        raise ValidationError(f"tasks 不允许插入未知列: {', '.join(unknown)}")


def insert(conn, fields: Mapping[str, Any]) -> Task:
    """插入 Task；唯一约束冲突直接抛出（由调用方决定幂等语义）。"""
    _check_insertable(fields)
    prepared = _prepare_fields(fields, _INSERTABLE_COLUMNS)
    names = ", ".join(prepared.keys())
    placeholders = ", ".join(["%s"] * len(prepared))
    sql = f"INSERT INTO tasks ({names}) VALUES ({placeholders}) RETURNING *"
    row = conn.execute(sql, list(prepared.values())).fetchone()
    return Task.from_row(row) if row else None


def insert_idempotent(conn, fields: Mapping[str, Any]) -> tuple[Task | None, bool]:
    """插入 Task（request_id 幂等）。

    返回 (task, created)：request_id 已存在时返回已存在行且 created=False。
    """
    _check_insertable(fields)
    prepared = _prepare_fields(fields, _INSERTABLE_COLUMNS)
    names = ", ".join(prepared.keys())
    placeholders = ", ".join(["%s"] * len(prepared))
    sql = (
        f"INSERT INTO tasks ({names}) VALUES ({placeholders}) "
        "ON CONFLICT (request_id) DO NOTHING RETURNING *"
    )
    row = conn.execute(sql, list(prepared.values())).fetchone()
    if row:
        return Task.from_row(row), True
    existing = get_by_request_id(conn, prepared.get("request_id"))
    return existing, False


def get(conn, task_id) -> Task | None:
    row = conn.execute(
        "SELECT * FROM tasks WHERE id = %s", (as_uuid(task_id, "task_id"),)
    ).fetchone()
    return Task.from_row(row) if row else None


def get_for_update(conn, task_id) -> Task | None:
    """行锁读取（SELECT ... FOR UPDATE），用于状态变更。"""
    row = conn.execute(
        "SELECT * FROM tasks WHERE id = %s FOR UPDATE", (as_uuid(task_id, "task_id"),)
    ).fetchone()
    return Task.from_row(row) if row else None


def get_by_request_id(conn, request_id: str) -> Task | None:
    if request_id is None:
        return None
    row = conn.execute(
        "SELECT * FROM tasks WHERE request_id = %s", (request_id,)
    ).fetchone()
    return Task.from_row(row) if row else None


def get_by_task_code(conn, task_code: str) -> Task | None:
    row = conn.execute(
        "SELECT * FROM tasks WHERE task_code = %s", (task_code,)
    ).fetchone()
    return Task.from_row(row) if row else None


def list_tasks(conn, filters: Mapping[str, Any] | None = None) -> list[Task]:
    filters = dict(filters or {})
    unknown = sorted(set(filters) - LIST_FILTER_KEYS)
    if unknown:
        raise ValidationError(f"list_tasks 不支持的过滤字段: {', '.join(unknown)}")
    limit = int(filters.pop("limit", 100))
    offset = int(filters.pop("offset", 0))
    if limit < 0 or limit > 1000:
        raise ValidationError("limit 必须在 0..1000 之间")
    if offset < 0:
        raise ValidationError("offset 不能为负")

    where: list[str] = []
    params: list[Any] = []
    for key in ("status", "agent_id", "model_id", "executor_id", "task_type", "priority", "task_code", "request_id"):
        if key in filters and filters[key] is not None:
            value = filters[key]
            if key in {"agent_id", "model_id", "executor_id"}:
                value = as_uuid(value, key)
            where.append(f"{key} = %s")
            params.append(value)
    sql = "SELECT * FROM tasks"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY priority DESC, created_at DESC, id DESC LIMIT %s OFFSET %s"
    params.extend([limit, offset])
    rows = conn.execute(sql, params).fetchall()
    return [Task.from_row(r) for r in rows]


def list_by_statuses(conn, statuses, *, limit: int = 1000) -> list[Task]:
    """按状态集合查询任务（Dispatcher 对账 / 并发占用统计用）。"""
    statuses = tuple(statuses)
    if not statuses:
        return []
    placeholders = ", ".join(["%s"] * len(statuses))
    rows = conn.execute(
        f"SELECT * FROM tasks WHERE status IN ({placeholders}) "
        "ORDER BY priority DESC, created_at ASC, id ASC LIMIT %s",
        [*statuses, int(limit)],
    ).fetchall()
    return [Task.from_row(r) for r in rows]


def list_queued(conn, *, limit: int = 200) -> list[Task]:
    """Dispatcher 待调度队列：priority DESC, created_at ASC（任务书 §3.2 第 3 步）。"""
    rows = conn.execute(
        "SELECT * FROM tasks WHERE status = 'queued' "
        "ORDER BY priority DESC, created_at ASC, id ASC LIMIT %s",
        (int(limit),),
    ).fetchall()
    return [Task.from_row(r) for r in rows]


def update_fields(conn, task_id, fields: Mapping[str, Any]) -> Task:
    prepared = _prepare_fields(fields)
    if not prepared:
        raise ValidationError("update_fields 没有需要更新的字段")
    assignments = ", ".join(f"{name} = %s" for name in prepared)
    params = list(prepared.values()) + [as_uuid(task_id, "task_id")]
    row = conn.execute(
        f"UPDATE tasks SET {assignments} WHERE id = %s RETURNING *", params
    ).fetchone()
    return Task.from_row(row) if row else None


def update_status(conn, task_id, *, from_status: str, to_status: str, extra_fields: Mapping[str, Any] | None = None) -> Task | None:
    """带当前状态守卫的状态更新（乐观并发：WHERE status = from_status）。"""
    fields = {"status": to_status}
    if extra_fields:
        fields.update(extra_fields)
    prepared = _prepare_fields(fields)
    assignments = ", ".join(f"{name} = %s" for name in prepared)
    params = list(prepared.values()) + [as_uuid(task_id, "task_id"), from_status]
    row = conn.execute(
        f"UPDATE tasks SET {assignments} WHERE id = %s AND status = %s RETURNING *", params
    ).fetchone()
    return Task.from_row(row) if row else None


def next_task_code(conn) -> str:
    """生成可读任务编号：CFAP-TASK-000001（序列保证唯一）。"""
    seq = conn.execute("SELECT nextval('cfap_task_code_seq') AS n").fetchone()["n"]
    return f"CFAP-TASK-{int(seq):06d}"


# ---------------------------------------------------------------------------
# 配置类实体查询（Task 创建时校验 agent / model / executor 外键存在性）
# ---------------------------------------------------------------------------


def _first(conn, sql: str, params):
    return conn.execute(sql, params).fetchone()


def get_agent(conn, agent_id):
    from ..models import Agent

    row = _first(conn, "SELECT * FROM agents WHERE id = %s", (as_uuid(agent_id, "agent_id"),))
    return Agent.from_row(row) if row else None


def get_model(conn, model_id):
    from ..models import ModelConfig

    row = _first(conn, "SELECT * FROM models WHERE id = %s", (as_uuid(model_id, "model_id"),))
    return ModelConfig.from_row(row) if row else None


def get_executor(conn, executor_id):
    from ..models import Executor

    row = _first(conn, "SELECT * FROM executors WHERE id = %s", (as_uuid(executor_id, "executor_id"),))
    return Executor.from_row(row) if row else None
