"""task_leases 表仓储（CFAP-02 §3.9 / §5）。

「同一 Task 同一时刻只能有一个有效租约」由 DDL 的部分唯一索引兜底：
    CREATE UNIQUE INDEX uq_task_leases_active_task
        ON task_leases(task_id) WHERE lease_status = 'active';
"""

from __future__ import annotations

from datetime import datetime

from ..models import TaskLease
from . import as_uuid

LEASE_STATUSES: tuple[str, ...] = ("active", "released", "expired")


def insert(
    conn,
    *,
    task_id,
    owner_id: str,
    lease_token,
    acquired_at: datetime,
    expires_at: datetime,
    heartbeat_at: datetime | None = None,
) -> TaskLease:
    """插入 active 租约；同 task 已有 active 租约时抛出 UniqueViolation（由调用方转 LeaseHeld）。"""
    row = conn.execute(
        "INSERT INTO task_leases "
        "(task_id, owner_id, lease_token, lease_status, acquired_at, expires_at, heartbeat_at) "
        "VALUES (%s, %s, %s, 'active', %s, %s, %s) RETURNING *",
        (
            as_uuid(task_id, "task_id"),
            owner_id,
            as_uuid(lease_token, "lease_token"),
            acquired_at,
            expires_at,
            heartbeat_at if heartbeat_at is not None else acquired_at,
        ),
    ).fetchone()
    return TaskLease.from_row(row)


def get(conn, lease_id) -> TaskLease | None:
    row = conn.execute(
        "SELECT * FROM task_leases WHERE id = %s", (as_uuid(lease_id, "lease_id"),)
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def get_active_for_task(conn, task_id) -> TaskLease | None:
    row = conn.execute(
        "SELECT * FROM task_leases WHERE task_id = %s AND lease_status = 'active' "
        "ORDER BY acquired_at DESC LIMIT 1",
        (as_uuid(task_id, "task_id"),),
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def get_by_token(conn, lease_token) -> TaskLease | None:
    row = conn.execute(
        "SELECT * FROM task_leases WHERE lease_token = %s",
        (as_uuid(lease_token, "lease_token"),),
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def get_active_by_token(conn, lease_token) -> TaskLease | None:
    row = conn.execute(
        "SELECT * FROM task_leases WHERE lease_token = %s AND lease_status = 'active'",
        (as_uuid(lease_token, "lease_token"),),
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def list_by_task(conn, task_id) -> list[TaskLease]:
    rows = conn.execute(
        "SELECT * FROM task_leases WHERE task_id = %s ORDER BY acquired_at DESC, id DESC",
        (as_uuid(task_id, "task_id"),),
    ).fetchall()
    return [TaskLease.from_row(r) for r in rows]


def list_active(conn) -> list[TaskLease]:
    rows = conn.execute(
        "SELECT * FROM task_leases WHERE lease_status = 'active' ORDER BY expires_at ASC"
    ).fetchall()
    return [TaskLease.from_row(r) for r in rows]


def renew(conn, lease_id, *, expires_at: datetime, heartbeat_at: datetime) -> TaskLease | None:
    row = conn.execute(
        "UPDATE task_leases SET expires_at = %s, heartbeat_at = %s "
        "WHERE id = %s AND lease_status = 'active' RETURNING *",
        (expires_at, heartbeat_at, as_uuid(lease_id, "lease_id")),
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def release(conn, lease_id, *, released_at: datetime) -> TaskLease | None:
    row = conn.execute(
        "UPDATE task_leases SET lease_status = 'released', released_at = %s "
        "WHERE id = %s AND lease_status = 'active' RETURNING *",
        (released_at, as_uuid(lease_id, "lease_id")),
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def expire(conn, lease_id) -> TaskLease | None:
    row = conn.execute(
        "UPDATE task_leases SET lease_status = 'expired' "
        "WHERE id = %s AND lease_status = 'active' RETURNING *",
        (as_uuid(lease_id, "lease_id"),),
    ).fetchone()
    return TaskLease.from_row(row) if row else None


def expire_expired_for_task(conn, task_id, now: datetime) -> list[TaskLease]:
    """把某 Task 已过期的 active 租约标记为 expired（认领前清理）。"""
    rows = conn.execute(
        "UPDATE task_leases SET lease_status = 'expired' "
        "WHERE task_id = %s AND lease_status = 'active' AND expires_at <= %s RETURNING *",
        (as_uuid(task_id, "task_id"), now),
    ).fetchall()
    return [TaskLease.from_row(r) for r in rows]


def expire_stale(conn, now: datetime) -> list[TaskLease]:
    """全局回收过期租约（CFAP-02 §5.3 第 1 步：只流转租约状态，不创建执行）。"""
    rows = conn.execute(
        "UPDATE task_leases SET lease_status = 'expired' "
        "WHERE lease_status = 'active' AND expires_at <= %s RETURNING *",
        (now,),
    ).fetchall()
    return [TaskLease.from_row(r) for r in rows]
