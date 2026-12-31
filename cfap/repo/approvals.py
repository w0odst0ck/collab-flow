"""approvals 表仓储（CFAP-02 §3.12）。

审批记录保留历史：已完成的审批决定（approved / rejected）不得被覆盖；
本仓储的 `update_decision` / `cancel` 都带 `WHERE status = 'pending'` 守卫，
并发/重复审批返回 None，由 ApprovalManager 转成明确冲突异常。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from ..errors import ValidationError
from ..models import Approval
from . import as_uuid

# approvals.approval_type 的数据库 CHECK 约束
APPROVAL_TYPES: tuple[str, ...] = (
    "pre_execution",
    "tool_permission",
    "execution_checkpoint",
    "final_acceptance",
)
APPROVAL_STATUSES: tuple[str, ...] = ("pending", "approved", "rejected", "cancelled")


def _check_approval_type(approval_type: str) -> str:
    if approval_type not in APPROVAL_TYPES:
        raise ValidationError(
            f"approval_type 非法: {approval_type!r}，可选 {', '.join(APPROVAL_TYPES)}"
        )
    return approval_type


def _check_len(value, max_len: int, field_name: str) -> None:
    if value is not None and len(str(value)) > max_len:
        raise ValidationError(f"{field_name} 长度不能超过 {max_len}")


def insert(
    conn,
    *,
    task_id,
    approval_type: str,
    execution_id=None,
    requested_by: str | None = None,
) -> Approval:
    """插入一条 pending 审批记录。"""
    _check_approval_type(approval_type)
    _check_len(requested_by, 128, "requested_by")
    row = conn.execute(
        "INSERT INTO approvals (task_id, execution_id, approval_type, status, requested_by) "
        "VALUES (%s, %s, %s, 'pending', %s) RETURNING *",
        (
            as_uuid(task_id, "task_id"),
            as_uuid(execution_id, "execution_id") if execution_id is not None else None,
            approval_type,
            requested_by,
        ),
    ).fetchone()
    return Approval.from_row(row)


def get(conn, approval_id) -> Approval | None:
    row = conn.execute(
        "SELECT * FROM approvals WHERE id = %s", (as_uuid(approval_id, "approval_id"),)
    ).fetchone()
    return Approval.from_row(row) if row else None


def get_for_update(conn, approval_id) -> Approval | None:
    row = conn.execute(
        "SELECT * FROM approvals WHERE id = %s FOR UPDATE",
        (as_uuid(approval_id, "approval_id"),),
    ).fetchone()
    return Approval.from_row(row) if row else None


def find_pending(
    conn,
    *,
    task_id,
    approval_type: str,
    execution_id=None,
) -> Approval | None:
    """查找同一 (task_id, approval_type, execution_id) 的 pending 审批（幂等创建用）。"""
    _check_approval_type(approval_type)
    row = conn.execute(
        "SELECT * FROM approvals "
        "WHERE task_id = %s AND approval_type = %s AND status = 'pending' "
        "AND execution_id IS NOT DISTINCT FROM %s "
        "ORDER BY created_at ASC, id ASC LIMIT 1",
        (
            as_uuid(task_id, "task_id"),
            approval_type,
            as_uuid(execution_id, "execution_id") if execution_id is not None else None,
        ),
    ).fetchone()
    return Approval.from_row(row) if row else None


def update_decision(
    conn,
    approval_id,
    *,
    status: str,
    decision: str,
    reviewed_by: str,
    reason: str | None = None,
    reviewed_at: datetime | None = None,
) -> Approval | None:
    """记录审批决定（仅允许 pending -> approved/rejected）。"""
    if status not in ("approved", "rejected"):
        raise ValidationError(f"审批决定状态只能是 approved / rejected: {status!r}")
    if decision != status:
        raise ValidationError("decision 必须与 status 一致")
    _check_len(reviewed_by, 128, "reviewed_by")
    row = conn.execute(
        "UPDATE approvals SET status = %s, decision = %s, reviewed_by = %s, reason = %s, "
        "reviewed_at = %s WHERE id = %s AND status = 'pending' RETURNING *",
        (
            status,
            decision,
            reviewed_by,
            reason,
            reviewed_at,
            as_uuid(approval_id, "approval_id"),
        ),
    ).fetchone()
    return Approval.from_row(row) if row else None


def cancel(conn, approval_id, *, reason: str | None = None) -> Approval | None:
    """取消 pending 审批（超时/显式取消）；不覆盖已有 reason。"""
    row = conn.execute(
        "UPDATE approvals SET status = 'cancelled', reason = COALESCE(reason, %s) "
        "WHERE id = %s AND status = 'pending' RETURNING *",
        (reason, as_uuid(approval_id, "approval_id")),
    ).fetchone()
    return Approval.from_row(row) if row else None


def list_pending(conn, *, task_id=None, limit: int = 1000) -> list[Approval]:
    sql = "SELECT * FROM approvals WHERE status = 'pending'"
    params: list[Any] = []
    if task_id is not None:
        sql += " AND task_id = %s"
        params.append(as_uuid(task_id, "task_id"))
    sql += " ORDER BY created_at ASC, id ASC LIMIT %s"
    params.append(int(limit))
    return [Approval.from_row(r) for r in conn.execute(sql, params).fetchall()]


def list_by_task(
    conn, task_id, *, status: str | None = None, limit: int = 1000
) -> list[Approval]:
    sql = "SELECT * FROM approvals WHERE task_id = %s"
    params: list[Any] = [as_uuid(task_id, "task_id")]
    if status is not None:
        if status not in APPROVAL_STATUSES:
            raise ValidationError(f"审批状态非法: {status!r}")
        sql += " AND status = %s"
        params.append(status)
    sql += " ORDER BY created_at ASC, id ASC LIMIT %s"
    params.append(int(limit))
    return [Approval.from_row(r) for r in conn.execute(sql, params).fetchall()]


def list_by_status(conn, status: str, *, limit: int = 1000) -> list[Approval]:
    if status not in APPROVAL_STATUSES:
        raise ValidationError(f"审批状态非法: {status!r}")
    rows = conn.execute(
        "SELECT * FROM approvals WHERE status = %s ORDER BY created_at ASC, id ASC LIMIT %s",
        (status, int(limit)),
    ).fetchall()
    return [Approval.from_row(r) for r in rows]
