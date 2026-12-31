"""预算门禁聚合查询（CFAP-03 §8 / CFAP-05 §7.2）。

不新增表：预算预留额复用 `executions.estimated_cost`，预留/释放生命周期
用 `execution_events`（event_type=budget_reserved / budget_released，按
`sequence_no` 代际号判定当前是否仍生效）做持久化标记；成本消耗从
`cost_ledger` 的**基准币种金额** `amount_base`（为空时回落 `amount`）汇总
（冲正为负金额，自然净额）。

终态集合复用 `state_machine.EXECUTION_FINAL_STATUSES`，避免多处硬编码漂移。
所有函数返回 Decimal（无行时为 0）。
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from ..state_machine import EXECUTION_FINAL_STATUSES
from . import as_uuid

_FINAL_EXECUTION_STATUSES: tuple[str, ...] = tuple(sorted(EXECUTION_FINAL_STATUSES))


def _final_status_clause(alias: str) -> tuple[str, list[Any]]:
    placeholders = ", ".join(["%s"] * len(_FINAL_EXECUTION_STATUSES))
    return (
        f"{alias}.status NOT IN ({placeholders})",
        list(_FINAL_EXECUTION_STATUSES),
    )


def _active_reservation_clause(alias: str = "e") -> str:
    """当前 Execution 仍存在有效预算预留（最新代际事件为 budget_reserved）。

    预约/释放事件用 `sequence_no` 记录代际号（旧数据为空按 0 处理）；
    同一代际释放后再次预留会写入更大的代际号，因此用最大代际比较
    （而非简单的 NOT EXISTS released）判定当前是否生效。
    """
    return (
        f"(SELECT MAX(COALESCE(ev.sequence_no, 0)) FROM execution_events ev "
        f" WHERE ev.execution_id = {alias}.id AND ev.event_type = 'budget_reserved') IS NOT NULL "
        f"AND COALESCE((SELECT MAX(COALESCE(ev.sequence_no, 0)) FROM execution_events ev "
        f" WHERE ev.execution_id = {alias}.id AND ev.event_type = 'budget_released'), -1) "
        f"< (SELECT MAX(COALESCE(ev.sequence_no, 0)) FROM execution_events ev "
        f" WHERE ev.execution_id = {alias}.id AND ev.event_type = 'budget_reserved')"
    )


def sum_active_reservations(conn, *, task_id=None, model_id=None) -> Decimal:
    """汇总当前仍占用的预算预留净额（未进入终态、有效预留且未释放的 Execution）。

    预留按 `estimated_cost` 计算，并扣除该 Execution 已落账的成本
    （`GREATEST(estimated_cost - execution_ledger_total, 0)`），避免同一笔
    在途消耗既被 `actual_cost` 计入又被全额预留重复计算。
    """
    final_sql, final_params = _final_status_clause("e")
    sql = (
        "SELECT COALESCE(SUM(GREATEST(e.estimated_cost - COALESCE(l.total, 0), 0)), 0) AS total "
        "FROM executions e "
        "LEFT JOIN tasks t ON t.id = e.task_id "
        "LEFT JOIN LATERAL ("
        "  SELECT COALESCE(SUM(COALESCE(cl.amount_base, cl.amount)), 0) AS total "
        "  FROM cost_ledger cl WHERE cl.execution_id = e.id"
        ") l ON TRUE "
        f"WHERE {final_sql} "
        "AND e.estimated_cost IS NOT NULL AND e.estimated_cost > 0 "
        f"AND {_active_reservation_clause('e')}"
    )
    params: list[Any] = final_params
    if task_id is not None:
        sql += " AND e.task_id = %s"
        params.append(as_uuid(task_id, "task_id"))
    if model_id is not None:
        sql += " AND COALESCE(e.model_id, t.model_id) = %s"
        params.append(as_uuid(model_id, "model_id"))
    row = conn.execute(sql, params).fetchone()
    return Decimal(str(row["total"] if row else 0))


def sum_ledger_amount(
    conn, *, task_id=None, execution_id=None, model_id=None
) -> Decimal:
    """汇总成本账本净额（含冲正负金额），统一使用基准币种 `amount_base`。

    `cost_ledger` 每行可带不同 `currency`，只有 `amount_base`（`amount *
    exchange_rate`，未设汇率时等于 `amount`）可跨币种相加。
    """
    sql = (
        "SELECT COALESCE(SUM(COALESCE(cl.amount_base, cl.amount)), 0) AS total "
        "FROM cost_ledger cl "
        "JOIN tasks t ON t.id = cl.task_id "
        "LEFT JOIN executions e ON e.id = cl.execution_id "
        "LEFT JOIN model_usages mu ON mu.id = cl.usage_id "
        "WHERE TRUE"
    )
    params: list[Any] = []
    if task_id is not None:
        sql += " AND cl.task_id = %s"
        params.append(as_uuid(task_id, "task_id"))
    if execution_id is not None:
        sql += " AND cl.execution_id = %s"
        params.append(as_uuid(execution_id, "execution_id"))
    if model_id is not None:
        sql += " AND COALESCE(mu.model_id, e.model_id, t.model_id) = %s"
        params.append(as_uuid(model_id, "model_id"))
    row = conn.execute(sql, params).fetchone()
    return Decimal(str(row["total"] if row else 0))


def list_reserved_executions(conn, *, task_id=None) -> list[dict]:
    """列出当前仍占用预算预留的 Execution（诊断/报表用）。"""
    final_sql, final_params = _final_status_clause("e")
    sql = (
        "SELECT e.id AS execution_id, e.task_id, e.model_id, e.status, e.estimated_cost "
        "FROM executions e "
        f"WHERE {final_sql} "
        "AND e.estimated_cost IS NOT NULL AND e.estimated_cost > 0 "
        f"AND {_active_reservation_clause('e')}"
    )
    params: list[Any] = final_params
    if task_id is not None:
        sql += " AND e.task_id = %s"
        params.append(as_uuid(task_id, "task_id"))
    sql += " ORDER BY e.created_at ASC, e.id ASC"
    return [dict(r) for r in conn.execute(sql, params).fetchall()]
