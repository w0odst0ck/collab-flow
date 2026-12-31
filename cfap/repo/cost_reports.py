"""Cost Ledger 统计聚合（CFAP-03 §9.4 / CFAP-05 §7.3）。

只读 `cost_ledger`（必要时 join executions / model_usages / tasks 取维度），
按白名单维度做 SQL GROUP BY；不修改任何历史账目。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from ..errors import ValidationError
from . import as_uuid

GROUP_BY_EXPRESSIONS: dict[str, str] = {
    "task": "cl.task_id",
    "execution": "cl.execution_id",
    "model": "COALESCE(mu.model_id, e.model_id, t.model_id)",
    "agent": "t.agent_id",
    "cost_type": "cl.cost_type",
    "day": "date_trunc('day', cl.created_at AT TIME ZONE 'UTC')",
    "week": "date_trunc('week', cl.created_at AT TIME ZONE 'UTC')",
    "month": "date_trunc('month', cl.created_at AT TIME ZONE 'UTC')",
}

_FROM_JOIN = (
    "FROM cost_ledger cl "
    "JOIN tasks t ON t.id = cl.task_id "
    "LEFT JOIN executions e ON e.id = cl.execution_id "
    "LEFT JOIN model_usages mu ON mu.id = cl.usage_id "
)

# 跨币种汇总使用基准币种金额（amount_base 为空时回落 amount）。
_BASE_AMOUNT_EXPR = "COALESCE(cl.amount_base, cl.amount)"
# 数量单位取决于 cost_type（llm_usage 是 tokens，其它类型可能是调用数等），
# 只有单一 cost_type 时求和才有意义，多类型时返回 NULL 并附带类型计数。
_QUANTITY_EXPR = (
    "CASE WHEN COUNT(DISTINCT cl.cost_type) = 1 "
    "THEN COALESCE(SUM(cl.quantity), 0) ELSE NULL END"
)


def _build_filters(
    *,
    task_id=None,
    execution_id=None,
    model_id=None,
    agent_id=None,
    cost_type: str | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> tuple[str, list[Any]]:
    where = " WHERE TRUE"
    params: list[Any] = []
    if task_id is not None:
        where += " AND cl.task_id = %s"
        params.append(as_uuid(task_id, "task_id"))
    if execution_id is not None:
        where += " AND cl.execution_id = %s"
        params.append(as_uuid(execution_id, "execution_id"))
    if model_id is not None:
        where += " AND COALESCE(mu.model_id, e.model_id, t.model_id) = %s"
        params.append(as_uuid(model_id, "model_id"))
    if agent_id is not None:
        where += " AND t.agent_id = %s"
        params.append(as_uuid(agent_id, "agent_id"))
    if cost_type is not None:
        where += " AND cl.cost_type = %s"
        params.append(cost_type)
    if start_at is not None:
        where += " AND cl.created_at >= %s"
        params.append(start_at)
    if end_at is not None:
        where += " AND cl.created_at < %s"
        params.append(end_at)
    return where, params


def aggregate_costs(
    conn,
    *,
    group_by: str,
    task_id=None,
    execution_id=None,
    model_id=None,
    agent_id=None,
    cost_type: str | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
    limit: int = 10000,
) -> list[dict]:
    """按 group_by 维度（白名单）聚合 cost_ledger。"""
    expr = GROUP_BY_EXPRESSIONS.get(group_by)
    if expr is None:
        raise ValidationError(
            f"不支持的成本报表维度: {group_by!r}，可选 {', '.join(GROUP_BY_EXPRESSIONS)}"
        )
    where, params = _build_filters(
        task_id=task_id,
        execution_id=execution_id,
        model_id=model_id,
        agent_id=agent_id,
        cost_type=cost_type,
        start_at=start_at,
        end_at=end_at,
    )
    sql = (
        f"SELECT {expr} AS bucket, COUNT(*) AS entry_count, "
        f"COALESCE(SUM({_BASE_AMOUNT_EXPR}), 0) AS amount, "
        f"{_QUANTITY_EXPR} AS quantity, "
        "COUNT(DISTINCT cl.cost_type) AS cost_type_count "
        f"{_FROM_JOIN}{where} "
        f"GROUP BY {expr} ORDER BY bucket ASC NULLS LAST LIMIT %s"
    )
    params.append(int(limit))
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def totals(
    conn,
    *,
    task_id=None,
    execution_id=None,
    model_id=None,
    agent_id=None,
    cost_type: str | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> dict:
    """整体合计（不分组）。"""
    where, params = _build_filters(
        task_id=task_id,
        execution_id=execution_id,
        model_id=model_id,
        agent_id=agent_id,
        cost_type=cost_type,
        start_at=start_at,
        end_at=end_at,
    )
    row = conn.execute(
        f"SELECT COUNT(*) AS entry_count, "
        f"COALESCE(SUM({_BASE_AMOUNT_EXPR}), 0) AS amount, "
        f"{_QUANTITY_EXPR} AS quantity, "
        "COUNT(DISTINCT cl.cost_type) AS cost_type_count, "
        "BOOL_OR(cl.currency IS NULL) AS has_null_currency "
        f"{_FROM_JOIN}{where}",
        params,
    ).fetchone()
    if not row:
        return {
            "entry_count": 0,
            "amount": 0,
            "quantity": 0,
            "cost_type_count": 0,
            "has_null_currency": False,
        }
    result = dict(row)
    result["has_null_currency"] = bool(result.get("has_null_currency"))
    return result


def quantity_by_cost_type(
    conn,
    *,
    task_id=None,
    execution_id=None,
    model_id=None,
    agent_id=None,
    cost_type: str | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> dict[str, Any]:
    """按 cost_type 分组返回数量合计，避免不同单位的 quantity 直接相加。"""
    where, params = _build_filters(
        task_id=task_id,
        execution_id=execution_id,
        model_id=model_id,
        agent_id=agent_id,
        cost_type=cost_type,
        start_at=start_at,
        end_at=end_at,
    )
    rows = conn.execute(
        f"SELECT cl.cost_type, COALESCE(SUM(cl.quantity), 0) AS quantity "
        f"{_FROM_JOIN}{where} GROUP BY cl.cost_type ORDER BY cl.cost_type ASC",
        params,
    ).fetchall()
    return {r["cost_type"]: r["quantity"] for r in rows}


def distinct_currencies(
    conn,
    *,
    task_id=None,
    execution_id=None,
    model_id=None,
    agent_id=None,
    cost_type: str | None = None,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> list[str]:
    where, params = _build_filters(
        task_id=task_id,
        execution_id=execution_id,
        model_id=model_id,
        agent_id=agent_id,
        cost_type=cost_type,
        start_at=start_at,
        end_at=end_at,
    )
    rows = conn.execute(
        f"SELECT DISTINCT cl.currency {_FROM_JOIN}{where} "
        "AND cl.currency IS NOT NULL ORDER BY cl.currency ASC",
        params,
    ).fetchall()
    return [r["currency"] for r in rows]
