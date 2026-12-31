"""model_usages / cost_ledger 仓储（CFAP-02 §3.10-3.11、§6.2）。

约束：
- `cost_ledger` 追加写入，不做 UPDATE / DELETE（DDL 中有 append-only 触发器兜底）。
- 成本纠错使用冲正记录（负金额条目），不修改历史账目。
- 幂等键：`usage_id + cost_type + pricing_version`（或调用方显式传入）。
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from typing import Any

from ..db import utcnow
from ..errors import IdempotencyConflict, NotFoundError, ValidationError
from ..models import USAGE_SOURCES, CostLedgerEntry, ModelUsage
from . import as_uuid, jsonb
from .events import append_task_event


def _decimal(value, field_name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        result = value
    else:
        try:
            result = Decimal(str(value))
        except Exception as exc:
            raise ValidationError(f"{field_name} 不是合法数值: {value!r}") from exc
    if not result.is_finite():
        raise ValidationError(f"{field_name} 必须是有限数值: {value!r}")
    return result


def _check_len(value, max_len: int, field_name: str) -> None:
    if value is not None and len(str(value)) > max_len:
        raise ValidationError(f"{field_name} 长度不能超过 {max_len}")


# ---------------------------------------------------------------------------
# model_usages
# ---------------------------------------------------------------------------


def insert_model_usage(
    conn,
    execution_id,
    *,
    model_id=None,
    provider: str | None = None,
    provider_request_id: str | None = None,
    input_tokens: int = 0,
    output_tokens: int = 0,
    cached_input_tokens: int = 0,
    usage_source: str = "unknown",
    raw_usage: Mapping[str, Any] | None = None,
    occurred_at: datetime | None = None,
) -> ModelUsage:
    """记录一次模型用量（CFAP-02 §3.10）。"""
    if usage_source not in USAGE_SOURCES:
        raise ValidationError(f"usage_source 非法: {usage_source!r}，可选 {USAGE_SOURCES}")
    for name, value in (
        ("input_tokens", input_tokens),
        ("output_tokens", output_tokens),
        ("cached_input_tokens", cached_input_tokens),
    ):
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValidationError(f"{name} 必须是非负整数: {value!r}")
    _check_len(provider, 64, "provider")
    _check_len(provider_request_id, 255, "provider_request_id")
    row = conn.execute(
        "INSERT INTO model_usages "
        "(execution_id, model_id, provider, provider_request_id, input_tokens, output_tokens, "
        " cached_input_tokens, usage_source, raw_usage, occurred_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING *",
        (
            as_uuid(execution_id, "execution_id"),
            as_uuid(model_id, "model_id") if model_id is not None else None,
            provider,
            provider_request_id,
            int(input_tokens),
            int(output_tokens),
            int(cached_input_tokens),
            usage_source,
            jsonb(dict(raw_usage or {})),
            occurred_at or utcnow(),
        ),
    ).fetchone()
    return ModelUsage.from_row(row)


def get_model_usage(conn, usage_id) -> ModelUsage | None:
    row = conn.execute(
        "SELECT * FROM model_usages WHERE id = %s", (as_uuid(usage_id, "usage_id"),)
    ).fetchone()
    return ModelUsage.from_row(row) if row else None


def get_model_usage_by_provider_request_id(
    conn, execution_id, provider_request_id: str
) -> ModelUsage | None:
    """按 (execution_id, provider_request_id) 精确查单条用量（M-9 去重热路径）。

    不依赖全表扫描；`provider_request_id` 为空时直接返回 None。
    """
    if not isinstance(provider_request_id, str) or not provider_request_id:
        return None
    row = conn.execute(
        "SELECT * FROM model_usages WHERE execution_id = %s AND provider_request_id = %s LIMIT 1",
        (as_uuid(execution_id, "execution_id"), provider_request_id),
    ).fetchone()
    return ModelUsage.from_row(row) if row else None


def list_model_usages(conn, *, execution_id=None, model_id=None, limit: int = 200) -> list[ModelUsage]:
    where: list[str] = []
    params: list[Any] = []
    if execution_id is not None:
        where.append("execution_id = %s")
        params.append(as_uuid(execution_id, "execution_id"))
    if model_id is not None:
        where.append("model_id = %s")
        params.append(as_uuid(model_id, "model_id"))
    sql = "SELECT * FROM model_usages"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY occurred_at ASC, created_at ASC, id ASC LIMIT %s"
    params.append(limit)
    return [ModelUsage.from_row(r) for r in conn.execute(sql, params).fetchall()]


# ---------------------------------------------------------------------------
# cost_ledger
# ---------------------------------------------------------------------------


def derive_idempotency_key(usage_id, cost_type: str, pricing_version: str | None) -> str:
    """CFAP-02 §6.2：成本落账幂等键 = usage_id + cost_type + pricing_version。"""
    usage = as_uuid(usage_id, "usage_id")
    return f"{usage}:{cost_type}:{pricing_version or 'unspecified'}"


def record_cost_entry(
    conn,
    *,
    task_id,
    cost_type: str,
    amount,
    execution_id=None,
    usage_id=None,
    quantity=0,
    unit_price=None,
    currency: str | None = None,
    exchange_rate=None,
    amount_base=None,
    pricing_version: str | None = None,
    idempotency_key: str | None = None,
) -> tuple[CostLedgerEntry, bool]:
    """追加一条成本账目（幂等）。

    返回 (entry, created)：幂等键已存在时返回已有条目且 created=False。
    """
    if not isinstance(cost_type, str) or not cost_type:
        raise ValidationError("cost_type 必须是非空字符串")
    _check_len(cost_type, 32, "cost_type")
    _check_len(currency, 8, "currency")
    _check_len(pricing_version, 64, "pricing_version")
    amount_d = _decimal(amount, "amount")
    if amount_d is None:
        raise ValidationError("amount 不能为空")
    quantity_d = _decimal(quantity, "quantity")
    unit_price_d = _decimal(unit_price, "unit_price")
    exchange_rate_d = _decimal(exchange_rate, "exchange_rate")
    amount_base_d = _decimal(amount_base, "amount_base")
    task_uuid = as_uuid(task_id, "task_id")

    if idempotency_key is None:
        if usage_id is None:
            raise ValidationError("未提供 idempotency_key 时必须提供 usage_id 用于推导幂等键")
        idempotency_key = derive_idempotency_key(usage_id, cost_type, pricing_version)
    # 推导键最长 36(uuid) + 1 + 32(cost_type) + 1 + 64(pricing_version) = 134，
    # 与 cost_ledger.idempotency_key VARCHAR(255) 对齐
    _check_len(idempotency_key, 255, "idempotency_key")

    row = conn.execute(
        "INSERT INTO cost_ledger "
        "(task_id, execution_id, usage_id, cost_type, quantity, unit_price, amount, currency, "
        " exchange_rate, amount_base, pricing_version, idempotency_key) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (idempotency_key) DO NOTHING RETURNING *",
        (
            task_uuid,
            as_uuid(execution_id, "execution_id") if execution_id is not None else None,
            as_uuid(usage_id, "usage_id") if usage_id is not None else None,
            cost_type,
            quantity_d,
            unit_price_d,
            amount_d,
            currency,
            exchange_rate_d,
            amount_base_d,
            pricing_version,
            idempotency_key,
        ),
    ).fetchone()
    if row:
        return CostLedgerEntry.from_row(row), True
    existing = get_cost_entry_by_key(conn, idempotency_key)
    if existing is None:  # 理论上不可达
        raise ValidationError(f"成本落账幂等冲突但未找到已有条目: {idempotency_key}")
    # 幂等键全局唯一：命中但归属（task_id / cost_type / amount）不一致视为冲突，
    # 与 ExecutionManager.create_execution 的幂等契约保持一致。
    if (
        existing.task_id != task_uuid
        or existing.cost_type != cost_type
        or existing.amount != amount_d
    ):
        raise IdempotencyConflict(
            f"idempotency_key {idempotency_key!r} 已被其它成本条目占用"
            f"（task_id={existing.task_id}, cost_type={existing.cost_type}, amount={existing.amount}）"
        )
    return existing, False


def get_cost_entry(conn, ledger_id) -> CostLedgerEntry | None:
    row = conn.execute(
        "SELECT * FROM cost_ledger WHERE id = %s", (as_uuid(ledger_id, "ledger_id"),)
    ).fetchone()
    return CostLedgerEntry.from_row(row) if row else None


def get_cost_entry_by_key(conn, idempotency_key: str) -> CostLedgerEntry | None:
    row = conn.execute(
        "SELECT * FROM cost_ledger WHERE idempotency_key = %s", (idempotency_key,)
    ).fetchone()
    return CostLedgerEntry.from_row(row) if row else None


def list_cost_entries(conn, *, task_id=None, execution_id=None, limit: int = 200) -> list[CostLedgerEntry]:
    where: list[str] = []
    params: list[Any] = []
    if task_id is not None:
        where.append("task_id = %s")
        params.append(as_uuid(task_id, "task_id"))
    if execution_id is not None:
        where.append("execution_id = %s")
        params.append(as_uuid(execution_id, "execution_id"))
    sql = "SELECT * FROM cost_ledger"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY created_at ASC, id ASC LIMIT %s"
    params.append(limit)
    return [CostLedgerEntry.from_row(r) for r in conn.execute(sql, params).fetchall()]


def reverse_cost_entry(
    conn, ledger_id, *, reason: str | None = None, idempotency_key: str | None = None
) -> tuple[CostLedgerEntry, bool]:
    """成本冲正：追加一条负金额条目，不修改原账目（CFAP-02 §3.11）。

    `reason` 会随冲正事件持久化到 task_events（event_type='cost_reversed'）作为审计记录；
    cost_ledger 表本身没有备注列（保持与 CFAP-02 表结构一致）。
    """
    original = get_cost_entry(conn, ledger_id)
    if original is None:
        raise NotFoundError(f"成本账目不存在: {ledger_id}")
    key = idempotency_key or f"reversal:{original.id}"
    entry, created = record_cost_entry(
        conn,
        task_id=original.task_id,
        execution_id=original.execution_id,
        usage_id=original.usage_id,
        cost_type="reversal",
        quantity=-(original.quantity if original.quantity is not None else Decimal(0)),
        unit_price=original.unit_price,
        amount=-(original.amount or Decimal(0)),
        currency=original.currency,
        exchange_rate=original.exchange_rate,
        amount_base=(-original.amount_base) if original.amount_base is not None else None,
        pricing_version=original.pricing_version,
        idempotency_key=key,
    )
    if created:
        append_task_event(
            conn,
            original.task_id,
            "cost_reversed",
            from_status=None,
            to_status=None,
            event_data={
                "original_ledger_id": original.id,
                "reversal_ledger_id": entry.id,
                "amount": entry.amount,
                "reason": reason,
            },
        )
    return entry, created
