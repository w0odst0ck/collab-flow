"""CostManager —— 模型用量与执行成本统一管理（CFAP-03 §9 / CFAP-05 §7.3）。

能力：
- 模型用量记录（`model_usages`，`usage_source` 保留来源标记）
- 成本计算：`tokens / divisor * 单价`，单价取 `models.input_price / output_price`
  （默认按每百万 Token 计价；`models.config.pricing.unit` 显式给出时按该单位换算，
  与 ModelRouter 的 pricing_unit 归一化保持一致）
- Cost Ledger 落账（追加写入 + 幂等键 `usage_id + cost_type + pricing_version`）
- 执行成本 / 任务成本查询、历史成本对账、按维度统计报表
- 成本异常告警（返回告警 dict + logging.warning，不启外部推送）
- 更新 `executions.actual_cost` 与 `tasks.actual_cost`（已有列，不改 schema）

定价版本：`pricing["version"]` > `models.config["pricing_version"]` > "v1"
（与 ModelRouter 缺省值一致）。`pricing` 构造参数还支持 `models` 覆盖表，
按 model_id / name / model_name 覆盖单价，以及 `currency` / `exchange_rate`。
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any
from uuid import UUID

from .db import transaction, utcnow
from .errors import NotFoundError, ValidationError
from .models import CostLedgerEntry, ModelUsage, jsonable
from .repo import as_uuid
from .repo import budget as budget_repo
from .repo import cost as cost_repo
from .repo import cost_reports as cost_reports_repo
from .repo import executions as executions_repo
from .repo import models as models_repo
from .repo import tasks as tasks_repo

logger = logging.getLogger(__name__)

__all__ = [
    "COST_TYPE_LLM_USAGE",
    "DEFAULT_PRICING_UNIT",
    "DEFAULT_PRICING_VERSION",
    "ENV_EXECUTION_ALERT_THRESHOLD",
    "CostManager",
]

DEFAULT_PRICING_VERSION = "v1"
# 任务书口径：cost = input_tokens/1e6 * input_price + output_tokens/1e6 * output_price
DEFAULT_PRICING_UNIT = "per_1m_tokens"
COST_TYPE_LLM_USAGE = "llm_usage"
ENV_EXECUTION_ALERT_THRESHOLD = "CFAP_COST_ALERT_EXECUTION"

_PRICING_UNIT_DIVISORS: dict[str, Decimal] = {
    "per_token": Decimal(1),
    "per_1k_tokens": Decimal(1000),
    "per_10k_tokens": Decimal(10_000),
    "per_100k_tokens": Decimal(100_000),
    "per_1m_tokens": Decimal(1_000_000),
}

_PRICING_UNIT_ALIASES: dict[str, str] = {
    "per_token": "per_token",
    "token": "per_token",
    "tokens": "per_token",
    "per_1_token": "per_token",
    "per_1k_tokens": "per_1k_tokens",
    "per_1k": "per_1k_tokens",
    "per_1000_tokens": "per_1k_tokens",
    "per_1000": "per_1k_tokens",
    "per_10k_tokens": "per_10k_tokens",
    "per_10k": "per_10k_tokens",
    "per_10000_tokens": "per_10k_tokens",
    "per_100k_tokens": "per_100k_tokens",
    "per_100k": "per_100k_tokens",
    "per_100000_tokens": "per_100k_tokens",
    "per_1m_tokens": "per_1m_tokens",
    "per_1m": "per_1m_tokens",
    "per_1000k_tokens": "per_1m_tokens",
    "per_1000k": "per_1m_tokens",
    "per_million_tokens": "per_1m_tokens",
    "million_tokens": "per_1m_tokens",
}

# cost_ledger.amount NUMERIC(24,12)
_AMOUNT_QUANT = Decimal("0.000000000001")
# executions.estimated_cost / tasks.actual_cost NUMERIC(18,8)
_ESTIMATE_QUANT = Decimal("0.00000001")

_KNOWN_FILTER_KEYS = {
    "task_id",
    "execution_id",
    "model_id",
    "agent_id",
    "cost_type",
    "start_at",
    "end_at",
    "start",
    "end",
    "from",
    "to",
    "period",
    "granularity",
    "group_by",
    "limit",
}

_PERIOD_ALIASES = {
    "day": "day",
    "daily": "day",
    "week": "week",
    "weekly": "week",
    "month": "month",
    "monthly": "month",
}


def _to_decimal(value, field_name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, bool):
        raise ValidationError(f"{field_name} 不是合法数值: {value!r}")
    else:
        try:
            result = Decimal(str(value))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise ValidationError(f"{field_name} 不是合法数值: {value!r}") from exc
    if not result.is_finite():
        raise ValidationError(f"{field_name} 必须是有限数值: {value!r}")
    return result


def _nonneg_int(value, field_name: str) -> int:
    if value is None:
        return 0
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValidationError(f"{field_name} 必须是非负整数: {value!r}")
    return value


def _fmt_amount(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value.quantize(_AMOUNT_QUANT, rounding=ROUND_HALF_UP), "f")


def _fmt_estimate(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value.quantize(_ESTIMATE_QUANT, rounding=ROUND_HALF_UP), "f")


def _fmt_price(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value, "f")


def _normalize_pricing_unit(unit) -> tuple[str, Decimal]:
    """把 pricing_unit 归一化为 (规范单位名, 除数)；缺省 per_1m_tokens。

    M-22：未知单位不能静默回落到默认单位（会按错误量级计费，金融数据
    fail-open），改为抛 `ValidationError`，与其它非法配置处理一致。
    """
    if not isinstance(unit, str) or not unit.strip():
        return DEFAULT_PRICING_UNIT, _PRICING_UNIT_DIVISORS[DEFAULT_PRICING_UNIT]
    key = unit.strip().lower().replace("-", "_").replace(" ", "_")
    canonical = _PRICING_UNIT_ALIASES.get(key)
    if canonical is None:
        raise ValidationError(
            f"未知 pricing_unit: {unit!r}，可选 {', '.join(sorted(_PRICING_UNIT_DIVISORS))}"
        )
    return canonical, _PRICING_UNIT_DIVISORS[canonical]


def _parse_datetime(value, field_name: str) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValidationError(f"{field_name} 不是合法时间: {value!r}") from exc
    else:
        raise ValidationError(f"{field_name} 必须是 datetime 或 ISO 字符串: {value!r}")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _bucket_to_str(bucket) -> str | None:
    if bucket is None:
        return None
    if isinstance(bucket, datetime):
        return bucket.date().isoformat()
    if isinstance(bucket, UUID):
        return str(bucket)
    return str(bucket)


class CostManager:
    def __init__(self, conn, *, pricing=None):
        if pricing is not None and not isinstance(pricing, Mapping):
            raise ValidationError("pricing 必须是 mapping 或 None")
        self.conn = conn
        self.pricing = dict(pricing or {})

    # ------------------------------------------------------------------ 定价
    def _model_pricing(self, model) -> dict:
        """解析模型定价：pricing 覆盖 > models.config > models 列 > 默认。"""
        cfg = dict(model.config or {})
        config_pricing = cfg.get("pricing") if isinstance(cfg.get("pricing"), Mapping) else {}
        overrides = self.pricing.get("models")
        override: dict = {}
        if isinstance(overrides, Mapping):
            for key in (str(model.id), model.name, model.model_name):
                if key and isinstance(overrides.get(key), Mapping):
                    override = dict(overrides[key])
                    break

        def _pick(*keys):
            for source in (override, config_pricing):
                for key in keys:
                    value = source.get(key)
                    if value is not None:
                        return value
            return None

        def _pick_global(key):
            value = self.pricing.get(key)
            return value

        input_price = _pick("input_price", "input")
        if input_price is None:
            input_price = model.input_price
        output_price = _pick("output_price", "output")
        if output_price is None:
            output_price = model.output_price
        unit_raw = _pick("unit", "pricing_unit")
        if unit_raw is None:
            unit_raw = cfg.get("pricing_unit") or _pick_global("unit") or DEFAULT_PRICING_UNIT
        pricing_version = _pick("pricing_version", "version")
        if pricing_version is None:
            pricing_version = cfg.get("pricing_version") or _pick_global("version")
        pricing_version = str(pricing_version or DEFAULT_PRICING_VERSION)
        currency = _pick("currency")
        if currency is None:
            currency = model.currency or cfg.get("currency") or _pick_global("currency")
        exchange_rate = _pick("exchange_rate")
        if exchange_rate is None:
            exchange_rate = _pick_global("exchange_rate")
        return {
            "input_price": input_price,
            "output_price": output_price,
            "unit_raw": unit_raw,
            "pricing_version": pricing_version,
            "currency": currency,
            "exchange_rate": exchange_rate,
        }

    # ------------------------------------------------------------------ 成本计算
    def _usage_fields(self, usage) -> dict:
        if isinstance(usage, ModelUsage):
            return {
                "model_id": usage.model_id,
                "input_tokens": usage.input_tokens or 0,
                "output_tokens": usage.output_tokens or 0,
                "cached_input_tokens": usage.cached_input_tokens or 0,
                "provider": usage.provider,
                "usage_source": usage.usage_source,
            }
        if isinstance(usage, Mapping):
            return {
                "model_id": usage.get("model_id"),
                "input_tokens": _nonneg_int(usage.get("input_tokens"), "input_tokens"),
                "output_tokens": _nonneg_int(usage.get("output_tokens"), "output_tokens"),
                "cached_input_tokens": _nonneg_int(
                    usage.get("cached_input_tokens"), "cached_input_tokens"
                ),
                "provider": usage.get("provider"),
                "usage_source": usage.get("usage_source"),
            }
        raise ValidationError("usage 必须是 ModelUsage 或 mapping")

    def _compute_cost(self, usage, *, model_cache: dict | None = None) -> dict:
        """内部：返回含 Decimal 的成本明细（不落库）。

        `model_cache` 给定同一个 dict 时复用已查到的模型（M-23：避免批量
        对账时按 usage 逐条查 `models` 的 N+1）。
        """
        fields = self._usage_fields(usage)
        input_tokens = fields["input_tokens"]
        output_tokens = fields["output_tokens"]
        cached_tokens = fields["cached_input_tokens"]
        result: dict[str, Any] = {
            "model_id": None,
            "model_name": None,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cached_input_tokens": cached_tokens,
            "input_price": None,
            "output_price": None,
            "input_cost": None,
            "output_cost": None,
            "amount": None,
            "currency": None,
            "pricing_version": str(self.pricing.get("version") or DEFAULT_PRICING_VERSION),
            "pricing_unit": DEFAULT_PRICING_UNIT,
            "exchange_rate": None,
            "amount_base": None,
            "known": False,
            "reason": "model_missing",
            "cost_type": COST_TYPE_LLM_USAGE,
        }
        model_id = fields["model_id"]
        if model_id is None:
            return result
        model_key = str(model_id)
        if model_cache is not None and model_key in model_cache:
            model = model_cache[model_key]
        else:
            model = models_repo.get_model(self.conn, model_id)
            if model_cache is not None:
                model_cache[model_key] = model
        if model is None:
            return result

        resolved = self._model_pricing(model)
        input_price = _to_decimal(resolved["input_price"], "input_price")
        output_price = _to_decimal(resolved["output_price"], "output_price")
        unit, divisor = _normalize_pricing_unit(resolved["unit_raw"])
        rate = _to_decimal(resolved["exchange_rate"], "exchange_rate")
        if rate is not None and rate <= 0:
            raise ValidationError(f"exchange_rate 必须大于 0: {resolved['exchange_rate']!r}")

        result.update(
            {
                "model_id": model.id,
                "model_name": model.name,
                "input_price": input_price,
                "output_price": output_price,
                "currency": resolved["currency"],
                "pricing_version": resolved["pricing_version"],
                "pricing_unit": unit,
                "exchange_rate": rate,
            }
        )

        known = True
        reason = "ok"
        if input_price is None and output_price is None:
            known = False
            reason = "pricing_missing"
        elif input_tokens > 0 and input_price is None:
            known = False
            reason = "input_price_missing"
        elif output_tokens > 0 and output_price is None:
            known = False
            reason = "output_price_missing"
        if not known:
            result["known"] = False
            result["reason"] = reason
            return result

        input_cost = (
            (Decimal(input_tokens) / divisor) * input_price
            if input_price is not None
            else Decimal(0)
        )
        output_cost = (
            (Decimal(output_tokens) / divisor) * output_price
            if output_price is not None
            else Decimal(0)
        )
        # M-18：cost_ledger.amount / amount_base 是 NUMERIC(24,12)，计算与落账
        # 统一量化到 12 位小数，保证幂等重试比较与对账期望值完全一致。
        amount = (input_cost + output_cost).quantize(
            _AMOUNT_QUANT, rounding=ROUND_HALF_UP
        )
        amount_base = (
            amount * rate if rate is not None else amount
        ).quantize(_AMOUNT_QUANT, rounding=ROUND_HALF_UP)
        result.update(
            {
                "input_cost": input_cost,
                "output_cost": output_cost,
                "amount": amount,
                "amount_base": amount_base,
                "known": True,
                "reason": "ok",
            }
        )
        return result

    def _format_cost(self, raw: Mapping[str, Any]) -> dict:
        return {
            "model_id": str(raw["model_id"]) if raw.get("model_id") is not None else None,
            "model_name": raw.get("model_name"),
            "input_tokens": raw["input_tokens"],
            "output_tokens": raw["output_tokens"],
            "cached_input_tokens": raw.get("cached_input_tokens", 0),
            "input_price": _fmt_price(raw.get("input_price")),
            "output_price": _fmt_price(raw.get("output_price")),
            "input_cost": _fmt_amount(raw.get("input_cost")),
            "output_cost": _fmt_amount(raw.get("output_cost")),
            "amount": _fmt_amount(raw.get("amount")),
            "currency": raw.get("currency"),
            "pricing_version": raw.get("pricing_version"),
            "pricing_unit": raw.get("pricing_unit"),
            "exchange_rate": _fmt_price(raw.get("exchange_rate")),
            "amount_base": _fmt_amount(raw.get("amount_base")),
            "known": bool(raw.get("known")),
            "reason": raw.get("reason"),
            "cost_type": raw.get("cost_type") or COST_TYPE_LLM_USAGE,
        }

    def calculate_cost(self, usage) -> dict:
        """按模型单价计算一次用量的成本；缺失价格时 `known=False` / `amount=None`。"""
        return self._format_cost(self._compute_cost(usage))

    # ------------------------------------------------------------------ 落账
    def _cost_raw_from_mapping(self, cost: Mapping[str, Any]) -> dict:
        raw = dict(cost)
        known = raw.get("known")
        amount = _to_decimal(raw.get("amount"), "amount")
        if known is None:
            known = amount is not None
        raw["known"] = bool(known)
        raw["amount"] = amount
        raw["amount_base"] = _to_decimal(raw.get("amount_base"), "amount_base")
        raw["exchange_rate"] = _to_decimal(raw.get("exchange_rate"), "exchange_rate")
        raw["input_price"] = _to_decimal(raw.get("input_price"), "input_price")
        raw["output_price"] = _to_decimal(raw.get("output_price"), "output_price")
        raw["input_cost"] = _to_decimal(raw.get("input_cost"), "input_cost")
        raw["output_cost"] = _to_decimal(raw.get("output_cost"), "output_cost")
        raw.setdefault("cost_type", COST_TYPE_LLM_USAGE)
        raw.setdefault("pricing_version", self.pricing.get("version") or DEFAULT_PRICING_VERSION)
        raw.setdefault("input_tokens", 0)
        raw.setdefault("output_tokens", 0)
        return raw

    def _write_ledger_raw(
        self,
        raw: Mapping[str, Any],
        *,
        task_id,
        execution_id=None,
        usage_id=None,
        idempotency_key: str | None = None,
    ) -> CostLedgerEntry:
        amount = raw.get("amount")
        if amount is None or not raw.get("known", True):
            raise ValidationError(
                f"成本未知（{raw.get('reason') or 'pricing_missing'}），不能落账"
            )
        amount = _to_decimal(amount, "amount")
        if amount is None:
            raise ValidationError("amount 不能为空")
        amount = amount.quantize(_AMOUNT_QUANT, rounding=ROUND_HALF_UP)
        cost_type = raw.get("cost_type") or COST_TYPE_LLM_USAGE
        pricing_version = raw.get("pricing_version")
        quantity = raw.get("quantity")
        if quantity is None:
            input_tokens = int(raw.get("input_tokens") or 0)
            output_tokens = int(raw.get("output_tokens") or 0)
            quantity = Decimal(input_tokens + output_tokens)
        else:
            quantity = _to_decimal(quantity, "quantity") or Decimal(0)
        unit_price = raw.get("unit_price")
        if unit_price is None:
            unit_price = (amount / quantity) if quantity > 0 else Decimal(0)
        else:
            unit_price = _to_decimal(unit_price, "unit_price")
        exchange_rate = _to_decimal(raw.get("exchange_rate"), "exchange_rate")
        amount_base = _to_decimal(raw.get("amount_base"), "amount_base")
        if amount_base is None:
            amount_base = amount * exchange_rate if exchange_rate is not None else amount
        amount_base = amount_base.quantize(_AMOUNT_QUANT, rounding=ROUND_HALF_UP)
        key = idempotency_key or raw.get("idempotency_key")
        if key is None:
            if usage_id is None:
                raise ValidationError("未提供 usage_id 时必须提供 idempotency_key")
            key = cost_repo.derive_idempotency_key(usage_id, cost_type, pricing_version)
        entry, _created = cost_repo.record_cost_entry(
            self.conn,
            task_id=task_id,
            execution_id=execution_id,
            usage_id=usage_id,
            cost_type=cost_type,
            amount=amount,
            quantity=quantity,
            unit_price=unit_price,
            currency=raw.get("currency"),
            exchange_rate=exchange_rate,
            amount_base=amount_base,
            pricing_version=pricing_version,
            idempotency_key=key,
        )
        self._refresh_actual_costs(task_id, execution_id)
        return entry

    def write_ledger(
        self,
        cost,
        *,
        task_id,
        execution_id=None,
        usage_id=None,
        idempotency_key: str | None = None,
    ) -> CostLedgerEntry:
        """把成本写入 Cost Ledger（幂等；已存在同键条目时返回已有条目）。"""
        if isinstance(cost, Mapping):
            raw = self._cost_raw_from_mapping(cost)
        else:
            amount = _to_decimal(cost, "amount")
            raw = {
                "known": amount is not None,
                "amount": amount,
                "reason": "ok" if amount is not None else "pricing_missing",
                "cost_type": COST_TYPE_LLM_USAGE,
                "pricing_version": self.pricing.get("version") or DEFAULT_PRICING_VERSION,
                "input_tokens": 0,
                "output_tokens": 0,
            }
        task_uuid = as_uuid(task_id, "task_id")
        with transaction(self.conn):
            if tasks_repo.get(self.conn, task_uuid) is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            if execution_id is not None:
                execution = executions_repo.get(self.conn, execution_id)
                if execution is None:
                    raise NotFoundError(f"Execution 不存在: {execution_id}")
                if execution.task_id != task_uuid:
                    raise ValidationError("execution_id 必须属于该 task_id")
            return self._write_ledger_raw(
                raw,
                task_id=task_uuid,
                execution_id=execution_id,
                usage_id=usage_id,
                idempotency_key=idempotency_key,
            )

    def _refresh_actual_costs(self, task_id, execution_id=None) -> None:
        """把 ledger 净额同步到 executions.actual_cost / tasks.actual_cost（幂等）。"""
        if execution_id is not None:
            execution = executions_repo.get(self.conn, execution_id)
            if execution is not None:
                exec_total = budget_repo.sum_ledger_amount(
                    self.conn, execution_id=execution.id
                )
                if exec_total < 0:
                    exec_total = Decimal(0)
                executions_repo.update_fields(
                    self.conn, execution.id, {"actual_cost": exec_total}
                )
        task_total = budget_repo.sum_ledger_amount(self.conn, task_id=task_id)
        if task_total < 0:
            task_total = Decimal(0)
        tasks_repo.update_fields(
            self.conn, task_id, {"actual_cost": task_total, "updated_at": utcnow()}
        )

    # ------------------------------------------------------------------ 用量记录
    def _finalize_usage(self, usage_row: ModelUsage, execution) -> dict:
        raw = self._compute_cost(usage_row)
        cost = self._format_cost(raw)
        entry = None
        if raw.get("known") and raw.get("amount") is not None:
            entry = self._write_ledger_raw(
                raw,
                task_id=execution.task_id,
                execution_id=execution.id,
                usage_id=usage_row.id,
            )
        else:
            logger.warning(
                "模型用量无法计算成本（记为待核算）: usage_id=%s model_id=%s reason=%s",
                usage_row.id,
                raw.get("model_id"),
                raw.get("reason"),
            )
        if entry is not None:
            logger.info(
                "成本落账: usage_id=%s execution_id=%s task_id=%s amount=%s ledger_entry_id=%s",
                usage_row.id,
                execution.id,
                execution.task_id,
                entry.amount,
                entry.id,
            )
        return {"cost": cost, "ledger_entry": entry}

    def record_usage(self, usage) -> ModelUsage:
        """记录模型用量并立即计算成本、写 Cost Ledger（幂等）。

        `usage` 可以是 mapping 或已存在的 ModelUsage：
        - mapping：插入 model_usages，然后计算成本并落账；
        - ModelUsage 且带 id：不重复插入，只补算成本/落账；
        - provider_request_id 已存在时返回已有用量（不重复插入）。
        """
        if isinstance(usage, ModelUsage) and usage.id is not None:
            self.process_usage(usage)
            return usage
        if isinstance(usage, ModelUsage):
            data = {
                "execution_id": usage.execution_id,
                "model_id": usage.model_id,
                "provider": usage.provider,
                "provider_request_id": usage.provider_request_id,
                "input_tokens": usage.input_tokens,
                "output_tokens": usage.output_tokens,
                "cached_input_tokens": usage.cached_input_tokens,
                "usage_source": usage.usage_source,
                "raw_usage": usage.raw_usage,
                "occurred_at": usage.occurred_at,
            }
        elif isinstance(usage, Mapping):
            data = dict(usage)
        else:
            raise ValidationError("usage 必须是 mapping 或 ModelUsage")
        if data.get("execution_id") is None:
            raise ValidationError("record_usage 需要 execution_id")
        usage_source = data.get("usage_source") or "unknown"

        with transaction(self.conn):
            execution = executions_repo.get(self.conn, data["execution_id"])
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {data['execution_id']}")
            provider_request_id = data.get("provider_request_id")
            if provider_request_id:
                existing = cost_repo.get_model_usage_by_provider_request_id(
                    self.conn, execution.id, provider_request_id
                )
                if existing is not None:
                    self._finalize_usage(existing, execution)
                    return existing
            model_id = data.get("model_id")
            if model_id is None:
                model_id = execution.model_id
            usage_row = cost_repo.insert_model_usage(
                self.conn,
                execution.id,
                model_id=model_id,
                provider=data.get("provider"),
                provider_request_id=provider_request_id,
                input_tokens=data.get("input_tokens", 0),
                output_tokens=data.get("output_tokens", 0),
                cached_input_tokens=data.get("cached_input_tokens", 0),
                usage_source=usage_source,
                raw_usage=data.get("raw_usage"),
                occurred_at=data.get("occurred_at"),
            )
            self._finalize_usage(usage_row, execution)
            return usage_row

    def process_usage(self, usage) -> dict:
        """对已落库的用量补算成本并落账（幂等）；供 EventWorker 等调用。"""
        if isinstance(usage, ModelUsage):
            usage_row = usage
            if usage_row.id is None:
                raise ValidationError("process_usage 需要已落库的 ModelUsage（含 id）")
        elif isinstance(usage, Mapping):
            usage_id = usage.get("id") or usage.get("usage_id")
            if usage_id is None:
                raise ValidationError("process_usage 需要 usage id")
            usage_row = cost_repo.get_model_usage(self.conn, usage_id)
            if usage_row is None:
                raise NotFoundError(f"模型用量不存在: {usage_id}")
        else:
            raise ValidationError("usage 必须是 ModelUsage 或 mapping")
        with transaction(self.conn):
            execution = executions_repo.get(self.conn, usage_row.execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {usage_row.execution_id}")
            finalized = self._finalize_usage(usage_row, execution)
            entry = finalized["ledger_entry"]
            return {
                "usage_id": str(usage_row.id),
                "execution_id": str(execution.id),
                "task_id": str(execution.task_id),
                "cost": finalized["cost"],
                "ledger_entry_id": str(entry.id) if entry is not None else None,
            }

    # ------------------------------------------------------------------ 对账
    def reconcile_execution_cost(self, execution_id) -> dict:
        """执行成本对账：usage 汇总 vs cost_ledger 汇总，并刷新 actual_cost。"""
        with transaction(self.conn):
            execution = executions_repo.get(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            usages = cost_repo.list_model_usages(
                self.conn, execution_id=execution.id, limit=100000
            )
            entries = cost_repo.list_cost_entries(
                self.conn, execution_id=execution.id, limit=100000
            )

            ledger_by_usage: dict[Any, Decimal] = {}
            ledger_cost = Decimal(0)
            orphans: list[str] = []
            usage_ids = {u.id for u in usages}
            for entry in entries:
                amount = entry.amount or Decimal(0)
                ledger_cost += amount
                if entry.usage_id is not None and entry.cost_type != "reversal":
                    ledger_by_usage[entry.usage_id] = (
                        ledger_by_usage.get(entry.usage_id, Decimal(0)) + amount
                    )
                elif entry.usage_id is None and entry.cost_type == COST_TYPE_LLM_USAGE or entry.usage_id is not None and entry.usage_id not in usage_ids:
                    orphans.append(str(entry.id))

            expected_cost = Decimal(0)
            unknown_pricing: list[str] = []
            missing_ledger: list[str] = []
            input_tokens = 0
            output_tokens = 0
            model_cache: dict = {}
            for usage in usages:
                input_tokens += usage.input_tokens or 0
                output_tokens += usage.output_tokens or 0
                raw = self._compute_cost(usage, model_cache=model_cache)
                if raw.get("known") and raw.get("amount") is not None:
                    expected_cost += raw["amount"]
                else:
                    unknown_pricing.append(str(usage.id))
                if usage.id not in ledger_by_usage:
                    missing_ledger.append(str(usage.id))

            difference = expected_cost - ledger_cost
            tolerance = _AMOUNT_QUANT
            if not usages and not entries:
                status = "ok"
            elif missing_ledger or unknown_pricing or abs(difference) > tolerance:
                status = "mismatch"
            else:
                status = "ok"

            before_execution_actual = execution.actual_cost
            task_before = tasks_repo.get(self.conn, execution.task_id)
            before_task_actual = task_before.actual_cost if task_before else None
            self._refresh_actual_costs(execution.task_id, execution.id)
            fresh_execution = executions_repo.get(self.conn, execution.id)
            fresh_task = tasks_repo.get(self.conn, execution.task_id)
            task_ledger_cost = budget_repo.sum_ledger_amount(
                self.conn, task_id=execution.task_id
            )
            task_actual = fresh_task.actual_cost if fresh_task else None
            task_difference = (
                (task_actual or Decimal(0)) - task_ledger_cost
                if task_actual is not None
                else None
            )
            alerts = self.check_cost_alerts(
                task_id=execution.task_id, execution_id=execution.id
            )
            return {
                "execution_id": str(execution.id),
                "task_id": str(execution.task_id),
                "status": status,
                "usage_count": len(usages),
                "ledger_entry_count": len(entries),
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "expected_cost": _fmt_amount(expected_cost),
                "ledger_cost": _fmt_amount(ledger_cost),
                "difference": _fmt_amount(difference),
                "missing_ledger_usage_ids": missing_ledger,
                "unknown_pricing_usage_ids": unknown_pricing,
                "orphan_ledger_ids": orphans,
                "execution_actual_cost_before": _fmt_estimate(before_execution_actual),
                "execution_actual_cost": _fmt_estimate(
                    fresh_execution.actual_cost if fresh_execution else None
                ),
                "task_actual_cost_before": _fmt_estimate(before_task_actual),
                "task_actual_cost": _fmt_estimate(task_actual),
                "task_ledger_cost": _fmt_amount(task_ledger_cost),
                "task_difference": _fmt_amount(task_difference),
                "executions_actual_total": _fmt_estimate(
                    self._sum_execution_actual_cost(execution.task_id)
                ),
                "alerts": alerts,
            }

    def _sum_execution_actual_cost(self, task_id) -> Decimal:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(actual_cost), 0) AS total FROM executions WHERE task_id = %s",
            (as_uuid(task_id, "task_id"),),
        ).fetchone()
        return Decimal(str(row["total"] if row else 0))

    # ------------------------------------------------------------------ 查询 / 报表
    def get_execution_cost(self, execution_id) -> dict:
        """单次执行成本查询（预留/实际/账本 + 用量汇总 + 成本类型拆分）。"""
        execution = executions_repo.get(self.conn, execution_id)
        if execution is None:
            raise NotFoundError(f"Execution 不存在: {execution_id}")
        ledger_cost = budget_repo.sum_ledger_amount(self.conn, execution_id=execution.id)
        usages = cost_repo.list_model_usages(
            self.conn, execution_id=execution.id, limit=100000
        )
        entries = cost_repo.list_cost_entries(
            self.conn, execution_id=execution.id, limit=100000
        )
        actual_cost = execution.actual_cost or Decimal(0)
        return {
            "execution_id": str(execution.id),
            "task_id": str(execution.task_id),
            "status": execution.status,
            "model_id": str(execution.model_id) if execution.model_id is not None else None,
            "estimated_cost": _fmt_estimate(execution.estimated_cost),
            "actual_cost": _fmt_estimate(actual_cost),
            "ledger_cost": _fmt_amount(ledger_cost),
            "difference": _fmt_amount(actual_cost - ledger_cost),
            "usage_count": len(usages),
            "ledger_entry_count": len(entries),
            "input_tokens": sum(u.input_tokens or 0 for u in usages),
            "output_tokens": sum(u.output_tokens or 0 for u in usages),
            "by_cost_type": self._report_rows(
                "cost_type", execution_id=execution.id, limit=1000
            ),
            "alerts": self.check_cost_alerts(execution_id=execution.id),
            "generated_at": utcnow().isoformat(),
        }

    def get_task_cost(self, task_id) -> dict:
        """任务成本查询（实际成本列 + ledger 对账 + 分维度明细）。"""
        task = tasks_repo.get(self.conn, task_id)
        if task is None:
            raise NotFoundError(f"Task 不存在: {task_id}")
        ledger_cost = budget_repo.sum_ledger_amount(self.conn, task_id=task.id)
        actual_cost = task.actual_cost or Decimal(0)
        limit = task.budget_limit
        remaining = (limit - actual_cost) if limit is not None else None
        usage_row = self.conn.execute(
            "SELECT COUNT(*) AS n, COALESCE(SUM(input_tokens), 0) AS input_tokens, "
            "COALESCE(SUM(output_tokens), 0) AS output_tokens "
            "FROM model_usages mu JOIN executions e ON e.id = mu.execution_id "
            "WHERE e.task_id = %s",
            (task.id,),
        ).fetchone()
        executions = executions_repo.list_by_task(self.conn, task.id)
        by_execution = self._report_rows(
            "execution", task_id=task.id, limit=10000
        )
        by_model = self._report_rows("model", task_id=task.id, limit=10000)
        by_cost_type = self._report_rows("cost_type", task_id=task.id, limit=10000)
        return {
            "task_id": str(task.id),
            "task_code": task.task_code,
            "status": task.status,
            "budget_limit": _fmt_estimate(limit),
            "actual_cost": _fmt_estimate(actual_cost),
            "ledger_cost": _fmt_amount(ledger_cost),
            "difference": _fmt_amount(actual_cost - ledger_cost),
            "remaining_budget": _fmt_estimate(remaining) if remaining is not None else None,
            "budget_exceeded": bool(limit is not None and actual_cost > limit),
            "execution_count": len(executions),
            "usage_count": int(usage_row["n"]) if usage_row else 0,
            "input_tokens": int(usage_row["input_tokens"]) if usage_row else 0,
            "output_tokens": int(usage_row["output_tokens"]) if usage_row else 0,
            "by_execution": by_execution,
            "by_model": by_model,
            "by_cost_type": by_cost_type,
            "alerts": self.check_cost_alerts(task_id=task.id),
            "generated_at": utcnow().isoformat(),
        }

    def _report_rows(self, group_by: str, **filters) -> list[dict]:
        rows = cost_reports_repo.aggregate_costs(self.conn, group_by=group_by, **filters)
        formatted = []
        for row in rows:
            try:
                quantity_raw = row.get("quantity")
                cost_type_count = int(row.get("cost_type_count") or 0)
                formatted.append(
                    {
                        "bucket": _bucket_to_str(row.get("bucket")),
                        "entry_count": int(row.get("entry_count") or 0),
                        "amount": _fmt_amount(Decimal(str(row.get("amount") or 0))),
                        "quantity": (
                            None
                            if quantity_raw is None
                            else format(Decimal(str(quantity_raw)), "f")
                        ),
                        "cost_type_count": cost_type_count,
                        "quantity_mixed_units": bool(
                            quantity_raw is None and cost_type_count > 1
                        ),
                    }
                )
            except (ValidationError, InvalidOperation, ValueError, TypeError) as exc:
                # M-11/M-16：单行数据异常只跳过该行并记录告警，不让整个报表崩溃。
                bucket = row.get("bucket") if isinstance(row, Mapping) else None
                logger.warning(
                    "成本报表行格式无效，已跳过: group_by=%s bucket=%r error=%s",
                    group_by,
                    bucket,
                    exc,
                )
        return formatted

    def _parse_filters(self, filters: Mapping[str, Any] | None) -> dict:
        if filters is None:
            return {}
        if not isinstance(filters, Mapping):
            raise ValidationError("filters 必须是 mapping 或 None")
        unknown = sorted(set(filters) - _KNOWN_FILTER_KEYS)
        if unknown:
            raise ValidationError(f"generate_cost_report 不支持的过滤字段: {', '.join(unknown)}")
        data = dict(filters)
        start_raw = data.get("start_at", data.get("start", data.get("from")))
        end_raw = data.get("end_at", data.get("end", data.get("to")))
        start_at = _parse_datetime(start_raw, "start_at")
        end_at = _parse_datetime(end_raw, "end_at")
        if start_at is not None and end_at is not None and end_at <= start_at:
            raise ValidationError("end_at 必须晚于 start_at")
        period = data.get("period", data.get("granularity"))
        if period is not None:
            period_key = str(period).strip().lower()
            if period_key not in _PERIOD_ALIASES:
                raise ValidationError(f"period 非法: {period!r}，可选 day/week/month")
            period = _PERIOD_ALIASES[period_key]
        group_by = data.get("group_by")
        if group_by is not None:
            group_by = str(group_by).strip().lower()
            group_by = _PERIOD_ALIASES.get(group_by, group_by)
            if group_by not in cost_reports_repo.GROUP_BY_EXPRESSIONS:
                raise ValidationError(
                    f"group_by 非法: {group_by!r}，可选 "
                    f"{', '.join(cost_reports_repo.GROUP_BY_EXPRESSIONS)}"
                )
        limit = data.get("limit", 1000)
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValidationError(f"limit 必须是非负整数: {limit!r}")
        return {
            "task_id": data.get("task_id"),
            "execution_id": data.get("execution_id"),
            "model_id": data.get("model_id"),
            "agent_id": data.get("agent_id"),
            "cost_type": data.get("cost_type"),
            "start_at": start_at,
            "end_at": end_at,
            "period": period,
            "group_by": group_by,
            "limit": limit,
        }

    def generate_cost_report(self, filters=None) -> dict:
        """按维度生成成本报表（单任务/单执行/单模型/单 Agent/日/周/月）。"""
        parsed = self._parse_filters(filters)
        task_id = parsed["task_id"]
        execution_id = parsed["execution_id"]
        model_id = parsed["model_id"]
        agent_id = parsed["agent_id"]
        period = parsed["period"]
        group_by = parsed["group_by"]
        if group_by is None:
            if period is not None:
                group_by = period
            elif task_id is not None:
                group_by = "task"
            elif execution_id is not None:
                group_by = "execution"
            elif model_id is not None:
                group_by = "model"
            elif agent_id is not None:
                group_by = "agent"
            else:
                group_by = "task"
        if group_by in ("day", "week", "month"):
            report_type = {"day": "daily", "week": "weekly", "month": "monthly"}[group_by]
        elif group_by == "task" and task_id is not None:
            report_type = "single_task"
        elif group_by == "execution" and execution_id is not None:
            report_type = "single_execution"
        elif group_by == "model" and model_id is not None:
            report_type = "single_model"
        elif group_by == "agent" and agent_id is not None:
            report_type = "single_agent"
        else:
            report_type = group_by
        kwargs = {
            "task_id": task_id,
            "execution_id": execution_id,
            "model_id": model_id,
            "agent_id": agent_id,
            "cost_type": parsed["cost_type"],
            "start_at": parsed["start_at"],
            "end_at": parsed["end_at"],
        }
        totals = cost_reports_repo.totals(self.conn, **kwargs)
        currencies = cost_reports_repo.distinct_currencies(self.conn, **kwargs)
        quantity_by_cost_type_raw = cost_reports_repo.quantity_by_cost_type(
            self.conn, **kwargs
        )
        quantity_by_cost_type = {
            str(cost_type): format(Decimal(str(quantity or 0)), "f")
            for cost_type, quantity in quantity_by_cost_type_raw.items()
        }
        quantity_mixed = len(quantity_by_cost_type) > 1
        mixed_currency = len(currencies) > 1 or (
            bool(currencies) and bool(totals.get("has_null_currency"))
        )
        notes: list[str] = []
        if mixed_currency:
            notes.append(
                "检测到多币种成本，amount 已统一按 amount_base（基准币种）汇总，"
                f"涉及币种: {', '.join(currencies) or '未知'}"
            )
        if quantity_mixed:
            notes.append(
                "检测到多种 cost_type，quantity 单位不一致（如 tokens 与调用次数），"
                "已按 cost_type 分组提供 quantity_by_cost_type，不给出跨类型合计"
            )
        rows = self._report_rows(group_by, limit=parsed["limit"], **kwargs)
        filter_view = jsonable(
            {
                "task_id": str(task_id) if task_id is not None else None,
                "execution_id": str(execution_id) if execution_id is not None else None,
                "model_id": str(model_id) if model_id is not None else None,
                "agent_id": str(agent_id) if agent_id is not None else None,
                "cost_type": parsed["cost_type"],
                "start_at": parsed["start_at"].isoformat() if parsed["start_at"] else None,
                "end_at": parsed["end_at"].isoformat() if parsed["end_at"] else None,
                "period": period,
                "limit": parsed["limit"],
            }
        )
        return {
            "report_type": report_type,
            "group_by": group_by,
            "filters": filter_view,
            "amount_basis": "amount_base",
            "mixed_currency": mixed_currency,
            "notes": notes,
            "totals": {
                "amount": _fmt_amount(Decimal(str(totals.get("amount") or 0))),
                "amount_basis": "amount_base",
                "entry_count": int(totals.get("entry_count") or 0),
                "quantity": (
                    None
                    if quantity_mixed
                    else format(Decimal(str(totals.get("quantity") or 0)), "f")
                ),
                "quantity_by_cost_type": quantity_by_cost_type,
                "quantity_mixed_units": quantity_mixed,
                "mixed_currency": mixed_currency,
                "currencies": currencies,
            },
            "rows": rows,
            "generated_at": utcnow().isoformat(),
        }

    # ------------------------------------------------------------------ 告警
    def _execution_alert_threshold(self) -> Decimal | None:
        raw = self.pricing.get("execution_alert_threshold")
        if raw is None:
            raw = self.pricing.get("execution_cost_alert")
        if raw is None:
            raw = os.environ.get(ENV_EXECUTION_ALERT_THRESHOLD)
        if raw in (None, ""):
            return None
        try:
            value = _to_decimal(raw, "execution_alert_threshold")
        except ValidationError:
            logger.warning("成本告警阈值无效，已忽略: %r", raw)
            return None
        if value is None or value <= 0:
            return None
        return value

    def check_cost_alerts(self, *, task_id=None, execution_id=None) -> list[dict]:
        """返回成本异常告警列表（同时 logging.warning，不做外部推送）。"""
        alerts: list[dict] = []
        seen_tasks: set = set()
        threshold = self._execution_alert_threshold()
        execution = None
        if execution_id is not None:
            execution = executions_repo.get(self.conn, execution_id)
            if execution is not None:
                actual = execution.actual_cost or Decimal(0)
                if threshold is not None and actual > threshold:
                    alert = {
                        "type": "execution_cost_exceeded",
                        "execution_id": str(execution.id),
                        "task_id": str(execution.task_id),
                        "amount": _fmt_estimate(actual),
                        "threshold": _fmt_estimate(threshold),
                    }
                    alerts.append(alert)
                    logger.warning(
                        "成本异常告警：execution %s 成本 %s 超过阈值 %s",
                        execution.id,
                        alert["amount"],
                        alert["threshold"],
                    )
                if task_id is None:
                    task_id = execution.task_id
        if task_id is not None and task_id not in seen_tasks:
            seen_tasks.add(task_id)
            task = tasks_repo.get(self.conn, task_id)
            if task is not None and task.budget_limit is not None:
                actual = task.actual_cost or Decimal(0)
                if actual > task.budget_limit:
                    alert = {
                        "type": "task_budget_exceeded",
                        "task_id": str(task.id),
                        "amount": _fmt_estimate(actual),
                        "budget_limit": _fmt_estimate(task.budget_limit),
                        "over_by": _fmt_estimate(actual - task.budget_limit),
                    }
                    alerts.append(alert)
                    logger.warning(
                        "成本异常告警：task %s 实际成本 %s 超过预算 %s",
                        task.id,
                        alert["amount"],
                        alert["budget_limit"],
                    )
        return alerts
