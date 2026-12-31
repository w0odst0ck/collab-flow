"""ModelRouter —— 模型路由模块（CFAP-03 §7）。

路由优先级（CFAP-03 §7.2 / P3 任务书）：
1. 用户指定优先：`task.execution_config["model_id"]`，其次 `task.model_id`；
   指定但不可用（不存在 / enabled=False / health=unhealthy）时尝试降级，
   找不到降级候选则抛出明确异常（NotFoundError / ValidationError）。
2. 按 `task.task_type` 匹配 `models.config["capabilities"]`（如 ["coding"]）。
3. 默认模型：`task.agent.default_model_id`，其次 `models.config["is_default"]=True`。
4. 可用性：`enabled=False` 跳过；`config["health"]` 标记 unhealthy 时跳过并
   优先选择其它可用模型（降级）。
5. 最后兜底：仍有可用模型时选择其中一个（strategy="fallback"）；否则抛出
   ValidationError。

路由结果 dict（CFAP-03 §7.4）固定 7 个键：
`model_id` / `provider` / `model_name` / `strategy` / `pricing_version` /
`estimated_cost` / `reason`。

模型切换事件：只要最终选中的模型与任务原本的模型（`task.model_id` /
execution_config 指定值，或为空）不同，就写 `task_events`
（`event_type="model_switched"`，`event_data` 含 from/to model_id、reason、
strategy、actor="model_router"，`actor` 列同样为 "model_router"）。
不静默切换。

配置版本：模型的 `config["version"]` / `config["history"]` 由
`cfap/repo/models.py` 维护；路由结果中的 `pricing_version` 来自
`models.config["pricing_version"]`（缺省 "v1"）。Dispatcher 建 Execution 时
还会把本次路由结果写入 `execution.input_snapshot["model_router"]`，作为执行
时配置快照。
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation

from .db import utcnow
from .errors import NotFoundError, ValidationError
from .models import ModelConfig
from .repo import events as events_repo
from .repo import models as models_repo
from .repo import tasks as tasks_repo

logger = logging.getLogger(__name__)

# 路由策略常量（写入路由结果 / model_switched 事件）
STRATEGY_USER_SPECIFIED = "user_specified"
STRATEGY_CAPABILITY = "capability"
STRATEGY_DEFAULT = "default"
STRATEGY_FALLBACK = "fallback"

_UNHEALTHY_STATUSES = frozenset(
    {"unhealthy", "failed", "down", "error", "disabled", "false", "0"}
)

DEFAULT_PRICING_VERSION = "v1"
DEFAULT_PRICING_UNIT = "per_1k_tokens"

_PRICING_UNIT_DIVISORS = {
    "per_token": Decimal(1),
    "per_1k_tokens": Decimal(1000),
    "per_10k_tokens": Decimal(10_000),
    "per_100k_tokens": Decimal(100_000),
    "per_1m_tokens": Decimal(1_000_000),
}

_PRICING_UNIT_ALIASES = {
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


def _normalize_pricing_unit(unit) -> tuple[str, Decimal]:
    """把 pricing_unit 归一化为 (规范单位名, 除数)；未知值走文档默认 per_1k_tokens。"""
    if not isinstance(unit, str) or not unit.strip():
        return DEFAULT_PRICING_UNIT, _PRICING_UNIT_DIVISORS[DEFAULT_PRICING_UNIT]
    key = unit.strip().lower().replace("-", "_").replace(" ", "_")
    canonical = _PRICING_UNIT_ALIASES.get(key)
    if canonical is None:
        logger.warning(
            "未知 pricing_unit=%r，按文档默认 %s 估算成本", unit, DEFAULT_PRICING_UNIT
        )
        return DEFAULT_PRICING_UNIT, _PRICING_UNIT_DIVISORS[DEFAULT_PRICING_UNIT]
    return canonical, _PRICING_UNIT_DIVISORS[canonical]


def _model_pricing_unit(model: ModelConfig) -> tuple[str, Decimal]:
    cfg = dict(model.config or {})
    pricing = cfg.get("pricing") if isinstance(cfg.get("pricing"), Mapping) else {}
    raw = pricing.get("unit") or cfg.get("pricing_unit") or DEFAULT_PRICING_UNIT
    return _normalize_pricing_unit(raw)


def _is_blank(value) -> bool:
    """None 或空白字符串视同未提供。"""
    return value is None or (isinstance(value, str) and not value.strip())


def _task_get(task, key: str, default=None):
    if isinstance(task, Mapping):
        return task.get(key, default)
    return getattr(task, key, default)


def _normalize_model_id(value):
    """把模型 ID 规范化为 uuid.UUID；非法值返回 None。"""
    from .repo import as_uuid

    try:
        return as_uuid(value, "model_id")
    except ValidationError:
        return None


class ModelRouter:
    def __init__(self, conn, *, adapter=None, agent_lookup=None):
        """``agent_lookup`` 可选：用于复用 Dispatcher 的轮内缓存（按 agent_id 查 Agent）。"""
        self.conn = conn
        self.adapter = adapter
        self._agent_lookup = agent_lookup

    # ------------------------------------------------------------------ 模型查询
    def get_model_config(self, model_id) -> dict:
        uid = _normalize_model_id(model_id)
        if uid is None:
            raise ValidationError(f"model_id 不是合法 UUID: {model_id!r}")
        model = models_repo.get_model(self.conn, uid)
        if model is None:
            raise NotFoundError(f"Model 不存在: {model_id}")
        cfg = dict(model.config or {})
        capabilities = cfg.get("capabilities")
        if not isinstance(capabilities, list):
            capabilities = []
        return {
            "id": str(model.id),
            "model_id": str(model.id),
            "name": model.name,
            "provider": model.provider,
            "model_name": model.model_name,
            "endpoint": model.endpoint,
            "credential_ref": model.credential_ref,
            "input_price": model.input_price,
            "output_price": model.output_price,
            "currency": model.currency or cfg.get("currency"),
            "context_limit": model.context_limit,
            "enabled": bool(model.enabled),
            "capabilities": capabilities,
            "is_default": bool(cfg.get("is_default")),
            "pricing_version": str(
                cfg.get("pricing_version") or DEFAULT_PRICING_VERSION
            ),
            "version": cfg.get("version", 1),
            "health": cfg.get("health"),
            "config": cfg,
            "created_at": model.created_at,
            "updated_at": model.updated_at,
        }

    def validate_model(self, model_id) -> bool:
        """模型存在且 enabled=True 时返回 True。"""
        uid = _normalize_model_id(model_id)
        if uid is None:
            return False
        model = models_repo.get_model(self.conn, uid)
        return bool(model is not None and model.enabled)

    # ------------------------------------------------------------------ 健康状态
    def _model_health(self, model: ModelConfig) -> tuple[bool, str | None]:
        cfg = model.config or {}
        health = cfg.get("health")
        if health is not None:
            if isinstance(health, bool):
                return health, None if health else "health=false"
            if isinstance(health, str):
                normalized = health.strip().lower()
                if normalized in _UNHEALTHY_STATUSES:
                    return False, f"health={health}"
                return True, None
            if isinstance(health, Mapping):
                if "healthy" in health:
                    healthy = bool(health.get("healthy"))
                    if not healthy:
                        return False, str(health.get("reason") or "health.healthy=false")
                    return True, None
                status = health.get("status")
                if status is not None and str(status).strip().lower() in _UNHEALTHY_STATUSES:
                    return False, f"health.status={status}"
                return True, None
            return bool(health), None if health else "health=false"
        if "healthy" in cfg:
            healthy = bool(cfg.get("healthy"))
            if not healthy:
                return False, str(cfg.get("reason") or "healthy=false")
            return True, None
        status = cfg.get("status")
        if status is not None and str(status).strip().lower() in _UNHEALTHY_STATUSES:
            return False, f"status={status}"
        return True, None

    def health_check(self, model_id, *, adapter=None) -> dict:
        """模型可用性检查（不联网：优先使用传入/实例 adapter 的 health_check()）。"""
        uid = _normalize_model_id(model_id)
        model = models_repo.get_model(self.conn, uid) if uid is not None else None
        if model is None:
            return {
                "model_id": str(model_id),
                "exists": False,
                "enabled": False,
                "healthy": False,
                "reason": "model_not_found",
                "source": "db",
                "checked_at": utcnow().isoformat(),
            }

        stored_healthy, stored_reason = self._model_health(model)
        enabled = bool(model.enabled)
        adapter_obj = adapter if adapter is not None else self.adapter
        source = "config"
        healthy = stored_healthy
        reason = stored_reason

        if not enabled:
            healthy = False
            reason = "model_disabled"
            source = "enabled"
        elif adapter_obj is not None:
            source = "adapter"
            try:
                probe = adapter_obj.health_check()
                if isinstance(probe, Mapping):
                    healthy = bool(probe.get("healthy", probe.get("ok", False)))
                    reason = probe.get("reason")
                else:
                    healthy = bool(probe)
                    reason = None if healthy else "adapter_unhealthy"
            except Exception as exc:  # noqa: BLE001 - 探测异常视为不可用
                healthy = False
                reason = f"adapter_error: {exc}"
        else:
            source = "config" if model.config and "health" in (model.config or {}) else "db"

        return {
            "model_id": str(model.id),
            "name": model.name,
            "provider": model.provider,
            "model_name": model.model_name,
            "exists": True,
            "enabled": enabled,
            "healthy": bool(healthy),
            "reason": reason,
            "source": source,
            "checked_at": utcnow().isoformat(),
        }

    # ------------------------------------------------------------------ 成本预估
    def estimate_cost(self, task, model_id) -> dict:
        """按 task.metadata / 输入文本长度粗估成本（不联网）。"""
        uid = _normalize_model_id(model_id)
        if uid is None:
            raise ValidationError(f"model_id 不是合法 UUID: {model_id!r}")
        model = models_repo.get_model(self.conn, uid)
        if model is None:
            raise NotFoundError(f"Model 不存在: {model_id}")

        metadata = _task_get(task, "metadata") or {}
        if not isinstance(metadata, Mapping):
            metadata = {}

        def _int_meta(*keys):
            for key in keys:
                value = metadata.get(key)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return max(0, int(value))
            return None

        input_tokens = _int_meta(
            "estimated_input_tokens", "input_tokens", "prompt_tokens", "estimated_tokens"
        )
        if input_tokens is None:
            title = _task_get(task, "title") or ""
            description = _task_get(task, "description") or ""
            text_len = 0
            if isinstance(title, str):
                text_len += len(title)
            if isinstance(description, str):
                text_len += len(description)
            input_tokens = max(1, text_len // 4) if text_len else 1
        output_tokens = _int_meta(
            "estimated_output_tokens", "output_tokens", "max_output_tokens"
        )
        if output_tokens is None:
            output_tokens = max(1, input_tokens // 2)

        cfg = dict(model.config or {})
        pricing = cfg.get("pricing") if isinstance(cfg.get("pricing"), Mapping) else {}
        unit, divisor = _normalize_pricing_unit(
            pricing.get("unit") or cfg.get("pricing_unit") or DEFAULT_PRICING_UNIT
        )
        input_price = model.input_price
        output_price = model.output_price
        if input_price is None and pricing.get("input") is not None:
            input_price = pricing.get("input")
        if output_price is None and pricing.get("output") is not None:
            output_price = pricing.get("output")

        def _dec(value) -> Decimal:
            if value is None:
                return Decimal(0)
            if isinstance(value, Decimal):
                return value
            try:
                return Decimal(str(value))
            except (InvalidOperation, ValueError, TypeError):
                return Decimal(0)

        price_in = _dec(input_price)
        price_out = _dec(output_price)
        input_cost = (Decimal(input_tokens) / divisor) * price_in
        output_cost = (Decimal(output_tokens) / divisor) * price_out
        total = input_cost + output_cost

        def _fmt(value: Decimal) -> str:
            return format(value.quantize(Decimal("0.00000001")), "f")

        context_limit = model.context_limit
        exceeds_context = bool(
            context_limit is not None and (input_tokens + output_tokens) > context_limit
        )
        return {
            "model_id": str(model.id),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "input_price": str(input_price) if input_price is not None else None,
            "output_price": str(output_price) if output_price is not None else None,
            "input_cost": _fmt(input_cost),
            "output_cost": _fmt(output_cost),
            "estimated_cost": _fmt(total),
            "currency": model.currency or cfg.get("currency") or "USD",
            "pricing_version": str(
                cfg.get("pricing_version") or DEFAULT_PRICING_VERSION
            ),
            "pricing_unit": unit,
            "context_limit": context_limit,
            "exceeds_context_limit": exceeds_context,
        }

    # ------------------------------------------------------------------ 候选选择
    def _agent_default_model(self, task) -> ModelConfig | None:
        agent_id = _task_get(task, "agent_id")
        if agent_id is None:
            return None
        agent = None
        if self._agent_lookup is not None:
            try:
                agent = self._agent_lookup(agent_id)
            except Exception:  # noqa: BLE001 - lookup 失败按无默认模型处理
                agent = None
        else:
            try:
                agent = tasks_repo.get_agent(self.conn, agent_id)
            except ValidationError:
                agent = None
        if agent is None:
            return None
        if isinstance(agent, Mapping):
            default_model_id = agent.get("default_model_id")
        else:
            default_model_id = getattr(agent, "default_model_id", None)
        if default_model_id is None:
            return None
        return models_repo.get_model(self.conn, default_model_id)

    @staticmethod
    def _capabilities(model: ModelConfig) -> list[str]:
        cfg = model.config or {}
        caps = cfg.get("capabilities")
        if isinstance(caps, str):
            caps = [caps]
        if not isinstance(caps, list):
            return []
        return [str(c).strip().lower() for c in caps if c is not None]

    @classmethod
    def _matches_capability(cls, model: ModelConfig, task_type) -> bool:
        if not isinstance(task_type, str) or not task_type:
            return False
        target = task_type.strip().lower()
        caps = cls._capabilities(model)
        return target in caps or "*" in caps

    @staticmethod
    def _is_default_model(model: ModelConfig) -> bool:
        cfg = model.config or {}
        return bool(cfg.get("is_default") is True or cfg.get("default") is True)

    @staticmethod
    def _sort_key(model: ModelConfig):
        price = model.input_price
        try:
            price_key = float(price) if price is not None else float("inf")
        except (TypeError, ValueError):
            price_key = float("inf")
        if price_key != float("inf"):
            # 统一换算到 per-token 单价，避免不同 pricing_unit 直接比较价格
            _, divisor = _model_pricing_unit(model)
            price_key = price_key / float(divisor)
        return (
            0 if ModelRouter._is_default_model(model) else 1,
            price_key,
            model.name or "",
            str(model.id),
        )

    def _healthy_enabled_models(self, exclude: set | None = None) -> list[ModelConfig]:
        exclude = exclude or set()
        result = []
        for model in models_repo.list_models(self.conn, enabled_only=True):
            if model.id in exclude:
                continue
            healthy, _ = self._model_health(model)
            if healthy:
                result.append(model)
        result.sort(key=self._sort_key)
        return result

    def _choose_capability(self, task, candidates: list[ModelConfig]) -> ModelConfig | None:
        task_type = _task_get(task, "task_type")
        matched = [m for m in candidates if self._matches_capability(m, task_type)]
        if not matched:
            return None
        matched.sort(key=self._sort_key)
        return matched[0]

    def _choose_agent_default(self, task, candidates: list[ModelConfig]) -> ModelConfig | None:
        model = self._agent_default_model(task)
        if model is None:
            return None
        for candidate in candidates:
            if candidate.id == model.id:
                return candidate
        return None

    def _choose_global_default(self, candidates: list[ModelConfig]) -> ModelConfig | None:
        defaults = [m for m in candidates if self._is_default_model(m)]
        if not defaults:
            return None
        defaults.sort(key=self._sort_key)
        return defaults[0]

    def _find_fallback(
        self, exclude_ids: set, task=None
    ) -> ModelConfig | None:
        candidates = self._healthy_enabled_models(exclude_ids)
        if not candidates:
            return None
        if task is not None:
            picked = self._choose_capability(task, candidates)
            if picked is not None:
                return picked
            picked = self._choose_global_default(candidates)
            if picked is not None:
                return picked
            picked = self._choose_agent_default(task, candidates)
            if picked is not None:
                return picked
        # 没有能力/默认匹配时，选择第一个可用模型（已按默认 → 价格 → 名称排序）
        return candidates[0]

    def fallback_model(self, model_id, error, *, task=None) -> str | None:
        """返回降级候选模型 ID（字符串）；没有可用候选返回 None。

        传入 ``task`` 时同时写 `model_switched` 事件（from=model_id，to=候选）。
        `select_model` 内部走同一降级选择逻辑并统一记录事件。
        """
        uid = _normalize_model_id(model_id)
        exclude = {uid} if uid is not None else set()
        candidate = self._find_fallback(exclude, task=task)
        if candidate is None:
            return None
        reason = f"模型不可用，降级选择 {candidate.name}: {error}"
        if task is not None:
            self._record_switch(
                task,
                from_model_id=str(uid) if uid is not None else str(model_id),
                to_model_id=str(candidate.id),
                reason=reason,
                strategy=STRATEGY_FALLBACK,
            )
        return str(candidate.id)

    # ------------------------------------------------------------------ 路由主入口
    def _route_result(
        self,
        task,
        model: ModelConfig,
        *,
        strategy: str,
        reason: str,
    ) -> dict:
        estimated = self.estimate_cost(task, model.id)
        cfg = dict(model.config or {})
        logger.info(
            "模型路由: task_id=%s model_id=%s model_name=%s strategy=%s",
            _task_get(task, "id"),
            model.id,
            model.model_name,
            strategy,
        )
        return {
            "model_id": str(model.id),
            "provider": model.provider,
            "model_name": model.model_name,
            "strategy": strategy,
            "pricing_version": str(
                cfg.get("pricing_version") or DEFAULT_PRICING_VERSION
            ),
            "estimated_cost": estimated["estimated_cost"],
            "reason": reason,
        }

    def _record_switch(
        self,
        task,
        *,
        from_model_id: str | None,
        to_model_id: str,
        reason: str,
        strategy: str,
    ) -> None:
        task_id = _task_get(task, "id")
        if task_id is None:
            task_id = _task_get(task, "task_id")
        if task_id is None:
            logger.warning("ModelRouter 切换模型但缺少 task_id，无法写 model_switched 事件")
            return
        # 仅当 Task 真实存在时写事件（避免 FK 失败污染调用方事务）
        try:
            existing = tasks_repo.get(self.conn, task_id)
        except ValidationError:
            existing = None
        if existing is None:
            logger.warning(
                "ModelRouter 切换模型但 Task 不存在（无法写 task_events）: task_id=%s",
                task_id,
            )
            return
        event_data = {
            "from_model_id": from_model_id,
            "to_model_id": to_model_id,
            "from": from_model_id,
            "to": to_model_id,
            "reason": reason,
            "strategy": strategy,
            "actor": "model_router",
        }
        events_repo.append_task_event(
            self.conn,
            existing.id,
            "model_switched",
            from_status=None,
            to_status=None,
            event_data=event_data,
            actor="model_router",
        )

    def select_model(self, task) -> dict:
        exec_cfg = _task_get(task, "execution_config") or {}
        if not isinstance(exec_cfg, Mapping):
            exec_cfg = {}
        explicit_raw = exec_cfg.get("model_id")
        if _is_blank(explicit_raw):
            explicit_raw = _task_get(task, "model_id")
        if _is_blank(explicit_raw):
            explicit_raw = None
        task_model_id = _task_get(task, "model_id")
        task_model_uid = _normalize_model_id(task_model_id) if task_model_id is not None else None
        from_event = str(task_model_uid) if task_model_uid is not None else None

        # 1. 用户指定优先（空串/纯空白视同未指定，回退 task.model_id）
        if explicit_raw is not None:
            explicit_uid = _normalize_model_id(explicit_raw)
            if explicit_uid is None:
                error = ValidationError(f"指定的 model_id 不合法: {explicit_raw!r}")
                fallback = self._find_fallback(set(), task=task)
                if fallback is not None:
                    reason = f"指定模型 ID 不合法，降级选择 {fallback.name}"
                    self._record_switch(
                        task,
                        from_model_id=str(explicit_raw),
                        to_model_id=str(fallback.id),
                        reason=reason,
                        strategy=STRATEGY_FALLBACK,
                    )
                    return self._route_result(
                        task, fallback, strategy=STRATEGY_FALLBACK, reason=reason
                    )
                raise error

            model = models_repo.get_model(self.conn, explicit_uid)
            if model is None:
                fallback = self._find_fallback({explicit_uid}, task=task)
                if fallback is not None:
                    reason = f"指定模型不存在，降级选择 {fallback.name}"
                    self._record_switch(
                        task,
                        from_model_id=str(explicit_uid),
                        to_model_id=str(fallback.id),
                        reason=reason,
                        strategy=STRATEGY_FALLBACK,
                    )
                    return self._route_result(
                        task, fallback, strategy=STRATEGY_FALLBACK, reason=reason
                    )
                raise NotFoundError(f"Model 不存在: {explicit_raw}")

            if not model.enabled:
                fallback = self._find_fallback({explicit_uid}, task=task)
                if fallback is not None:
                    reason = f"指定模型已禁用，降级选择 {fallback.name}"
                    self._record_switch(
                        task,
                        from_model_id=str(explicit_uid),
                        to_model_id=str(fallback.id),
                        reason=reason,
                        strategy=STRATEGY_FALLBACK,
                    )
                    return self._route_result(
                        task, fallback, strategy=STRATEGY_FALLBACK, reason=reason
                    )
                raise ValidationError(
                    f"指定模型已禁用且没有可用降级模型: {model.name}"
                )

            healthy, health_reason = self._model_health(model)
            if not healthy:
                fallback = self._find_fallback({explicit_uid}, task=task)
                if fallback is not None:
                    reason = (
                        f"指定模型不可用（{health_reason}），降级选择 {fallback.name}"
                    )
                    self._record_switch(
                        task,
                        from_model_id=str(explicit_uid),
                        to_model_id=str(fallback.id),
                        reason=reason,
                        strategy=STRATEGY_FALLBACK,
                    )
                    return self._route_result(
                        task, fallback, strategy=STRATEGY_FALLBACK, reason=reason
                    )
                raise ValidationError(
                    f"指定模型不可用且没有可用降级模型: {model.name} ({health_reason})"
                )

            reason = "用户指定模型优先"
            if from_event is not None and from_event != str(model.id):
                self._record_switch(
                    task,
                    from_model_id=from_event,
                    to_model_id=str(model.id),
                    reason=f"execution_config 指定模型覆盖任务模型: {reason}",
                    strategy=STRATEGY_USER_SPECIFIED,
                )
            return self._route_result(
                task, model, strategy=STRATEGY_USER_SPECIFIED, reason=reason
            )

        # 2/3/4：能力标签 -> 默认模型 -> 可用性过滤
        candidates = self._healthy_enabled_models()

        picked = self._choose_capability(task, candidates)
        if picked is not None:
            strategy = STRATEGY_CAPABILITY
            reason = f"按任务类型 {_task_get(task, 'task_type')} 匹配模型能力标签"
        else:
            picked = self._choose_global_default(candidates)
            if picked is not None:
                strategy = STRATEGY_DEFAULT
                reason = "全局默认模型（models.config.is_default）"
            else:
                picked = self._choose_agent_default(task, candidates)
                if picked is not None:
                    strategy = STRATEGY_DEFAULT
                    reason = "Agent 默认模型"
                elif candidates:
                    picked = candidates[0]
                    strategy = STRATEGY_FALLBACK
                    reason = f"无能力标签/默认模型匹配，选择可用模型 {picked.name}"
                else:
                    all_models = models_repo.list_models(self.conn)
                    if not all_models:
                        raise ValidationError("没有可用模型：models 表为空，未注册任何模型")
                    raise ValidationError(
                        "没有可用模型：所有模型均被禁用或健康状态为 unhealthy"
                    )

        if from_event != str(picked.id):
            self._record_switch(
                task,
                from_model_id=from_event,
                to_model_id=str(picked.id),
                reason=reason,
                strategy=strategy,
            )
        return self._route_result(
            task, picked, strategy=strategy, reason=reason
        )


__all__ = [
    "DEFAULT_PRICING_VERSION",
    "STRATEGY_CAPABILITY",
    "STRATEGY_DEFAULT",
    "STRATEGY_FALLBACK",
    "STRATEGY_USER_SPECIFIED",
    "ModelRouter",
]
