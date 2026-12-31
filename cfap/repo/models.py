"""models 表仓储（模型注册 / 配置版本 / 健康状态）。

P3（模型与执行器扩展）新增，不修改 001_init.sql 的表结构：
- 模型能力标签、默认模型、定价版本、健康状态等扩展配置全部落在
  `models.config` JSONB 中（例如 `capabilities` / `is_default` /
  `pricing_version` / `health` / `version` / `history`）。
- 配置版本：`config["version"]` 从 1 起，每次 `update_model_config` /
  `upsert_model` 发生变化时递增，并在 `config["history"]` 追加一条记录
  （版本号、时间、actor、reason、patch）。不新建表。
- 健康状态：`set_model_health` 写入 `config["health"]`，并在
  `config["health_history"]` 追加历史（只保留最近 50 条），同时写标准
  `logging` 日志。不写 `task_events`（task_events 需要 task_id，模型是全局
  配置实体，没有 task 归属）。
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from ..errors import NotFoundError, ValidationError
from ..models import ModelConfig, jsonable
from . import advisory_xact_lock, as_uuid, jsonb

logger = logging.getLogger(__name__)

_MAX_HISTORY = 200
_MAX_HEALTH_HISTORY = 50

# 可直接更新到 models 列的字段（config 之外的列）
_COLUMN_FIELDS: frozenset[str] = frozenset(
    {
        "provider",
        "model_name",
        "endpoint",
        "credential_ref",
        "input_price",
        "output_price",
        "currency",
        "context_limit",
        "enabled",
    }
)

_NUMERIC_FIELDS: frozenset[str] = frozenset({"input_price", "output_price"})


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _validate_name(name) -> str:
    if not isinstance(name, str):
        raise ValidationError("模型 name 必须是非空字符串")
    normalized = name.strip()
    if not normalized:
        raise ValidationError("模型 name 必须是非空字符串")
    if len(normalized) > 128:
        raise ValidationError("模型 name 长度不能超过 128")
    return normalized


def _validate_text(value, field_name: str, max_len: int) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValidationError(f"{field_name} 必须是字符串")
    if len(value) > max_len:
        raise ValidationError(f"{field_name} 长度不能超过 {max_len}")
    return value


def _validate_decimal(value, field_name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        result = value
    else:
        try:
            result = Decimal(str(value))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise ValidationError(f"{field_name} 不是合法数值: {value!r}") from exc
    if not result.is_finite():
        raise ValidationError(f"{field_name} 必须是有限数值: {value!r}")
    if result < 0:
        raise ValidationError(f"{field_name} 不能为负: {value!r}")
    return result


def _validate_context_limit(value) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError(f"context_limit 必须是正整数: {value!r}")
    if value <= 0:
        raise ValidationError(f"context_limit 必须大于 0: {value!r}")
    return value


def _normalize_columns(fields: Mapping[str, Any]) -> dict[str, Any]:
    prepared: dict[str, Any] = {}
    for key, value in fields.items():
        if key not in _COLUMN_FIELDS:
            continue
        if key in _NUMERIC_FIELDS:
            prepared[key] = _validate_decimal(value, key)
        elif key == "context_limit":
            prepared[key] = _validate_context_limit(value)
        elif key == "enabled":
            if not isinstance(value, bool):
                raise ValidationError("enabled 必须是布尔值")
            prepared[key] = value
        elif key == "provider":
            prepared[key] = _validate_text(value, key, 64)
        elif key == "model_name":
            prepared[key] = _validate_text(value, key, 128)
        elif key == "credential_ref":
            prepared[key] = _validate_text(value, key, 255)
        elif key == "currency":
            prepared[key] = _validate_text(value, key, 8)
        elif key == "endpoint":
            if value is not None and not isinstance(value, str):
                raise ValidationError("endpoint 必须是字符串")
            prepared[key] = value
    return prepared


def _prepare_config(config) -> dict[str, Any]:
    if config is None:
        return {}
    if not isinstance(config, Mapping):
        raise ValidationError("config 必须是 JSON 对象（mapping）")
    return jsonable(dict(config))


def _normalize_capabilities(value) -> list:
    """规范化 capabilities：list 原样保留；字符串包成单元素列表；其它非 list → []。"""
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        return [stripped] if stripped else []
    return []


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------


def list_models(conn, *, enabled_only: bool = False) -> list[ModelConfig]:
    sql = "SELECT * FROM models"
    if enabled_only:
        sql += " WHERE enabled = TRUE"
    sql += " ORDER BY name ASC, id ASC"
    rows = conn.execute(sql).fetchall()
    return [ModelConfig.from_row(r) for r in rows]


def get_model(conn, model_id) -> ModelConfig | None:
    row = conn.execute(
        "SELECT * FROM models WHERE id = %s", (as_uuid(model_id, "model_id"),)
    ).fetchone()
    return ModelConfig.from_row(row) if row else None


def _get_model_for_update(conn, model_id) -> ModelConfig | None:
    """按 id 读取并锁定行（SELECT ... FOR UPDATE），用于读-改-写合并。"""
    row = conn.execute(
        "SELECT * FROM models WHERE id = %s FOR UPDATE",
        (as_uuid(model_id, "model_id"),),
    ).fetchone()
    return ModelConfig.from_row(row) if row else None


def get_model_by_name(conn, name: str) -> ModelConfig | None:
    if not isinstance(name, str):
        return None
    name = name.strip()
    if not name:
        return None
    row = conn.execute(
        "SELECT * FROM models WHERE name = %s ORDER BY id ASC LIMIT 1", (name,)
    ).fetchone()
    return ModelConfig.from_row(row) if row else None


# ---------------------------------------------------------------------------
# 注册 / 配置版本
# ---------------------------------------------------------------------------


def register_model(
    conn,
    name: str,
    *,
    provider: str | None = None,
    model_name: str | None = None,
    endpoint: str | None = None,
    context_limit: int | None = None,
    input_price=None,
    output_price=None,
    config: Mapping[str, Any] | None = None,
    currency: str | None = None,
    credential_ref: str | None = None,
    enabled: bool | None = None,
    actor: str = "system",
    reason: str | None = None,
) -> ModelConfig:
    """按 name 幂等注册模型。

    - 首次注册：写入新行，`config["version"] = 1`，`config["history"] = []`。
    - 同名再次注册：只更新本次显式传入（非 None）的列与 config 键；
      若确有变化则递增配置版本并记录 history；无变化直接返回原行。
    """
    name = _validate_name(name)
    incoming_config = _prepare_config(config)
    raw_columns = {
        "provider": provider,
        "model_name": model_name,
        "endpoint": endpoint,
        "context_limit": context_limit,
        "input_price": input_price,
        "output_price": output_price,
        "currency": currency,
        "credential_ref": credential_ref,
    }
    # 同名 upsert 语义：只有显式传入（非 None）的列才更新已有行
    columns = _normalize_columns(
        {key: value for key, value in raw_columns.items() if value is not None}
    )
    if enabled is not None:
        columns["enabled"] = _normalize_columns({"enabled": enabled})["enabled"]

    # 无唯一索引：用事务级 advisory lock 序列化同名「查询 + 插入 / 合并」
    advisory_xact_lock(conn, "cfap:models:name", name)
    existing = get_model_by_name(conn, name)
    if existing is not None:
        return _merge_existing(
            conn,
            existing,
            columns=columns,
            config_patch=incoming_config,
            actor=actor,
            reason=reason or "register_model upsert",
        )

    now = _utcnow()
    cfg = dict(incoming_config)
    # 首次注册固定初始化保留键，忽略调用方传入值
    cfg["version"] = 1
    cfg["history"] = []
    # M-15：显式规范化，setdefault 对「有值但非 list」是 no-op
    cfg["capabilities"] = _normalize_capabilities(cfg.get("capabilities"))
    insert_fields: dict[str, Any] = {
        "name": name,
        "provider": columns.get("provider"),
        "model_name": columns.get("model_name"),
        "endpoint": columns.get("endpoint"),
        "credential_ref": columns.get("credential_ref"),
        "input_price": columns.get("input_price"),
        "output_price": columns.get("output_price"),
        "currency": columns.get("currency"),
        "context_limit": columns.get("context_limit"),
        "enabled": columns.get("enabled", True),
        "config": cfg,
        "created_at": now,
        "updated_at": now,
    }
    names = ", ".join(insert_fields.keys())
    placeholders = ", ".join(["%s"] * len(insert_fields))
    values = [
        jsonb(v) if key == "config" else v for key, v in insert_fields.items()
    ]
    row = conn.execute(
        f"INSERT INTO models ({names}) VALUES ({placeholders}) RETURNING *", values
    ).fetchone()
    return ModelConfig.from_row(row)


def upsert_model(conn, name: str, **kwargs) -> ModelConfig:
    """`register_model` 的别名（按 name 幂等）。"""
    return register_model(conn, name, **kwargs)


def _merge_existing(
    conn,
    existing: ModelConfig,
    *,
    columns: Mapping[str, Any],
    config_patch: Mapping[str, Any],
    actor: str,
    reason: str | None,
    bump_version: bool = True,
) -> ModelConfig:
    # 合并前用 FOR UPDATE 锁定并读取最新行，避免并发读-改-写丢失配置
    locked = _get_model_for_update(conn, existing.id)
    if locked is not None:
        existing = locked

    column_updates: dict[str, Any] = {}
    changed_fields: list[str] = []
    for key, value in columns.items():
        if getattr(existing, key) != value:
            column_updates[key] = value
            changed_fields.append(key)

    old_config = dict(existing.config or {})
    cfg = dict(old_config)
    config_changed = False
    for key, value in config_patch.items():
        if key in {"version", "history"}:
            # 版本与历史由仓储维护，调用方传入值不直接覆盖
            continue
        if key == "capabilities":
            value = _normalize_capabilities(value)
        if old_config.get(key) != value:
            cfg[key] = value
            config_changed = True

    if not column_updates and not config_changed:
        return existing

    now = _utcnow()
    updates: dict[str, Any] = dict(column_updates)
    if bump_version:
        old_version = old_config.get("version", 1)
        try:
            old_version = int(old_version)
        except (TypeError, ValueError):
            old_version = 1
        new_version = old_version + 1
        history = list(old_config.get("history") or [])
        history.append(
            {
                "version": new_version,
                "updated_at": now.isoformat(),
                "actor": actor,
                "reason": reason,
                "patch": jsonable(dict(config_patch)),
                "changed_fields": sorted(changed_fields),
            }
        )
        cfg["version"] = new_version
        cfg["history"] = history[-_MAX_HISTORY:]
        updates["config"] = cfg
        updates["updated_at"] = now
    elif config_changed or column_updates:
        updates["updated_at"] = now
    if not updates:
        return existing

    assignments = []
    params: list[Any] = []
    for key, value in updates.items():
        assignments.append(f"{key} = %s")
        params.append(jsonb(value) if key == "config" else value)
    params.append(existing.id)
    row = conn.execute(
        f"UPDATE models SET {', '.join(assignments)} WHERE id = %s RETURNING *", params
    ).fetchone()
    return ModelConfig.from_row(row) if row else existing


def update_model_config(
    conn,
    model_id,
    patch: Mapping[str, Any],
    *,
    actor: str = "system",
    reason: str | None = None,
) -> ModelConfig:
    """更新模型配置（JSONB 合并 + 列更新），配置版本递增并保留 history。"""
    if not isinstance(patch, Mapping):
        raise ValidationError("patch 必须是 JSON 对象（mapping）")
    if not patch:
        raise ValidationError("update_model_config 需要非空 patch")
    model = get_model(conn, model_id)
    if model is None:
        raise NotFoundError(f"Model 不存在: {model_id}")

    patch_dict = dict(patch)
    column_candidates: dict[str, Any] = {}
    config_patch: dict[str, Any] = {}
    for key, value in patch_dict.items():
        if key == "config":
            if not isinstance(value, Mapping):
                raise ValidationError("patch.config 必须是 JSON 对象（mapping）")
            config_patch.update(dict(value))
        elif key in _COLUMN_FIELDS:
            column_candidates[key] = value
        else:
            config_patch[key] = value

    columns = _normalize_columns(column_candidates)
    cfg_patch = _prepare_config(config_patch)
    return _merge_existing(
        conn,
        model,
        columns=columns,
        config_patch=cfg_patch,
        actor=actor,
        reason=reason or "update_model_config",
        bump_version=True,
    )


def set_model_enabled(conn, model_id, enabled: bool) -> ModelConfig:
    if not isinstance(enabled, bool):
        raise ValidationError("enabled 必须是布尔值")
    model = get_model(conn, model_id)
    if model is None:
        raise NotFoundError(f"Model 不存在: {model_id}")
    row = conn.execute(
        "UPDATE models SET enabled = %s, updated_at = %s WHERE id = %s RETURNING *",
        (enabled, _utcnow(), model.id),
    ).fetchone()
    return ModelConfig.from_row(row)


def disable_model(conn, model_id) -> ModelConfig:
    return set_model_enabled(conn, model_id, False)


def enable_model(conn, model_id) -> ModelConfig:
    return set_model_enabled(conn, model_id, True)


# ---------------------------------------------------------------------------
# 健康状态
# ---------------------------------------------------------------------------


def set_model_health(
    conn,
    model_id,
    healthy: bool,
    *,
    reason: str | None = None,
    source: str = "manual",
    actor: str = "system",
) -> dict[str, Any]:
    """写入 `models.config["health"]` 并保留健康历史。

    不写 `task_events`（该表要求 task_id，模型是全局实体）；改为：
    - `config["health"]` 当前状态（供 ModelRouter 降级判断）；
    - `config["health_history"]` 最近 50 条检查记录（轻量审计）；
    - 标准 `logging` 日志。
    返回 dict（含 model_id / healthy / checked_at / reason / previous_healthy）。
    """
    if not isinstance(healthy, bool):
        raise ValidationError("healthy 必须是布尔值")
    # M-22：SELECT ... FOR UPDATE 锁行后再合并 config，避免并发 health 写丢历史/覆盖键
    model = _get_model_for_update(conn, model_id)
    if model is None:
        raise NotFoundError(f"Model 不存在: {model_id}")

    now = _utcnow()
    old_config = dict(model.config or {})
    old_health = old_config.get("health")
    if isinstance(old_health, Mapping):
        previous_healthy = old_health.get("healthy")
    elif isinstance(old_health, bool):
        previous_healthy = old_health
    elif old_health is None:
        previous_healthy = None
    else:
        previous_healthy = old_health not in {
            "unhealthy",
            "failed",
            "down",
            "error",
            "false",
        }

    entry = {
        "healthy": healthy,
        "checked_at": now.isoformat(),
        "reason": reason,
        "source": source,
        "actor": actor,
    }
    cfg = dict(old_config)
    cfg["health"] = entry
    # 同时写扁平字段，方便不解析嵌套结构的调用方直接读取
    cfg["healthy"] = healthy
    cfg["health_status"] = "healthy" if healthy else "unhealthy"
    history = list(old_config.get("health_history") or [])
    history.append(entry)
    cfg["health_history"] = history[-_MAX_HEALTH_HISTORY:]

    row = conn.execute(
        "UPDATE models SET config = %s, updated_at = %s WHERE id = %s RETURNING *",
        (jsonb(cfg), now, model.id),
    ).fetchone()
    if row is not None:
        model = ModelConfig.from_row(row)

    if healthy:
        logger.info("模型健康检查通过: model_id=%s name=%s source=%s", model.id, model.name, source)
    else:
        logger.warning(
            "模型健康检查失败: model_id=%s name=%s source=%s reason=%s",
            model.id,
            model.name,
            source,
            reason,
        )
    return {
        "model_id": str(model.id),
        "name": model.name,
        "healthy": healthy,
        "checked_at": entry["checked_at"],
        "reason": reason,
        "source": source,
        "previous_healthy": previous_healthy,
    }
