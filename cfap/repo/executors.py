"""executors 表仓储（执行器注册 / 独立配置 / 变更审计 / 故障识别）。

P3（模型与执行器扩展）新增，不修改 001_init.sql 的表结构：
- 执行器分类（CFAP-05 §6.4）：`openma_agent` / `ollama_local` / `stub` /
  `script`。已淘汰的 `reasonix` 在注册入口直接拒绝（ValidationError）。
- 变更审计：`executors.config["audit_log"]` JSONB 追加（不建新表，因为
  task_events 需要 task_id，而执行器是全局配置实体；也不写 agent_sessions）。
  每条记录包含 event / action / at / actor / reason 与变更摘要。
- 配置版本：`config["version"]` 从 1 起，`update_executor_config` 递增并
  在 `config["history"]` 追加；enabled 切换只写 audit_log（不改配置版本，
  因为 enabled 是独立列，避免配置版本被开关操作污染）。
- 故障识别：`check_executor` 返回统一 dict，识别 enabled=False 或
  `config["health"]` / `config["healthy"]` / `config["status"]` 标记的故障。
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from ..errors import NotFoundError, ValidationError
from ..models import Executor, jsonable
from . import advisory_xact_lock, as_uuid, jsonb

logger = logging.getLogger(__name__)

# CFAP-05 §6.4 执行器分类约定
ALLOWED_EXECUTOR_TYPES: tuple[str, ...] = (
    "openma_agent",
    "ollama_local",
    "stub",
    "script",
)

# 已淘汰执行器：明确拒绝注册
DEPRECATED_EXECUTOR_TYPES: tuple[str, ...] = ("reasonix",)

_DEFAULT_RUNTIME_TYPES: dict[str, str] = {
    "openma_agent": "openma",
    "ollama_local": "ollama",
    "stub": "stub",
    "script": "script",
}

_MAX_HISTORY = 200
_MAX_AUDIT_LOG = 200

# 由仓储维护的保留配置键：调用方传入值不得覆盖或清空
_RESERVED_CONFIG_KEYS: frozenset[str] = frozenset({"version", "history", "audit_log"})

_UNHEALTHY_STATUSES = frozenset({"unhealthy", "failed", "down", "error", "disabled", "false", "0"})

# 可直接更新到 executors 列的字段
_COLUMN_FIELDS: frozenset[str] = frozenset(
    {"runtime_type", "max_concurrency", "timeout_seconds", "enabled"}
)


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _validate_name(name) -> str:
    if not isinstance(name, str):
        raise ValidationError("执行器 name 必须是非空字符串")
    normalized = name.strip()
    if not normalized:
        raise ValidationError("执行器 name 必须是非空字符串")
    if len(normalized) > 128:
        raise ValidationError("执行器 name 长度不能超过 128")
    return normalized


def validate_executor_type(executor_type) -> str:
    """校验执行器类型；reasonix 已淘汰，任何情况下都拒绝登记。"""
    if not isinstance(executor_type, str) or not executor_type.strip():
        raise ValidationError("executor_type 必须是非空字符串")
    normalized = executor_type.strip().lower()
    if normalized in DEPRECATED_EXECUTOR_TYPES:
        raise ValidationError(
            f"执行器类型 {executor_type!r} 已淘汰（reasonix 不得再登记）"
        )
    if normalized not in ALLOWED_EXECUTOR_TYPES:
        raise ValidationError(
            f"不支持的执行器类型: {executor_type!r}，允许值: {', '.join(ALLOWED_EXECUTOR_TYPES)}"
        )
    return normalized


def _validate_runtime_type(value) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValidationError("runtime_type 必须是非空字符串")
    if len(value) > 32:
        raise ValidationError("runtime_type 长度不能超过 32")
    return value


def _validate_positive_int(value, field_name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError(f"{field_name} 必须是正整数: {value!r}")
    if value <= 0:
        raise ValidationError(f"{field_name} 必须大于 0: {value!r}")
    return value


def _prepare_config(config) -> dict[str, Any]:
    if config is None:
        return {}
    if not isinstance(config, Mapping):
        raise ValidationError("config 必须是 JSON 对象（mapping）")
    return jsonable(dict(config))


def _normalize_columns(fields: Mapping[str, Any]) -> dict[str, Any]:
    prepared: dict[str, Any] = {}
    for key, value in fields.items():
        if key not in _COLUMN_FIELDS:
            continue
        if key == "runtime_type":
            prepared[key] = _validate_runtime_type(value)
        elif key == "max_concurrency" or key == "timeout_seconds":
            prepared[key] = _validate_positive_int(value, key)
        elif key == "enabled":
            if not isinstance(value, bool):
                raise ValidationError("enabled 必须是布尔值")
            prepared[key] = value
    return prepared


def _append_audit(
    cfg: dict[str, Any], entry: Mapping[str, Any]
) -> list[dict[str, Any]]:
    log = list(cfg.get("audit_log") or [])
    log.append(dict(entry))
    return log[-_MAX_AUDIT_LOG:]


def _append_history(cfg: dict[str, Any], entry: Mapping[str, Any]) -> list[dict[str, Any]]:
    history = list(cfg.get("history") or [])
    history.append(dict(entry))
    return history[-_MAX_HISTORY:]


def _config_version(config: Mapping[str, Any] | None) -> int:
    raw = (config or {}).get("version", 1)
    try:
        return int(raw)
    except (TypeError, ValueError):
        return 1


# ---------------------------------------------------------------------------
# 查询
# ---------------------------------------------------------------------------


def list_executors(
    conn, *, enabled_only: bool = False, executor_type: str | None = None
) -> list[Executor]:
    where: list[str] = []
    params: list[Any] = []
    if enabled_only:
        where.append("enabled = TRUE")
    if executor_type is not None:
        normalized = validate_executor_type(executor_type)
        where.append("executor_type = %s")
        params.append(normalized)
    sql = "SELECT * FROM executors"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY name ASC, id ASC"
    rows = conn.execute(sql, params).fetchall()
    return [Executor.from_row(r) for r in rows]


def get_executor(conn, executor_id) -> Executor | None:
    row = conn.execute(
        "SELECT * FROM executors WHERE id = %s", (as_uuid(executor_id, "executor_id"),)
    ).fetchone()
    return Executor.from_row(row) if row else None


def _get_executor_for_update(conn, executor_id) -> Executor | None:
    """按 id 读取并锁定行（SELECT ... FOR UPDATE），用于读-改-写合并。"""
    row = conn.execute(
        "SELECT * FROM executors WHERE id = %s FOR UPDATE",
        (as_uuid(executor_id, "executor_id"),),
    ).fetchone()
    return Executor.from_row(row) if row else None


def get_executor_by_name(conn, name: str) -> Executor | None:
    if not isinstance(name, str):
        return None
    name = name.strip()
    if not name:
        return None
    row = conn.execute(
        "SELECT * FROM executors WHERE name = %s ORDER BY id ASC LIMIT 1", (name,)
    ).fetchone()
    return Executor.from_row(row) if row else None


# ---------------------------------------------------------------------------
# 注册 / 配置 / 开关 / 审计
# ---------------------------------------------------------------------------


def register_executor(
    conn,
    name: str,
    executor_type: str,
    *,
    runtime_type: str | None = None,
    config: Mapping[str, Any] | None = None,
    max_concurrency: int | None = None,
    timeout_seconds: int | None = None,
    enabled: bool | None = None,
    actor: str = "system",
    reason: str | None = None,
) -> Executor:
    """注册执行器（按 name 幂等；reasonix 被拒绝）。

    - 首次注册：`config["version"] = 1`，`history=[]`，`audit_log=[]`。
    - 同名再次注册：只更新显式传入（非 None）的字段 / config 键，变化时
      递增配置版本并追加审计。
    """
    name = _validate_name(name)
    normalized_type = validate_executor_type(executor_type)
    incoming_config = _prepare_config(config)

    raw_columns = {
        "runtime_type": runtime_type,
        "max_concurrency": max_concurrency,
        "timeout_seconds": timeout_seconds,
    }
    if enabled is not None:
        raw_columns["enabled"] = enabled
    columns = _normalize_columns(
        {key: value for key, value in raw_columns.items() if value is not None}
    )

    # 无唯一索引：用事务级 advisory lock 序列化同名「查询 + 插入 / 合并」
    advisory_xact_lock(conn, "cfap:executors:name", name)
    existing = get_executor_by_name(conn, name)
    if existing is not None:
        return _merge_existing_executor(
            conn,
            existing,
            executor_type=normalized_type,
            columns=columns,
            config_patch=incoming_config,
            actor=actor,
            reason=reason or "register_executor upsert",
        )

    now = _utcnow()
    cfg = dict(incoming_config)
    # 首次注册固定初始化保留键，忽略调用方传入值
    cfg["version"] = 1
    cfg["history"] = []
    cfg["audit_log"] = []
    insert_fields: dict[str, Any] = {
        "name": name,
        "executor_type": normalized_type,
        # H-25：runtime_type 默认值只在 insert 路径填充；merge 路径不把默认值当显式变更
        "runtime_type": columns.get("runtime_type")
        if "runtime_type" in columns
        else _DEFAULT_RUNTIME_TYPES.get(normalized_type),
        "config": cfg,
        "enabled": columns.get("enabled", True),
        "max_concurrency": columns.get("max_concurrency"),
        "timeout_seconds": columns.get("timeout_seconds"),
        "created_at": now,
    }
    names = ", ".join(insert_fields.keys())
    placeholders = ", ".join(["%s"] * len(insert_fields))
    values = [
        jsonb(v) if key == "config" else v for key, v in insert_fields.items()
    ]
    row = conn.execute(
        f"INSERT INTO executors ({names}) VALUES ({placeholders}) RETURNING *", values
    ).fetchone()
    return Executor.from_row(row)


def _merge_existing_executor(
    conn,
    existing: Executor,
    *,
    executor_type: str,
    columns: Mapping[str, Any],
    config_patch: Mapping[str, Any],
    actor: str,
    reason: str | None,
) -> Executor:
    # 合并前用 FOR UPDATE 锁定并读取最新行，避免并发读-改-写丢失审计/配置
    locked = _get_executor_for_update(conn, existing.id)
    if locked is not None:
        existing = locked

    column_updates: dict[str, Any] = {}
    changed_fields: list[str] = []
    if existing.executor_type != executor_type:
        column_updates["executor_type"] = executor_type
        changed_fields.append("executor_type")
    for key, value in columns.items():
        if getattr(existing, key) != value:
            column_updates[key] = value
            changed_fields.append(key)

    old_config = dict(existing.config or {})
    cfg = dict(old_config)
    applied: dict[str, Any] = {}
    # M-13：保留键不参与合并（也不写入 patch 摘要）
    effective_patch = {
        key: value
        for key, value in config_patch.items()
        if key not in _RESERVED_CONFIG_KEYS
    }
    for key, value in effective_patch.items():
        if old_config.get(key) != value:
            cfg[key] = value
            applied[key] = value
    config_changed = bool(applied)
    if not column_updates and not config_changed:
        return existing

    # M-20：仅改 config 时 changed_fields 也要包含变更的 config 键
    changed_fields = sorted(set(changed_fields) | set(applied))

    now = _utcnow()
    new_version = _config_version(old_config) + 1
    cfg["version"] = new_version
    cfg["history"] = _append_history(
        cfg,
        {
            "version": new_version,
            "updated_at": now.isoformat(),
            "actor": actor,
            "reason": reason,
            "patch": jsonable(dict(effective_patch)),
            "changed_fields": changed_fields,
        },
    )
    cfg["audit_log"] = _append_audit(
        cfg,
        {
            "event": "updated",
            "action": "update_config",
            "at": now.isoformat(),
            "actor": actor,
            "reason": reason,
            "version": new_version,
            "changed_fields": changed_fields,
            "patch": jsonable(dict(effective_patch)),
        },
    )
    updates: dict[str, Any] = dict(column_updates)
    updates["config"] = cfg
    assignments = ", ".join(f"{key} = %s" for key in updates)
    params = [
        jsonb(value) if key == "config" else value for key, value in updates.items()
    ]
    params.append(existing.id)
    row = conn.execute(
        f"UPDATE executors SET {assignments} WHERE id = %s RETURNING *", params
    ).fetchone()
    return Executor.from_row(row) if row else existing


def update_executor_config(
    conn,
    executor_id,
    patch: Mapping[str, Any],
    *,
    actor: str = "system",
    reason: str | None = None,
) -> Executor:
    """更新执行器配置（config 版本递增 + history + audit_log 审计）。"""
    if not isinstance(patch, Mapping):
        raise ValidationError("patch 必须是 JSON 对象（mapping）")
    if not patch:
        raise ValidationError("update_executor_config 需要非空 patch")
    executor = _get_executor_for_update(conn, executor_id)
    if executor is None:
        raise NotFoundError(f"Executor 不存在: {executor_id}")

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
    cfg_patch = {
        key: value
        for key, value in _prepare_config(config_patch).items()
        if key not in _RESERVED_CONFIG_KEYS
    }
    if not cfg_patch and not columns:
        return executor

    now = _utcnow()
    old_config = dict(executor.config or {})
    cfg = dict(old_config)
    cfg.update(cfg_patch)
    new_version = _config_version(old_config) + 1
    changed_fields = sorted(set(list(cfg_patch) + list(columns)))
    cfg["version"] = new_version
    cfg["history"] = _append_history(
        cfg,
        {
            "version": new_version,
            "updated_at": now.isoformat(),
            "actor": actor,
            "reason": reason,
            "patch": jsonable(patch_dict),
            "changed_fields": changed_fields,
        },
    )
    cfg["audit_log"] = _append_audit(
        cfg,
        {
            "event": "config_updated",
            "action": "update_config",
            "at": now.isoformat(),
            "actor": actor,
            "reason": reason,
            "version": new_version,
            "changed_fields": changed_fields,
            "patch": jsonable(patch_dict),
        },
    )

    updates: dict[str, Any] = dict(columns)
    updates["config"] = cfg
    assignments = ", ".join(f"{key} = %s" for key in updates)
    params = [
        jsonb(value) if key == "config" else value for key, value in updates.items()
    ]
    params.append(executor.id)
    row = conn.execute(
        f"UPDATE executors SET {assignments} WHERE id = %s RETURNING *", params
    ).fetchone()
    return Executor.from_row(row) if row else executor


def set_executor_enabled(
    conn,
    executor_id,
    enabled: bool,
    *,
    actor: str = "system",
    reason: str | None = None,
) -> Executor:
    """启用/禁用执行器，并在 config["audit_log"] 追加审计记录。"""
    if not isinstance(enabled, bool):
        raise ValidationError("enabled 必须是布尔值")
    executor = _get_executor_for_update(conn, executor_id)
    if executor is None:
        raise NotFoundError(f"Executor 不存在: {executor_id}")
    if executor.enabled == enabled:
        return executor

    now = _utcnow()
    old_config = dict(executor.config or {})
    cfg = dict(old_config)
    cfg["audit_log"] = _append_audit(
        cfg,
        {
            "event": "enabled" if enabled else "disabled",
            "action": "enable" if enabled else "disable",
            "at": now.isoformat(),
            "actor": actor,
            "reason": reason,
            "enabled": enabled,
        },
    )
    row = conn.execute(
        "UPDATE executors SET enabled = %s, config = %s WHERE id = %s RETURNING *",
        (enabled, jsonb(cfg), executor.id),
    ).fetchone()
    logger.info(
        "执行器状态变更: executor_id=%s name=%s enabled=%s actor=%s reason=%s",
        executor.id,
        executor.name,
        enabled,
        actor,
        reason,
    )
    return Executor.from_row(row) if row else executor


def disable_executor(conn, executor_id, *, actor: str = "system", reason: str | None = None) -> Executor:
    return set_executor_enabled(conn, executor_id, False, actor=actor, reason=reason)


def enable_executor(conn, executor_id, *, actor: str = "system", reason: str | None = None) -> Executor:
    return set_executor_enabled(conn, executor_id, True, actor=actor, reason=reason)


# ---------------------------------------------------------------------------
# 故障识别
# ---------------------------------------------------------------------------


def _health_from_config(cfg: Mapping[str, Any] | None) -> tuple[bool, str | None]:
    cfg = cfg or {}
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
    if cfg.get("disabled") is True:
        return False, "disabled=true"
    if cfg.get("available") is False:
        return False, "available=false"
    if cfg.get("failed") is True:
        return False, "failed=true"
    status = cfg.get("status")
    if status is not None and str(status).strip().lower() in _UNHEALTHY_STATUSES:
        return False, f"status={status}"
    return True, None


def check_executor(conn, executor_id) -> dict[str, Any]:
    """执行器故障识别：返回统一健康状态 dict（不联网、不改库）。"""
    executor = get_executor(conn, executor_id)
    if executor is None:
        raise NotFoundError(f"Executor 不存在: {executor_id}")
    if not executor.enabled:
        return {
            "executor_id": str(executor.id),
            "name": executor.name,
            "executor_type": executor.executor_type,
            "runtime_type": executor.runtime_type,
            "enabled": False,
            "healthy": False,
            "available": False,
            "reason": "executor_disabled",
            "source": "enabled",
        }
    healthy, reason = _health_from_config(executor.config)
    return {
        "executor_id": str(executor.id),
        "name": executor.name,
        "executor_type": executor.executor_type,
        "runtime_type": executor.runtime_type,
        "enabled": True,
        "healthy": healthy,
        "available": healthy,
        "reason": reason,
        "source": "config" if not healthy else "ok",
    }


def set_executor_health(
    conn,
    executor_id,
    healthy: bool,
    *,
    reason: str | None = None,
    actor: str = "system",
) -> dict[str, Any]:
    """写入 `executors.config["health"]` 并追加审计记录。"""
    if not isinstance(healthy, bool):
        raise ValidationError("healthy 必须是布尔值")
    executor = _get_executor_for_update(conn, executor_id)
    if executor is None:
        raise NotFoundError(f"Executor 不存在: {executor_id}")
    now = _utcnow()
    old_config = dict(executor.config or {})
    cfg = dict(old_config)
    entry = {
        "healthy": healthy,
        "checked_at": now.isoformat(),
        "reason": reason,
        "actor": actor,
    }
    cfg["health"] = entry
    previous, _ = _health_from_config(old_config)
    cfg["audit_log"] = _append_audit(
        cfg,
        {
            "event": "health_changed",
            "action": "health_check",
            "at": now.isoformat(),
            "actor": actor,
            "reason": reason,
            "healthy": healthy,
            "previous_healthy": previous,
        },
    )
    row = conn.execute(
        "UPDATE executors SET config = %s WHERE id = %s RETURNING *",
        (jsonb(cfg), executor.id),
    ).fetchone()
    if row is not None:
        executor = Executor.from_row(row)
    return {
        "executor_id": str(executor.id),
        "name": executor.name,
        "healthy": healthy,
        "checked_at": entry["checked_at"],
        "reason": reason,
        "previous_healthy": previous,
    }
