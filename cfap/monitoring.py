"""CFAP 监控指标采集与告警（CFAP-04 §7 / CFAP-05 §8.3）。

提供三类能力（全部返回 JSON 可序列化 dict，不做外部推送）：

- `collect_health()`：PostgreSQL / OpenMA / OpenSandbox（+ 可选 Ollama）健康检查。
- `collect_metrics()`：任务积压与状态分布、执行状态、事件积压与失败事件、
  租约、今日/本周成本（CostManager）、磁盘用量（`shutil.disk_usage`）。
- `check_alerts()`：服务不可用、任务积压、失败率、成本超阈值、磁盘空间不足、
  过期租约、事件积压、最近关键故障 → 返回告警 list[dict] + logging.warning/error。

CLI：
    python -m cfap.monitoring health      # ✅/❌ 清单，退出码反映必需服务是否全绿
    python -m cfap.monitoring metrics     # JSON
    python -m cfap.monitoring alerts      # JSON
    python -m cfap.monitoring all         # health + metrics + alerts（JSON）

环境变量：
    CFAP_DATABASE_URL   PostgreSQL DSN（生产代码不硬编码 DSN）
    CFAP_OPENMA_URL     OpenMA 地址（默认 http://localhost:8787）
    CFAP_SANDBOX_URL    OpenSandbox 地址（默认 http://127.0.0.1:8095）
    OLLAMA_BASE_URL     Ollama 地址（默认 http://127.0.0.1:11434）
    CFAP_DATA_DIR       数据目录（默认 <repo>/data）
    CFAP_BACKUP_DIR     备份目录（默认 <repo>/backups）
    CFAP_ALERT_*        告警阈值（见 `DEFAULT_THRESHOLDS`）
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from . import db
from .cost_manager import CostManager
from .models import jsonable
from .observability import configure_logging

__all__ = [
    "DEFAULT_OLLAMA_URL",
    "DEFAULT_OPENMA_URL",
    "DEFAULT_SANDBOX_URL",
    "DEFAULT_THRESHOLDS",
    "check_alerts",
    "check_postgres",
    "collect_all",
    "collect_health",
    "collect_metrics",
    "main",
    "resolve_thresholds",
]

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_OPENMA_URL = "http://127.0.0.1:8787"
DEFAULT_SANDBOX_URL = "http://127.0.0.1:8095"
DEFAULT_OLLAMA_URL = "http://127.0.0.1:11434"

_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def _open_url(request: urllib.request.Request, *, timeout: float):
    """本机回环地址绕开 HTTP_PROXY（本机服务不应走代理）。"""
    host = urllib.parse.urlparse(request.full_url).hostname or ""
    if host.lower() in _LOOPBACK_HOSTS:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        return opener.open(request, timeout=timeout)
    return urllib.request.urlopen(request, timeout=timeout)

ENV_OPENMA_URL = "CFAP_OPENMA_URL"
ENV_SANDBOX_URL = "CFAP_SANDBOX_URL"
ENV_OLLAMA_URL = "OLLAMA_BASE_URL"
ENV_OLLAMA_URL_ALT = "CFAP_OLLAMA_URL"
ENV_DATA_DIR = "CFAP_DATA_DIR"
ENV_BACKUP_DIR = "CFAP_BACKUP_DIR"

# 必需健康检查项（CFAP-05 §8.2 / §8.3）：Ollama 作为可选增强项单独展示
REQUIRED_SERVICES: tuple[str, ...] = ("postgres", "openma", "opensandbox")

# 告警阈值（环境变量名 -> (阈值 key, 默认值, 类型)）
DEFAULT_THRESHOLDS: dict[str, float | int] = {
    "backlog": 10,
    "failure_rate": 0.2,
    "daily_cost": 100.0,
    "disk_percent": 85.0,
    "stale_leases": 0,
    "unprocessed_events": 100,
    "recent_failures": 0,
}

_ENV_THRESHOLDS: dict[str, tuple[str, type]] = {
    "backlog": ("CFAP_ALERT_BACKLOG_THRESHOLD", int),
    "failure_rate": ("CFAP_ALERT_FAILURE_RATE", float),
    "daily_cost": ("CFAP_ALERT_DAILY_COST_THRESHOLD", float),
    "disk_percent": ("CFAP_ALERT_DISK_PERCENT", float),
    "stale_leases": ("CFAP_ALERT_STALE_LEASES", int),
    "unprocessed_events": ("CFAP_ALERT_UNPROCESSED_EVENTS", int),
    "recent_failures": ("CFAP_ALERT_RECENT_FAILURES", int),
}

# 兼容调用方传入的别名
_THRESHOLD_ALIASES: dict[str, str] = {
    "task_backlog": "backlog",
    "queued": "backlog",
    "failure_rate_threshold": "failure_rate",
    "daily_cost_threshold": "daily_cost",
    "cost": "daily_cost",
    "disk": "disk_percent",
    "disk_usage_percent": "disk_percent",
    "stale_lease_count": "stale_leases",
    "unprocessed_event_count": "unprocessed_events",
    "recent_failure_count": "recent_failures",
}


def _now_utc() -> datetime:
    return db.utcnow()


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).isoformat()
    return str(value)


def _env(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def resolve_thresholds(
    thresholds: Mapping[str, Any] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> dict[str, float]:
    """解析告警阈值：显式传入 > 环境变量 > 默认值。"""
    env = _env(environ)
    resolved: dict[str, float] = {key: float(value) for key, value in DEFAULT_THRESHOLDS.items()}
    for key, (env_name, caster) in _ENV_THRESHOLDS.items():
        raw = env.get(env_name)
        if raw in (None, ""):
            continue
        try:
            resolved[key] = float(caster(raw))
        except (TypeError, ValueError):
            logger.warning("告警阈值环境变量无效，使用默认值: %s=%r", env_name, raw)
    if isinstance(thresholds, Mapping):
        for raw_key, value in thresholds.items():
            key = _THRESHOLD_ALIASES.get(str(raw_key), str(raw_key))
            if key not in resolved:
                continue
            if isinstance(value, bool):
                continue
            try:
                resolved[key] = float(value)
            except (TypeError, ValueError):
                logger.warning("告警阈值参数无效，已忽略: %s=%r", raw_key, value)
    return resolved


# ---------------------------------------------------------------------------
# HTTP / 健康检查
# ---------------------------------------------------------------------------


def _http_get_json(
    url: str,
    timeout_s: float,
    *,
    http_get=None,
) -> tuple[int, Any]:
    """GET JSON（可注入 http_get(url, timeout_s) -> (status, payload) 便于测试）。"""
    if http_get is not None:
        result = http_get(url, timeout_s)
        if isinstance(result, tuple) and len(result) == 2:
            return int(result[0]), result[1]
        if isinstance(result, Mapping):
            return 200, result
        raise TypeError(f"http_get 返回值非法: {result!r}")
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "cfap-monitoring/1.0"},
        method="GET",
    )
    try:
        with _open_url(request, timeout=timeout_s) as response:
            raw = response.read()
            status = getattr(response, "status", 200)
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read()
        except Exception:  # noqa: BLE001
            raw = b""
        status = exc.code
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        raise RuntimeError(f"请求失败: {exc}") from exc
    if not raw:
        return int(status), None
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        payload = raw.decode("utf-8", errors="replace")
    return int(status), payload


def _status_text(payload: Any) -> str:
    if isinstance(payload, Mapping):
        status = payload.get("status")
        if isinstance(status, str):
            return status.strip().lower()
    return ""


def check_postgres(conn=None, *, dsn: str | None = None) -> dict:
    """检查 PostgreSQL 连通性（SELECT 1）。"""
    started = time.perf_counter()
    own = False
    try:
        if conn is None:
            target = dsn or os.environ.get(db.ENV_DATABASE_URL)
            if not target:
                return {
                    "ok": False,
                    "detail": f"{db.ENV_DATABASE_URL} 未设置，无法连接 PostgreSQL",
                    "latency_ms": 0.0,
                }
            conn = db.connect(target)
            own = True
        row = conn.execute("SELECT 1 AS ok").fetchone()
        if isinstance(row, Mapping):
            value = row.get("ok", row.get("?column?"))
        else:
            value = row[0] if row else None
        ok = value == 1 or value is True
        latency = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": bool(ok),
            "detail": "SELECT 1 成功" if ok else f"SELECT 1 返回异常: {row!r}",
            "latency_ms": latency,
        }
    except Exception as exc:  # noqa: BLE001 - 健康检查失败返回 dict
        latency = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": False,
            "detail": f"{type(exc).__name__}: {exc}",
            "latency_ms": latency,
        }
    finally:
        if own and conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001, S110
                pass


def _check_openma_http(
    url: str, *, timeout_s: float, http_get=None
) -> dict:
    started = time.perf_counter()
    try:
        status_code, payload = _http_get_json(url, timeout_s, http_get=http_get)
    except Exception as exc:  # noqa: BLE001
        latency = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": False,
            "detail": f"{type(exc).__name__}: {exc}",
            "url": url,
            "latency_ms": latency,
        }
    latency = round((time.perf_counter() - started) * 1000, 2)
    status_text = _status_text(payload)
    ok = 200 <= int(status_code) < 300 and status_text in {"ok", "healthy", "up"}
    return {
        "ok": ok,
        "detail": f"HTTP {status_code} status={status_text or '?'}",
        "url": url,
        "latency_ms": latency,
    }


def _check_sandbox_http(url: str, *, timeout_s: float, http_get=None) -> dict:
    started = time.perf_counter()
    try:
        status_code, payload = _http_get_json(url, timeout_s, http_get=http_get)
    except Exception as exc:  # noqa: BLE001
        latency = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": False,
            "detail": f"{type(exc).__name__}: {exc}",
            "url": url,
            "latency_ms": latency,
        }
    latency = round((time.perf_counter() - started) * 1000, 2)
    status_text = _status_text(payload)
    # 必须有明确的健康状态值；空状态（204/非 JSON/缺少 status 字段）不算健康
    ok = 200 <= int(status_code) < 300 and status_text in {"healthy", "ok", "up"}
    return {
        "ok": ok,
        "detail": f"HTTP {status_code} status={status_text or '?'}",
        "url": url,
        "latency_ms": latency,
    }


def _check_ollama_http(url: str, *, timeout_s: float, http_get=None) -> dict:
    started = time.perf_counter()
    try:
        status_code, payload = _http_get_json(url, timeout_s, http_get=http_get)
    except Exception as exc:  # noqa: BLE001
        latency = round((time.perf_counter() - started) * 1000, 2)
        return {
            "ok": False,
            "detail": f"{type(exc).__name__}: {exc}",
            "url": url,
            "latency_ms": latency,
        }
    latency = round((time.perf_counter() - started) * 1000, 2)
    models = payload.get("models") if isinstance(payload, Mapping) else None
    ok = 200 <= int(status_code) < 300 and isinstance(models, list)
    detail = f"HTTP {status_code} models={len(models)}" if isinstance(models, list) else f"HTTP {status_code} 响应非预期"
    return {"ok": ok, "detail": detail, "url": url, "latency_ms": latency}


def collect_health(
    conn=None,
    *,
    dsn: str | None = None,
    openma_adapter=None,
    openma_url: str | None = None,
    sandbox_url: str | None = None,
    ollama_url: str | None = None,
    timeout_s: float = 3.0,
    http_get=None,
    include_ollama: bool = True,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """采集服务健康状态（PG / OpenMA / OpenSandbox / 可选 Ollama）。"""
    env = _env(environ)
    resolved_openma = (
        openma_url
        or env.get(ENV_OPENMA_URL)
        or DEFAULT_OPENMA_URL
    ).rstrip("/")
    resolved_sandbox = (
        sandbox_url
        or env.get(ENV_SANDBOX_URL)
        or DEFAULT_SANDBOX_URL
    ).rstrip("/")
    resolved_ollama = (
        ollama_url
        or env.get(ENV_OLLAMA_URL)
        or env.get(ENV_OLLAMA_URL_ALT)
        or DEFAULT_OLLAMA_URL
    ).rstrip("/")

    services: dict[str, dict] = {}
    services["postgres"] = check_postgres(conn, dsn=dsn)

    if openma_adapter is not None:
        started = time.perf_counter()
        try:
            ok = bool(openma_adapter.health_check())
            detail = f"adapter.health_check()={ok}"
            err = None
        except Exception as exc:  # noqa: BLE001
            ok = False
            detail = f"{type(exc).__name__}: {exc}"
            err = detail
        entry = {
            "ok": ok,
            "detail": detail,
            "url": getattr(openma_adapter, "base_url", resolved_openma),
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
        }
        if err:
            entry["error"] = err
        services["openma"] = entry
    else:
        services["openma"] = _check_openma_http(
            f"{resolved_openma}/health", timeout_s=timeout_s, http_get=http_get
        )

    services["opensandbox"] = _check_sandbox_http(
        f"{resolved_sandbox}/health", timeout_s=timeout_s, http_get=http_get
    )

    if include_ollama:
        services["ollama"] = _check_ollama_http(
            f"{resolved_ollama}/api/tags", timeout_s=timeout_s, http_get=http_get
        )

    required_ok = all(bool(services[name]["ok"]) for name in REQUIRED_SERVICES if name in services)
    ollama_ok = bool(services.get("ollama", {}).get("ok", True))
    return {
        "generated_at": _iso(_now_utc()),
        "services": services,
        "required": list(REQUIRED_SERVICES),
        "all_ok": required_ok,
        "required_ok": required_ok,
        "ollama_ok": ollama_ok,
        "all_services_ok": required_ok and ollama_ok,
    }


# ---------------------------------------------------------------------------
# 指标采集
# ---------------------------------------------------------------------------


def _disk_usage(path: str | os.PathLike[str] | None, default: Path) -> dict:
    configured = Path(path).expanduser() if path else default
    target = configured
    while not target.exists() and target != target.parent:
        target = target.parent
    try:
        usage = shutil.disk_usage(target)
    except OSError as exc:
        return {
            "path": str(configured),
            "measured_path": str(target),
            "exists": configured.exists(),
            "error": f"{type(exc).__name__}: {exc}",
        }
    percent = round((usage.used / usage.total) * 100, 2) if usage.total else 0.0
    return {
        "path": str(configured),
        "measured_path": str(target),
        "exists": configured.exists(),
        "total_bytes": int(usage.total),
        "used_bytes": int(usage.used),
        "free_bytes": int(usage.free),
        "percent_used": percent,
    }


def _cost_summary(cost_manager: CostManager, start_at: datetime, end_at: datetime) -> dict:
    report = cost_manager.generate_cost_report(
        {"start_at": start_at, "end_at": end_at, "limit": 100}
    )
    totals = report.get("totals", {})
    return {
        "amount": totals.get("amount"),
        "currency": (totals.get("currencies") or [None])[0] if totals.get("currencies") else None,
        "entry_count": totals.get("entry_count", 0),
        "quantity": totals.get("quantity"),
        "mixed_currency": report.get("mixed_currency", False),
        "start_at": _iso(start_at),
        "end_at": _iso(end_at),
    }


def collect_metrics(
    conn,
    *,
    cost_manager: CostManager | None = None,
    data_dir: str | os.PathLike[str] | None = None,
    backup_dir: str | os.PathLike[str] | None = None,
    now: datetime | None = None,
    project_root: Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """采集监控指标（全部 JSON 可序列化）。"""
    env = _env(environ)
    current = now or _now_utc()
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    root = project_root or PROJECT_ROOT

    # 1) 任务状态分布 + 积压
    task_rows = conn.execute(
        "SELECT status, COUNT(*) AS count FROM tasks GROUP BY status"
    ).fetchall()
    tasks_by_status = {str(row["status"]): int(row["count"]) for row in task_rows}
    task_total = sum(tasks_by_status.values())

    # 2) 执行状态分布
    execution_rows = conn.execute(
        "SELECT status, COUNT(*) AS count FROM executions GROUP BY status"
    ).fetchall()
    executions_by_status = {str(row["status"]): int(row["count"]) for row in execution_rows}
    execution_total = sum(executions_by_status.values())

    # 3) 事件积压 / 最近失败事件
    event_row = conn.execute(
        "SELECT COUNT(*) AS total, "
        "COUNT(*) FILTER (WHERE processed = FALSE) AS unprocessed "
        "FROM execution_events"
    ).fetchone()
    events_total = int(event_row["total"] or 0) if event_row else 0
    events_unprocessed = int(event_row["unprocessed"] or 0) if event_row else 0

    since = current - timedelta(hours=24)
    failed_event_rows = conn.execute(
        "SELECT id, execution_id, event_type, runtime_event_id, received_at, processed "
        "FROM execution_events "
        "WHERE event_type = 'session_error' AND received_at >= %s "
        "ORDER BY received_at DESC, id DESC LIMIT 10",
        (since,),
    ).fetchall()
    recent_failed_events = [
        {
            "id": str(row["id"]),
            "execution_id": str(row["execution_id"]),
            "event_type": row["event_type"],
            "runtime_event_id": row["runtime_event_id"],
            "received_at": _iso(row["received_at"]),
            "processed": bool(row["processed"]),
        }
        for row in failed_event_rows
    ]

    recent_failed_task_rows = conn.execute(
        "SELECT id, task_id, event_type, from_status, to_status, created_at "
        "FROM task_events "
        "WHERE (event_type IN ('execution_failed', 'failed', 'validation_failed') "
        "       OR to_status = 'failed') "
        "AND created_at >= %s "
        "ORDER BY created_at DESC, id DESC LIMIT 10",
        (since,),
    ).fetchall()
    recent_failed_task_events = [
        {
            "id": str(row["id"]),
            "task_id": str(row["task_id"]),
            "event_type": row["event_type"],
            "from_status": row["from_status"],
            "to_status": row["to_status"],
            "created_at": _iso(row["created_at"]),
        }
        for row in recent_failed_task_rows
    ]

    failed_tasks = tasks_by_status.get("failed", 0)
    recent_failed_tasks = conn.execute(
        "SELECT id, task_code, title, status, updated_at FROM tasks "
        "WHERE status = 'failed' AND updated_at >= %s "
        "ORDER BY updated_at DESC LIMIT 10",
        (since,),
    ).fetchall()
    recent_failed_tasks_list = [
        {
            "id": str(row["id"]),
            "task_code": row["task_code"],
            "title": row["title"],
            "status": row["status"],
            "updated_at": _iso(row["updated_at"]),
        }
        for row in recent_failed_tasks
    ]

    # 4) 租约
    lease_row = conn.execute(
        "SELECT COUNT(*) FILTER (WHERE lease_status = 'active') AS active, "
        "COUNT(*) FILTER (WHERE lease_status = 'active' AND expires_at < %s) AS stale "
        "FROM task_leases",
        (current,),
    ).fetchone()
    leases_active = int(lease_row["active"] or 0) if lease_row else 0
    leases_stale = int(lease_row["stale"] or 0) if lease_row else 0

    # 5) 待审批
    approval_row = conn.execute(
        "SELECT COUNT(*) AS pending FROM approvals WHERE status = 'pending'"
    ).fetchone()
    approvals_pending = int(approval_row["pending"] or 0) if approval_row else 0

    # 6) 成本（今日 / 本周，均按 UTC）
    today_start = current.replace(hour=0, minute=0, second=0, microsecond=0)
    week_start = today_start - timedelta(days=today_start.weekday())
    cm = cost_manager or CostManager(conn)
    cost = {
        "today": _cost_summary(cm, today_start, current),
        "week": _cost_summary(cm, week_start, current),
    }

    # 7) 磁盘
    resolved_data_dir = data_dir or env.get(ENV_DATA_DIR) or (root / "data")
    resolved_backup_dir = backup_dir or env.get(ENV_BACKUP_DIR) or (root / "backups")
    disk = {
        "data_dir": _disk_usage(resolved_data_dir, root / "data"),
        "backup_dir": _disk_usage(resolved_backup_dir, root / "backups"),
    }

    # 8) 失败率（任务终态口径 / 执行口径）
    terminal_task_statuses = ("completed", "accepted", "failed", "rejected")
    terminal_task_count = sum(tasks_by_status.get(s, 0) for s in terminal_task_statuses)
    failed_task_count = tasks_by_status.get("failed", 0) + tasks_by_status.get("rejected", 0)
    task_failure_rate = (
        round(failed_task_count / terminal_task_count, 4) if terminal_task_count else 0.0
    )
    execution_failure_rate = (
        round(executions_by_status.get("failed", 0) / execution_total, 4)
        if execution_total
        else 0.0
    )

    # 计数用独立 COUNT(*)（样本列表有 LIMIT 10，不能拿来当 24h 总量）
    failed_event_count_row = conn.execute(
        "SELECT COUNT(*) AS count FROM execution_events "
        "WHERE event_type = 'session_error' AND received_at >= %s",
        (since,),
    ).fetchone()
    failed_task_event_count_row = conn.execute(
        "SELECT COUNT(*) AS count FROM task_events "
        "WHERE (event_type IN ('execution_failed', 'failed', 'validation_failed') "
        "       OR to_status = 'failed') "
        "AND created_at >= %s",
        (since,),
    ).fetchone()
    failed_event_count = (
        int(failed_event_count_row["count"] or 0) if failed_event_count_row else 0
    )
    failed_task_event_count = (
        int(failed_task_event_count_row["count"] or 0)
        if failed_task_event_count_row
        else 0
    )
    recent_failure_total = failed_event_count + failed_task_event_count

    metrics = {
        "generated_at": _iso(current),
        "tasks": {
            "total": task_total,
            "by_status": tasks_by_status,
            "queued": tasks_by_status.get("queued", 0),
            "dispatching": tasks_by_status.get("dispatching", 0),
            "running": tasks_by_status.get("running", 0),
            "awaiting_approval": tasks_by_status.get("awaiting_approval", 0),
            "completed": tasks_by_status.get("completed", 0),
            "accepted": tasks_by_status.get("accepted", 0),
            "failed": failed_tasks,
            "rejected": tasks_by_status.get("rejected", 0),
            "failure_rate": task_failure_rate,
        },
        "executions": {
            "total": execution_total,
            "by_status": executions_by_status,
            "created": executions_by_status.get("created", 0),
            "running": executions_by_status.get("running", 0),
            "completed": executions_by_status.get("completed", 0),
            "failed": executions_by_status.get("failed", 0),
            "failure_rate": execution_failure_rate,
        },
        "events": {
            "total": events_total,
            "unprocessed": events_unprocessed,
        },
        "leases": {
            "active": leases_active,
            "stale": leases_stale,
        },
        "approvals": {"pending": approvals_pending},
        "cost": cost,
        "disk": disk,
        "failures": {
            "failed_tasks": failed_tasks,
            "recent_failed_tasks": recent_failed_tasks_list,
            "recent_failed_events": recent_failed_events,
            "recent_failed_task_events": recent_failed_task_events,
            "recent_events_24h": recent_failure_total,
        },
    }
    return jsonable(metrics)


# ---------------------------------------------------------------------------
# 告警
# ---------------------------------------------------------------------------


def _add_alert(
    alerts: list[dict],
    alert_type: str,
    *,
    level: str = "warning",
    message: str = "",
    **details: Any,
) -> None:
    alert = {"type": alert_type, "level": level, "message": message, **details}
    alerts.append(alert)
    log_fn = logger.error if level == "critical" else logger.warning
    log_fn(
        "告警[%s] %s: %s",
        alert_type,
        message,
        json.dumps(jsonable(details), ensure_ascii=False, default=str),
    )


def check_alerts(
    metrics: Mapping[str, Any] | None = None,
    *,
    health: Mapping[str, Any] | None = None,
    thresholds: Mapping[str, Any] | None = None,
    environ: Mapping[str, str] | None = None,
) -> list[dict]:
    """根据指标生成告警列表（不推送外部；同时写 warning/error 日志）。"""
    values = metrics if isinstance(metrics, Mapping) else {}
    if health is None and isinstance(values.get("health"), Mapping):
        health = values["health"]
    limits = resolve_thresholds(thresholds, environ=environ)
    alerts: list[dict] = []

    # 1) 服务健康
    if isinstance(health, Mapping):
        services = health.get("services") if isinstance(health.get("services"), Mapping) else {}
        for name, svc in services.items():
            if isinstance(svc, Mapping) and not svc.get("ok", False):
                required = name in REQUIRED_SERVICES
                _add_alert(
                    alerts,
                    f"service_unavailable:{name}",
                    level="critical" if required else "warning",
                    message=(
                        f"必需服务 {name} 健康检查失败"
                        if required
                        else f"可选服务 {name} 健康检查失败（不计入必需项失败）"
                    ),
                    service=name,
                    required=required,
                    detail=svc.get("detail"),
                )

    # 2) 任务积压
    tasks = values.get("tasks") if isinstance(values.get("tasks"), Mapping) else {}
    queued = int(tasks.get("queued", 0) or 0)
    if queued > limits["backlog"]:
        _add_alert(
            alerts,
            "task_backlog_high",
            message=f"任务积压 {queued} 超过阈值 {limits['backlog']:.0f}",
            value=queued,
            threshold=limits["backlog"],
        )

    # 3) 失败率
    task_failure_rate = float(tasks.get("failure_rate", 0) or 0)
    if task_failure_rate > limits["failure_rate"]:
        _add_alert(
            alerts,
            "task_failure_rate_high",
            message=f"任务失败率 {task_failure_rate:.2%} 超过阈值 {limits['failure_rate']:.2%}",
            value=task_failure_rate,
            threshold=limits["failure_rate"],
        )
    executions = values.get("executions") if isinstance(values.get("executions"), Mapping) else {}
    execution_failure_rate = float(executions.get("failure_rate", 0) or 0)
    if execution_failure_rate > limits["failure_rate"]:
        _add_alert(
            alerts,
            "execution_failure_rate_high",
            message=(
                f"执行失败率 {execution_failure_rate:.2%} 超过阈值 "
                f"{limits['failure_rate']:.2%}"
            ),
            value=execution_failure_rate,
            threshold=limits["failure_rate"],
        )

    # 4) 成本超阈值（今日）
    cost = values.get("cost") if isinstance(values.get("cost"), Mapping) else {}
    today = cost.get("today") if isinstance(cost.get("today"), Mapping) else {}
    today_amount_raw = today.get("amount")
    today_amount: Decimal | None = None
    if today_amount_raw is not None:
        try:
            today_amount = Decimal(str(today_amount_raw))
        except (InvalidOperation, ValueError):
            today_amount = None
    if today_amount is not None and today_amount > Decimal(str(limits["daily_cost"])):
        _add_alert(
            alerts,
            "daily_cost_exceeded",
            message=(
                f"今日成本 {today_amount} 超过阈值 {limits['daily_cost']:.2f}"
            ),
            value=str(today_amount),
            threshold=limits["daily_cost"],
            currency=today.get("currency"),
        )

    # 5) 磁盘空间
    disk = values.get("disk") if isinstance(values.get("disk"), Mapping) else {}
    for key, usage in disk.items():
        if not isinstance(usage, Mapping):
            continue
        percent = usage.get("percent_used")
        if percent is None:
            continue
        try:
            percent_value = float(percent)
        except (TypeError, ValueError):
            continue
        if percent_value > limits["disk_percent"]:
            _add_alert(
                alerts,
                f"disk_usage_high:{key}",
                message=(
                    f"磁盘 {key} 使用率 {percent_value:.2f}% 超过阈值 "
                    f"{limits['disk_percent']:.2f}%"
                ),
                value=percent_value,
                threshold=limits["disk_percent"],
                path=usage.get("path"),
            )

    # 6) 过期租约
    leases = values.get("leases") if isinstance(values.get("leases"), Mapping) else {}
    stale_leases = int(leases.get("stale", 0) or 0)
    if stale_leases > limits["stale_leases"]:
        _add_alert(
            alerts,
            "stale_leases",
            message=f"存在 {stale_leases} 个过期租约（阈值 {limits['stale_leases']:.0f}）",
            value=stale_leases,
            threshold=limits["stale_leases"],
        )

    # 7) 未处理事件积压
    events = values.get("events") if isinstance(values.get("events"), Mapping) else {}
    unprocessed = int(events.get("unprocessed", 0) or 0)
    if unprocessed > limits["unprocessed_events"]:
        _add_alert(
            alerts,
            "unprocessed_events_high",
            message=f"未处理事件 {unprocessed} 超过阈值 {limits['unprocessed_events']:.0f}",
            value=unprocessed,
            threshold=limits["unprocessed_events"],
        )

    # 8) 最近关键故障
    failures = values.get("failures") if isinstance(values.get("failures"), Mapping) else {}
    recent = int(failures.get("recent_events_24h", 0) or 0)
    if recent > limits["recent_failures"]:
        _add_alert(
            alerts,
            "recent_failures",
            message=f"最近 24h 出现 {recent} 条失败事件/任务失败记录",
            value=recent,
            threshold=limits["recent_failures"],
        )

    return jsonable(alerts)


def collect_all(
    conn=None,
    *,
    dsn: str | None = None,
    openma_adapter=None,
    http_get=None,
    thresholds: Mapping[str, Any] | None = None,
    environ: Mapping[str, str] | None = None,
    timeout_s: float = 3.0,
    data_dir=None,
    backup_dir=None,
    include_ollama: bool = True,
) -> dict:
    """一次性采集健康 + 指标 + 告警（健康检查复用同一连接）。"""
    env = _env(environ)
    own_conn = None
    try:
        if conn is None:
            target = dsn or env.get(db.ENV_DATABASE_URL)
            if target:
                try:
                    conn = db.connect(target)
                    own_conn = conn
                except Exception:  # noqa: BLE001 - 连接失败交给健康检查报告
                    conn = None
        health = collect_health(
            conn,
            dsn=dsn,
            openma_adapter=openma_adapter,
            timeout_s=timeout_s,
            http_get=http_get,
            include_ollama=include_ollama,
            environ=environ,
        )
        if conn is not None:
            metrics = collect_metrics(
                conn,
                data_dir=data_dir,
                backup_dir=backup_dir,
                environ=environ,
            )
        else:
            metrics = {"error": "数据库不可用，无法采集指标"}
        alerts = check_alerts(metrics, health=health, thresholds=thresholds, environ=environ)
        return jsonable(
            {
                "generated_at": _iso(_now_utc()),
                "health": health,
                "metrics": metrics,
                "alerts": alerts,
            }
        )
    finally:
        if own_conn is not None:
            try:
                own_conn.close()
            except Exception:  # noqa: BLE001, S110
                pass


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _print_health(health: Mapping[str, Any]) -> None:
    services = health.get("services", {})
    for name in ("postgres", "openma", "opensandbox", "ollama"):
        svc = services.get(name)
        if not isinstance(svc, Mapping):
            continue
        ok = bool(svc.get("ok"))
        if ok:
            mark = "✅"
        elif name == "ollama":
            mark = "⚠️"
        else:
            mark = "❌"
        detail = svc.get("detail") or ""
        latency = svc.get("latency_ms")
        suffix = f" ({latency} ms)" if latency is not None else ""
        print(f"{mark} {name}: {detail}{suffix}")
    required_ok = bool(health.get("all_ok"))
    print(
        f"\n汇总: 必需服务 {'全部通过' if required_ok else '存在失败'}"
        f"（postgres/openma/opensandbox）"
        f"，Ollama {'可用' if health.get('ollama_ok') else '不可用（可选）'}"
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cfap.monitoring",
        description="CFAP 监控：健康检查 / 指标采集 / 告警（不推送外部）",
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="all",
        choices=["health", "metrics", "alerts", "all"],
        help="health=健康清单；metrics=指标；alerts=告警；all=全部（默认）",
    )
    parser.add_argument("--timeout", type=float, default=3.0, help="HTTP 健康检查超时秒（默认 3）")
    parser.add_argument("--no-ollama", action="store_true", help="跳过 Ollama 健康检查")
    parser.add_argument(
        "--backend",
        choices=["stub", "openma"],
        default="openma",
        help="OpenMA 健康检查方式（默认直接 HTTP GET /health；openma 也可走适配器）",
    )
    return parser


def _build_adapter(args: argparse.Namespace):
    """按 `--backend` 构造 OpenMA 健康检查适配器（失败时回退 HTTP 探测）。"""
    if getattr(args, "backend", "openma") == "openma":
        # 复用 OpenMAAdapter.health_check（与 Dispatcher 使用同一判定逻辑）
        try:
            from .openma_adapter import OpenMAAdapter

            url = os.environ.get(ENV_OPENMA_URL) or DEFAULT_OPENMA_URL
            return OpenMAAdapter(url, timeout_s=max(1.0, min(args.timeout, 10.0)))
        except Exception:  # noqa: BLE001 - 构造失败时回退 HTTP 探测
            return None
    return None


def _database_error_payload(stage: str, exc: Exception) -> dict:
    return {
        "error": "数据库不可用，无法采集指标" if stage == "connect" else "采集指标失败",
        "stage": stage,
        "detail": f"{type(exc).__name__}: {exc}",
    }


def _collect_metrics_with_conn(*, stage: str = "metrics"):
    """连接并采集指标；返回 (metrics, exit_code)。失败时返回 JSON 错误并带非 0 退出码。"""
    try:
        conn = db.connect()
    except Exception as exc:  # noqa: BLE001 - CLI 需要可读错误而不是 traceback
        print(
            json.dumps(
                jsonable(_database_error_payload("connect", exc)),
                ensure_ascii=False,
                indent=2,
                default=str,
            )
        )
        return None, 2
    try:
        try:
            metrics = collect_metrics(conn)
        except Exception as exc:  # noqa: BLE001
            print(
                json.dumps(
                    jsonable(_database_error_payload(stage, exc)),
                    ensure_ascii=False,
                    indent=2,
                    default=str,
                )
            )
            return None, 2
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001, S110 - 关闭失败不影响退出码
            pass
    return metrics, 0


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging()
    adapter = _build_adapter(args)

    if args.command == "health":
        health = collect_health(
            openma_adapter=adapter,
            timeout_s=args.timeout,
            include_ollama=not args.no_ollama,
        )
        _print_health(health)
        # 退出码只反映必需服务（postgres/openma/opensandbox）；Ollama 是可选项
        return 0 if health.get("all_ok") else 1

    if args.command == "metrics":
        # 不采集健康（避免无用的 HTTP 探测），只做数据库指标
        metrics, code = _collect_metrics_with_conn(stage="metrics")
        if code != 0:
            return code
        print(json.dumps(jsonable(metrics), ensure_ascii=False, indent=2, default=str))
        return 0

    if args.command == "alerts":
        health = collect_health(
            openma_adapter=adapter,
            timeout_s=args.timeout,
            include_ollama=not args.no_ollama,
        )
        metrics, code = _collect_metrics_with_conn(stage="metrics")
        if code != 0:
            return code
        alerts = check_alerts(metrics, health=health)
        print(json.dumps(jsonable(alerts), ensure_ascii=False, indent=2, default=str))
        # 只有 critical 告警才使退出码非 0（可选服务如 Ollama 只是 warning）
        return 1 if any(alert.get("level") == "critical" for alert in alerts) else 0

    result = collect_all(
        openma_adapter=adapter,
        timeout_s=args.timeout,
        include_ollama=not args.no_ollama,
    )
    print(json.dumps(jsonable(result), ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI 入口
    sys.exit(main())
