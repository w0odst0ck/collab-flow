"""CFAP 统一日志与可观测性配置（CFAP-04 §7 / CFAP-05 §8.3）。

职责：
- 统一 logger 配置：日志级别 `CFAP_LOG_LEVEL`、输出格式 `CFAP_LOG_FORMAT`
  （text / json）、文件输出 `CFAP_LOG_FILE`（目录自动创建）。
- 统一日志字段（CFAP-04 §7.2）：timestamp / level / service / logger / event /
  message，以及可选的 request_id / task_id / execution_id 等关联字段。
- 日志通道（service）：
    cfap.api            API 请求日志（当前阶段无独立 API 进程，提供可复用入口）
    cfap-dispatcher     Dispatcher 调度 / 租约 / 分发
    cfap-runtime        OpenMA Runtime 调用
    cfap-event-worker   事件接收与处理
    cfap-model          模型路由与健康检查
    cfap-cost           成本计算 / 落账 / 告警
    cfap-security       审批与安全审计事件
- 敏感信息脱敏：`redact()` / `redact_text()`，保证 API Key、密码、DSN 口令
  不进入日志（CFAP-04 §4.3）。

本模块只依赖标准库，可在任何 cfap 模块中安全导入（不会反向依赖业务模块）。
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

__all__ = [
    "DEFAULT_LOG_FORMAT",
    "ENV_LOG_FILE",
    "ENV_LOG_FORMAT",
    "ENV_LOG_LEVEL",
    "ENV_LOG_SERVICE",
    "JsonFormatter",
    "TextFormatter",
    "configure_logging",
    "get_logger",
    "log_api_request",
    "log_event",
    "log_security_event",
    "redact",
    "redact_text",
    "reset_logging",
    "service_for_logger",
]

ENV_LOG_LEVEL = "CFAP_LOG_LEVEL"
ENV_LOG_FILE = "CFAP_LOG_FILE"
ENV_LOG_FORMAT = "CFAP_LOG_FORMAT"
ENV_LOG_SERVICE = "CFAP_LOG_SERVICE"

DEFAULT_LEVEL = "INFO"
DEFAULT_LOG_FORMAT = "text"

# 日志通道（service）名（CFAP-04 §7.1 的 8 类日志）
SERVICE_API = "cfap-api"
SERVICE_DISPATCHER = "cfap-dispatcher"
SERVICE_RUNTIME = "cfap-runtime"
SERVICE_EVENT_WORKER = "cfap-event-worker"
SERVICE_MODEL = "cfap-model"
SERVICE_COST = "cfap-cost"
SERVICE_SECURITY = "cfap-security"
SERVICE_MONITORING = "cfap-monitoring"
SERVICE_BACKUP = "cfap-backup"

SERVICE_NAMES: tuple[str, ...] = (
    SERVICE_API,
    SERVICE_DISPATCHER,
    SERVICE_RUNTIME,
    SERVICE_EVENT_WORKER,
    SERVICE_MODEL,
    SERVICE_COST,
    SERVICE_SECURITY,
    SERVICE_MONITORING,
    SERVICE_BACKUP,
)

# logger 名 -> service 名（默认映射；调用方也可用 get_logger(name, service=...) 覆盖）
_LOGGER_SERVICE_PREFIXES: tuple[tuple[str, str], ...] = (
    ("cfap.api", SERVICE_API),
    ("cfap.dispatcher", SERVICE_DISPATCHER),
    ("cfap.openma_adapter", SERVICE_RUNTIME),
    ("cfap.runtime_adapter", SERVICE_RUNTIME),
    ("cfap.event_worker", SERVICE_EVENT_WORKER),
    ("cfap.model_router", SERVICE_MODEL),
    ("cfap.cost_manager", SERVICE_COST),
    ("cfap.budget_guard", SERVICE_COST),
    ("cfap.approval_manager", SERVICE_SECURITY),
    ("cfap.security", SERVICE_SECURITY),
    ("cfap.monitoring", SERVICE_MONITORING),
    ("cfap.backup", SERVICE_BACKUP),
)

# 日志字段名（CFAP-04 §7.2）+ 常用业务关联字段
_KNOWN_FIELDS: tuple[str, ...] = (
    "request_id",
    "task_id",
    "execution_id",
    "event",
    "status",
    "error",
    "duration_ms",
    "method",
    "path",
    "status_code",
)

# 明确视为敏感的键（api key / 密码 / 令牌）
_SENSITIVE_KEY_SUBSTRINGS = (
    "password",
    "passwd",
    "secret",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "credential",
    "private_key",
    "access_key",
    "refresh_token",
    "access_token",
    "id_token",
)

# tokens / 计数类字段不是敏感信息，避免脱敏误伤
_NON_SENSITIVE_TOKEN_KEYS = frozenset(
    {
        "input_tokens",
        "output_tokens",
        "cached_input_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
        "total_tokens",
        "token_count",
        "tokens",
    }
)

_DSN_PASSWORD_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/@\s]+:)([^@\s]+)(@)")
_BEARER_RE = re.compile(r"(?i)(bearer\s+)([A-Za-z0-9._\-]+)")


def service_for_logger(name: str) -> str:
    """按 logger 名推断 service 名（未命中时回退到 `cfap`）。"""
    if not isinstance(name, str) or not name:
        return "cfap"
    for prefix, service in _LOGGER_SERVICE_PREFIXES:
        if name == prefix or name.startswith(prefix + "."):
            return service
    return "cfap"


def _is_sensitive_key(key: str) -> bool:
    lowered = str(key).lower()
    if lowered in _NON_SENSITIVE_TOKEN_KEYS:
        return False
    if lowered in {"token", "lease_token", "auth_token"}:
        return True
    if lowered.endswith("_token") and "tokens" not in lowered:
        return True
    return any(sub in lowered for sub in _SENSITIVE_KEY_SUBSTRINGS)


def redact_text(text: str) -> str:
    """对字符串里的 DSN 口令 / Bearer token 做脱敏。"""
    if not isinstance(text, str) or not text:
        return text
    text = _DSN_PASSWORD_RE.sub(r"\1***\3", text)
    text = _BEARER_RE.sub(r"\1***", text)
    return text


def redact(value: Any) -> Any:
    """递归脱敏 mapping / list / str（不修改入参，返回新对象）。"""
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key, item in value.items():
            if _is_sensitive_key(str(key)):
                result[str(key)] = "***"
            else:
                result[str(key)] = redact(item)
        return result
    if isinstance(value, (list, tuple, set)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        return redact_text(value)
    return value


def _resolve_level(level: Any) -> int:
    """把字符串 / 整数日志级别转换为 logging 级别。"""
    if isinstance(level, bool):
        raise TypeError(f"日志级别无效: {level!r}")
    if isinstance(level, int):
        return level
    if isinstance(level, str):
        name = level.strip().upper()
        mapping = {
            "DEBUG": logging.DEBUG,
            "INFO": logging.INFO,
            "WARNING": logging.WARNING,
            "WARN": logging.WARNING,
            "ERROR": logging.ERROR,
            "CRITICAL": logging.CRITICAL,
        }
        if name not in mapping:
            raise ValueError(f"日志级别无效: {level!r}（可选 DEBUG/INFO/WARNING/ERROR/CRITICAL）")
        return mapping[name]
    raise ValueError(f"日志级别无效: {level!r}")


def _service_of_record(record: logging.LogRecord) -> str:
    service = getattr(record, "service", None)
    if isinstance(service, str) and service:
        return service
    logger = logging.getLogger(record.name)
    configured = getattr(logger, "cfap_service", None)
    if isinstance(configured, str) and configured:
        return configured
    return service_for_logger(record.name)


def _event_of_record(record: logging.LogRecord) -> str | None:
    event = getattr(record, "event", None)
    if isinstance(event, str) and event:
        return event
    # 兜底：从 CFAP 约定的 `logger.info("event_name: ...")` 冒号前缀推断
    message = record.getMessage()
    if isinstance(message, str) and ":" in message[:64]:
        candidate = message.split(":", 1)[0].strip()
        if candidate and " " not in candidate and len(candidate) <= 64:
            return candidate
    return None


class _ServiceFilter(logging.Filter):
    """为每条记录补齐 service 字段（便于统一格式与后续扩展）。"""

    def filter(self, record: logging.LogRecord) -> bool:
        record.service = _service_of_record(record)
        return True


_LINEBREAK_RE = re.compile(r"[\r\n]+")
_TAB_RE = re.compile(r"\t+")


def _sanitize_text(value: Any) -> str:
    """把文本值压成单行（防止日志注入/伪造审计行）。"""
    text = _LINEBREAK_RE.sub(lambda _m: "\\n", str(value))
    return _TAB_RE.sub(lambda _m: "\\t", text)


def _format_field_value(value: Any) -> str:
    """格式化 key=value 的值：单行化，含空白/引号时加双引号并转义。"""
    text = _sanitize_text(value)
    if any(ch.isspace() for ch in text) or '"' in text:
        escaped = text.replace('"', '\\"')
        return f'"{escaped}"'
    return text


class TextFormatter(logging.Formatter):
    """文本格式：`时间 级别 service logger event key=value... message`。"""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = datetime.fromtimestamp(record.created, tz=UTC).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")
        service = _service_of_record(record)
        event = _event_of_record(record)
        fields = getattr(record, "fields", None)
        parts = [timestamp, record.levelname, _sanitize_text(service), _sanitize_text(record.name)]
        if event:
            parts.append(_sanitize_text(event))
        if isinstance(fields, Mapping):
            for key in _KNOWN_FIELDS:
                if key in fields and key != "event":
                    parts.append(f"{key}={_format_field_value(fields[key])}")
            for key, value in fields.items():
                if key in _KNOWN_FIELDS or key == "event":
                    continue
                parts.append(f"{_sanitize_text(key)}={_format_field_value(value)}")
        message = _sanitize_text(record.getMessage())
        line = " ".join(parts) + " " + message
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


class JsonFormatter(logging.Formatter):
    """JSON 行格式（CFAP-04 §7.2 统一字段）。"""

    def format(self, record: logging.LogRecord) -> str:
        timestamp = (
            datetime.fromtimestamp(record.created, tz=UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        event = _event_of_record(record)
        payload: dict[str, Any] = {
            "timestamp": timestamp,
            "level": record.levelname,
            "service": _service_of_record(record),
            "logger": record.name,
            "event": event,
            "message": record.getMessage(),
        }
        fields = getattr(record, "fields", None)
        if isinstance(fields, Mapping):
            for key, value in fields.items():
                # 字段放顶层（task_id / execution_id / request_id 等），不覆盖核心字段
                if key in payload and key != "event":
                    payload[f"field_{key}"] = value
                elif key != "event":
                    payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


_configured = False
_logged_handlers: list[logging.Handler] = []


def configure_logging(
    level: str | int | None = None,
    *,
    log_file: str | os.PathLike[str] | None = None,
    fmt: str | None = None,
    stream: Any | None = None,
    force: bool = False,
) -> logging.Logger:
    """配置 CFAP 统一日志（幂等；重复调用只更新级别，除非 force=True）。

    参数优先于环境变量：
    - level  : `CFAP_LOG_LEVEL`（默认 INFO）
    - log_file: `CFAP_LOG_FILE`（默认只输出到控制台；文件目录自动创建）
    - fmt    : `CFAP_LOG_FORMAT`（text 默认 / json）

    返回 `cfap` logger。
    """
    global _configured
    effective_level = _resolve_level(level or os.environ.get(ENV_LOG_LEVEL) or DEFAULT_LEVEL)
    effective_fmt = str(fmt or os.environ.get(ENV_LOG_FORMAT) or DEFAULT_LOG_FORMAT).strip().lower()
    if effective_fmt not in {"text", "json"}:
        raise ValueError(f"CFAP_LOG_FORMAT 无效: {effective_fmt!r}（可选 text / json）")
    raw_file = log_file if log_file is not None else os.environ.get(ENV_LOG_FILE)
    effective_file = str(raw_file).strip() if raw_file not in (None, "") else None

    root = logging.getLogger("cfap")
    root.setLevel(effective_level)

    if _configured and not force:
        # 已配置：更新级别与格式（handler 也会按 level 过滤，必须同步更新，
        # 否则第二次 configure_logging("DEBUG") 仍会被旧 handler 级别挡住）
        formatter = JsonFormatter() if effective_fmt == "json" else TextFormatter()
        for handler in root.handlers:
            handler.setLevel(effective_level)
            handler.setFormatter(formatter)
        return root

    for handler in list(root.handlers):
        root.removeHandler(handler)
        try:
            handler.close()
        except Exception:  # noqa: BLE001, S110 - 关闭失败不阻塞重配
            pass
    _logged_handlers.clear()

    formatter: logging.Formatter = (
        JsonFormatter() if effective_fmt == "json" else TextFormatter()
    )
    handlers: list[logging.Handler] = []
    if stream is not None or not effective_file:
        stream_handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
        stream_handler.setFormatter(formatter)
        stream_handler.addFilter(_ServiceFilter())
        handlers.append(stream_handler)
    if effective_file:
        path = Path(effective_file).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        file_handler.addFilter(_ServiceFilter())
        handlers.append(file_handler)
    for handler in handlers:
        handler.setLevel(effective_level)
        root.addHandler(handler)
        _logged_handlers.append(handler)

    root.propagate = False
    _configured = True
    return root


def reset_logging() -> None:
    """注销 configure_logging 安装的 handler（测试清理用）。"""
    global _configured
    root = logging.getLogger("cfap")
    for handler in _logged_handlers:
        try:
            root.removeHandler(handler)
            handler.close()
        except Exception:  # noqa: BLE001, S110 - 清理失败不阻塞测试
            pass
    _logged_handlers.clear()
    _configured = False


class _ServiceLoggerAdapter(logging.LoggerAdapter):
    """按调用点覆盖 service 字段（不修改共享 logger 的全局状态）。"""

    def process(self, msg: Any, kwargs: dict[str, Any]) -> tuple[Any, dict[str, Any]]:
        extra = dict(self.extra or {})
        provided = kwargs.get("extra")
        if isinstance(provided, Mapping):
            extra.update(provided)
        kwargs["extra"] = extra
        return msg, kwargs


def get_logger(
    name: str, *, service: str | None = None
) -> logging.Logger | logging.LoggerAdapter:
    """获取 logger（可显式指定 service 名；service 仅作用于本次返回的对象）。"""
    logger = logging.getLogger(name)
    if isinstance(service, str) and service:
        return _ServiceLoggerAdapter(logger, {"service": service})
    return logger


def log_event(
    logger: logging.Logger,
    event: str,
    *,
    level: int = logging.INFO,
    message: str | None = None,
    **fields: Any,
) -> None:
    """按统一字段写一条结构化日志（字段自动脱敏）。"""
    safe_fields = redact(fields)
    extra = {"event": str(event), "fields": dict(safe_fields)}
    if "service" in safe_fields:
        extra["service"] = safe_fields["service"]
    logger.log(level, redact_text(str(message or event)), extra=extra)


def log_api_request(
    logger: logging.Logger | None = None,
    *,
    method: str,
    path: str,
    status_code: int,
    duration_ms: float | None = None,
    request_id: str | None = None,
    **fields: Any,
) -> None:
    """API 请求日志入口（CFAP-04 §7.1：API 日志 = 请求/响应/耗时）。

    当前阶段仓库内没有独立 HTTP API 进程（CFAP API 尚未实现）；本函数是给
    未来 API 层准备的统一入口，测试与 CLI 可复用，不伪造不存在的请求日志。
    """
    api_logger = logger or get_logger("cfap.api", service=SERVICE_API)
    level = logging.ERROR if int(status_code) >= 500 else logging.INFO
    log_event(
        api_logger,
        "api_request",
        level=level,
        method=method,
        path=path,
        status_code=status_code,
        duration_ms=duration_ms,
        request_id=request_id,
        **fields,
    )


def log_security_event(
    event: str,
    *,
    actor: str | None = None,
    task_id: str | None = None,
    execution_id: str | None = None,
    status: str | None = None,
    message: str | None = None,
    level: int = logging.INFO,
    **fields: Any,
) -> None:
    """安全审计日志（审批决定、权限/预算拒绝等敏感操作）。"""
    security_logger = get_logger("cfap.security", service=SERVICE_SECURITY)
    if status in {"rejected", "denied", "blocked", "failed"}:
        level = logging.WARNING
    log_event(
        security_logger,
        event,
        level=level,
        message=message or event,
        actor=actor,
        task_id=task_id,
        execution_id=execution_id,
        status=status,
        **fields,
    )
