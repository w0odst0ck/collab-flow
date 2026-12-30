"""CFAP 行结构（dataclass，字段与 CFAP-02 §3 的表列一一对应）。"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from .errors import ValidationError


def jsonable(value):
    """把 Decimal / UUID / datetime 等转换为可写入 JSONB 的结构。"""
    if isinstance(value, Mapping):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [jsonable(v) for v in value]
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def _from_row(cls, row: Mapping[str, Any]):
    """从 dict_row 结果构造 dataclass（忽略多余列）。"""
    names = {f.name for f in dataclasses.fields(cls)}
    return cls(**{k: v for k, v in row.items() if k in names})


# ---------------------------------------------------------------------------
# 配置类实体
# ---------------------------------------------------------------------------


@dataclass
class Agent:
    id: UUID
    name: str
    agent_type: str | None = None
    runtime_type: str | None = None
    runtime_agent_id: str | None = None
    default_model_id: UUID | None = None
    system_prompt: str | None = None
    tool_config: dict | None = None
    sandbox_config: dict | None = None
    enabled: bool = True
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class ModelConfig:
    """models 表行（模型配置）。"""

    id: UUID
    name: str
    provider: str | None = None
    model_name: str | None = None
    endpoint: str | None = None
    credential_ref: str | None = None
    input_price: Decimal | None = None
    output_price: Decimal | None = None
    currency: str | None = None
    context_limit: int | None = None
    enabled: bool = True
    config: dict | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class Executor:
    id: UUID
    name: str
    executor_type: str
    runtime_type: str | None = None
    config: dict | None = None
    enabled: bool = True
    max_concurrency: int | None = None
    timeout_seconds: int | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


# ---------------------------------------------------------------------------
# Task
# ---------------------------------------------------------------------------


@dataclass
class Task:
    id: UUID
    task_code: str
    title: str
    description: str | None = None
    task_type: str | None = None
    status: str = "draft"
    priority: int = 0
    agent_id: UUID | None = None
    model_id: UUID | None = None
    executor_id: UUID | None = None
    budget_limit: Decimal | None = None
    actual_cost: Decimal | None = None
    max_retries: int = 3
    retry_count: int = 0
    timeout_seconds: int | None = None
    approval_policy: dict | None = None
    execution_config: dict | None = None
    metadata: dict | None = None
    request_id: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class TaskCreateRequest:
    """TaskManager.create_task 的请求结构（CFAP-03 §12.1）。"""

    title: str
    agent_id: UUID | str
    executor_id: UUID | str
    model_id: UUID | str | None = None
    description: str | None = None
    task_type: str = "general"
    priority: int = 0
    budget_limit: Decimal | float | int | str | None = None
    max_retries: int = 3
    timeout_seconds: int | None = None
    approval_policy: dict = field(default_factory=dict)
    execution_config: dict = field(default_factory=dict)
    metadata: dict = field(default_factory=dict)
    request_id: str | None = None
    actor: str = "system"


def normalize_task_request(request) -> TaskCreateRequest:
    """接受 TaskCreateRequest 或 Mapping（dict），返回 TaskCreateRequest。"""
    if isinstance(request, TaskCreateRequest):
        return request
    if isinstance(request, Mapping):
        known = {f.name for f in dataclasses.fields(TaskCreateRequest)}
        unknown = sorted(set(request) - known)
        if unknown:
            raise ValidationError(f"创建任务请求包含未知字段: {', '.join(unknown)}")
        data = {k: v for k, v in request.items() if k in known}
        try:
            return TaskCreateRequest(**data)
        except TypeError as exc:  # 缺必填字段
            raise ValidationError(f"创建任务请求缺少必填字段: {exc}") from exc
    raise ValidationError("创建任务请求必须是 TaskCreateRequest 或 mapping")


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------


@dataclass
class Execution:
    id: UUID
    execution_code: str
    task_id: UUID
    execution_no: int
    status: str = "created"
    runtime_type: str | None = None
    runtime_execution_id: str | None = None
    agent_id: UUID | None = None
    model_id: UUID | None = None
    executor_id: UUID | None = None
    idempotency_key: str | None = None
    input_snapshot: dict | None = None
    output: Any = None
    error_code: str | None = None
    error_message: str | None = None
    retry_of: UUID | None = None
    estimated_cost: Decimal | None = None
    actual_cost: Decimal | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


# ---------------------------------------------------------------------------
# 事件
# ---------------------------------------------------------------------------


@dataclass
class TaskEvent:
    id: UUID
    task_id: UUID
    event_type: str
    from_status: str | None = None
    to_status: str | None = None
    event_data: dict | None = None
    actor: str | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class ExecutionEvent:
    id: UUID
    execution_id: UUID
    runtime_event_id: str
    event_type: str
    sequence_no: int | None = None
    event_cursor: str | None = None
    payload: dict | None = None
    processed: bool = False
    received_at: datetime | None = None
    processed_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


# ---------------------------------------------------------------------------
# 租约
# ---------------------------------------------------------------------------


@dataclass
class TaskLease:
    id: UUID
    task_id: UUID
    owner_id: str
    lease_token: UUID
    lease_status: str = "active"
    acquired_at: datetime | None = None
    expires_at: datetime | None = None
    heartbeat_at: datetime | None = None
    released_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


# ---------------------------------------------------------------------------
# 用量 / 成本
# ---------------------------------------------------------------------------

USAGE_SOURCES: tuple[str, ...] = (
    "provider_reported",
    "runtime_reported",
    "estimated",
    "unknown",
)


@dataclass
class ModelUsage:
    id: UUID
    execution_id: UUID
    model_id: UUID | None = None
    provider: str | None = None
    provider_request_id: str | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cached_input_tokens: int = 0
    usage_source: str = "unknown"
    raw_usage: dict | None = None
    occurred_at: datetime | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class CostLedgerEntry:
    id: UUID
    task_id: UUID
    execution_id: UUID | None = None
    usage_id: UUID | None = None
    cost_type: str | None = None
    quantity: Decimal | None = None
    unit_price: Decimal | None = None
    amount: Decimal | None = None
    currency: str | None = None
    exchange_rate: Decimal | None = None
    amount_base: Decimal | None = None
    pricing_version: str | None = None
    idempotency_key: str | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


# ---------------------------------------------------------------------------
# 其余实体
# ---------------------------------------------------------------------------


@dataclass
class AgentSession:
    id: UUID
    task_id: UUID
    execution_id: UUID
    agent_id: UUID | None = None
    runtime_session_id: str | None = None
    session_status: str | None = None
    session_type: str | None = None
    workspace_path: str | None = None
    last_event_cursor: str | None = None
    last_activity_at: datetime | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class Approval:
    id: UUID
    task_id: UUID
    execution_id: UUID | None = None
    approval_type: str | None = None
    status: str = "pending"
    requested_by: str | None = None
    reviewed_by: str | None = None
    decision: str | None = None
    reason: str | None = None
    created_at: datetime | None = None
    reviewed_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)


@dataclass
class Artifact:
    id: UUID
    task_id: UUID
    execution_id: UUID | None = None
    artifact_type: str | None = None
    name: str | None = None
    storage_uri: str | None = None
    checksum: str | None = None
    size_bytes: int | None = None
    metadata: dict | None = None
    created_at: datetime | None = None

    @classmethod
    def from_row(cls, row):
        return _from_row(cls, row)
