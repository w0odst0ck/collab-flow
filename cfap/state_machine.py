"""CFAP Task / Execution 状态机（严格按 CFAP-02 §4）。

纯函数实现：
- 状态集合（与 DDL 的 CHECK 约束一致）
- 合法转换表（CFAP-02 §4.3 表、§4.4 图）
- 校验入口（非法转换一律抛 `InvalidTransition`）

状态更新必须经由 TaskManager / ExecutionManager（内部调用本模块校验），
业务代码不得直接 UPDATE status 字段（CFAP-02 §4.5）。
"""

from __future__ import annotations

from collections.abc import Mapping

from .errors import InvalidTransition

__all__ = [
    "EXECUTION_FINAL_STATUSES",
    "EXECUTION_STATUSES",
    "EXECUTION_TRANSITIONS",
    "TASK_STATUSES",
    "TASK_TERMINAL_STATUSES",
    "TASK_TRANSITIONS",
    "InvalidTransition",
    "execution_next_statuses",
    "is_valid_execution_transition",
    "is_valid_task_transition",
    "task_next_statuses",
    "validate_execution_transition",
    "validate_task_transition",
]

# ---------------------------------------------------------------------------
# Task 状态机（CFAP-02 §4.1 / §4.3）
# ---------------------------------------------------------------------------

TASK_STATUSES: tuple[str, ...] = (
    "draft",
    "pending_review",
    "queued",
    "dispatching",
    "running",
    "awaiting_approval",
    "retry_waiting",
    "completed",
    "accepted",
    "rejected",
    "failed",
    "cancelled",
)

# CFAP-02 §4.3 状态转换规则表（表中没有的一律拒绝）
TASK_TRANSITIONS: Mapping[str, frozenset[str]] = {
    "draft": frozenset({"pending_review", "queued"}),
    "pending_review": frozenset({"queued", "rejected"}),
    "queued": frozenset({"dispatching", "cancelled"}),
    "dispatching": frozenset({"running", "retry_waiting", "failed"}),
    "running": frozenset(
        {"completed", "failed", "retry_waiting", "cancelled", "awaiting_approval"}
    ),
    "awaiting_approval": frozenset({"accepted", "rejected", "retry_waiting"}),
    "retry_waiting": frozenset({"queued"}),
    "completed": frozenset({"accepted", "awaiting_approval"}),
    "accepted": frozenset(),
    "rejected": frozenset(),
    "failed": frozenset(),
    "cancelled": frozenset(),
}

# 业务终态（不再有出边；对应转换表里的空集合）
TASK_TERMINAL_STATUSES: frozenset[str] = frozenset({"accepted", "rejected", "failed", "cancelled"})


# ---------------------------------------------------------------------------
# Execution 状态机（CFAP-02 §4.4）
# ---------------------------------------------------------------------------

EXECUTION_STATUSES: tuple[str, ...] = (
    "created",
    "submitted",
    "running",
    "waiting",
    "completed",
    "failed",
    "cancelling",
    "cancelled",
    "interrupted",
    "recovery_pending",
)

EXECUTION_TRANSITIONS: Mapping[str, frozenset[str]] = {
    "created": frozenset({"submitted"}),
    "submitted": frozenset({"running"}),
    "running": frozenset(
        {"waiting", "completed", "failed", "cancelling", "interrupted"}
    ),
    "waiting": frozenset({"running"}),
    "cancelling": frozenset({"cancelled"}),
    "interrupted": frozenset({"recovery_pending"}),
    "recovery_pending": frozenset({"running", "failed"}),
    "completed": frozenset(),
    "failed": frozenset(),
    "cancelled": frozenset(),
}

# 执行终态：进入后不得再修改执行结果（CFAP-02 §3.2 约束 4）
EXECUTION_FINAL_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})


# ---------------------------------------------------------------------------
# 校验入口
# ---------------------------------------------------------------------------


def task_next_statuses(status: str) -> frozenset[str]:
    """返回某 Task 状态允许的目标状态集合；未知状态抛 InvalidTransition。"""
    if status not in TASK_STATUSES:
        raise InvalidTransition("task", status, "?", reason="未知状态")
    return TASK_TRANSITIONS[status]


def is_valid_task_transition(from_status: str, to_status: str) -> bool:
    """判断 Task 转换是否合法（未知状态返回 False）。"""
    if from_status not in TASK_TRANSITIONS or to_status not in TASK_STATUSES:
        return False
    return to_status in TASK_TRANSITIONS[from_status]


def validate_task_transition(from_status: str, to_status: str) -> None:
    """校验 Task 转换；非法则抛 InvalidTransition。"""
    if from_status not in TASK_STATUSES:
        raise InvalidTransition("task", from_status, to_status, reason="未知的当前状态")
    if to_status not in TASK_STATUSES:
        raise InvalidTransition("task", from_status, to_status, reason="未知的目标状态")
    if to_status not in TASK_TRANSITIONS[from_status]:
        raise InvalidTransition("task", from_status, to_status)


def execution_next_statuses(status: str) -> frozenset[str]:
    if status not in EXECUTION_STATUSES:
        raise InvalidTransition("execution", status, "?", reason="未知状态")
    return EXECUTION_TRANSITIONS[status]


def is_valid_execution_transition(from_status: str, to_status: str) -> bool:
    if from_status not in EXECUTION_TRANSITIONS or to_status not in EXECUTION_STATUSES:
        return False
    return to_status in EXECUTION_TRANSITIONS[from_status]


def validate_execution_transition(from_status: str, to_status: str) -> None:
    if from_status not in EXECUTION_STATUSES:
        raise InvalidTransition("execution", from_status, to_status, reason="未知的当前状态")
    if to_status not in EXECUTION_STATUSES:
        raise InvalidTransition("execution", from_status, to_status, reason="未知的目标状态")
    if to_status not in EXECUTION_TRANSITIONS[from_status]:
        raise InvalidTransition("execution", from_status, to_status)
