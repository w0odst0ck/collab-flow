"""ApprovalManager —— 人工审批模块（CFAP-03 §10 / CFAP-05 §7.4）。

支持范围（与 Runtime 实际能力对齐，不假装能暂停执行）：
- `pre_execution`：`approval_policy={"pre_execution": true}` 时 `submit_task`
  进入 `pending_review`；创建审批并 `approve` 后任务 `pending_review -> queued`，
  `reject` 后 `pending_review -> rejected`。
- `final_acceptance`：任务完成进入 `awaiting_approval`（Dispatcher / EventWorker
  已按 approval_policy 流转）；`approve` -> `accepted`；`reject` ->
  `rejected` 或 `retry_waiting`（由任务 `approval_policy` 的
  `reject_action` / `on_reject` / `final_acceptance.reject_action` 决定，默认 rejected）。
- `tool_permission` / `execution_checkpoint`：需要 Runtime 在执行中实际暂停并
  等待审批的受控边界；OpenMA 当前未接入该暂停能力（CFAP-03 §10.3），
  **明确标记为 unavailable**（`ApprovalUnavailable`），不创建假审批记录。

审批超时策略：
- `approvals` 表无 timeout 列，超时按 `created_at + timeout_seconds` 计算；
- timeout 来源（高优先级在前）：任务 `approval_policy` 的扁平键
  `<type>_timeout_seconds` / `approval_timeout_seconds` / `timeout_seconds`
  > 同策略下按类型的嵌套 mapping（如 `approval_policy["final_acceptance"]
  ["timeout_seconds"]`，与 `reject_action` 支持的形态一致）
  > 构造参数 `config["timeouts"][type]` > `config["timeout_seconds"]` /
  `approval_timeout_seconds` > 环境变量 `CFAP_APPROVAL_TIMEOUT_SECONDS` > 默认 86400s；
  显式 `None` 或 `<= 0` 表示禁用超时；
- `list_pending_approvals` / `expire_pending_approvals` 会自动取消过期审批
  （status -> cancelled 并写 `approval_expired` 事件）；对已过期审批直接
  `approve` / `reject` 抛 `ApprovalExpired`。

所有任务状态变更都经由 `TaskManager.transition_task`（不直接 UPDATE status），
审批决定与任务状态流转在同一事务内完成；已完成审批记录不允许被覆盖。
"""

from __future__ import annotations

import logging
import math
import os
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from .db import transaction, utcnow
from .errors import (
    ApprovalExpired,
    ApprovalUnavailable,
    ConflictError,
    NotFoundError,
    ValidationError,
)
from .models import Approval
from .observability import log_security_event
from .repo import approvals as approvals_repo
from .repo import events as events_repo
from .repo import executions as executions_repo
from .repo import tasks as tasks_repo
from .task_manager import TaskManager

logger = logging.getLogger(__name__)

__all__ = [
    "APPROVAL_CAPABILITIES",
    "APPROVAL_TYPES",
    "ENV_APPROVAL_TIMEOUT_SECONDS",
    "ApprovalManager",
]

APPROVAL_TYPES = approvals_repo.APPROVAL_TYPES

ENV_APPROVAL_TIMEOUT_SECONDS = "CFAP_APPROVAL_TIMEOUT_SECONDS"
DEFAULT_TIMEOUT_SECONDS = 86400.0  # 24h

APPROVAL_CAPABILITIES: dict[str, dict] = {
    "pre_execution": {
        "supported": True,
        "status": "available",
        "mode": "task_state",
        "description": "执行前审批：pending_review -> queued（approve）/ rejected（reject）",
    },
    "final_acceptance": {
        "supported": True,
        "status": "available",
        "mode": "task_state",
        "description": "执行结果验收：awaiting_approval -> accepted / rejected / retry_waiting",
    },
    "tool_permission": {
        "supported": False,
        "status": "unavailable",
        "mode": "runtime_control_boundary",
        "reason": (
            "高风险工具调用审批需要 Runtime 在执行中实际暂停并等待审批；"
            "P4 未接入 OpenMA 执行中暂停边界（CFAP-03 §10.3），"
            "按 unavailable 标记，不创建假审批记录"
        ),
    },
    "execution_checkpoint": {
        "supported": False,
        "status": "unavailable",
        "mode": "runtime_control_boundary",
        "reason": (
            "执行中检查点审批需要 Runtime 受控暂停边界；当前 Runtime 未提供，"
            "按 unavailable 标记，不创建假审批记录"
        ),
    },
}

_RETRY_ACTIONS = frozenset({"retry_waiting", "retry", "requeue", "retry_on_reject"})


def _coerce_timeout(value, field_name: str) -> float | None:
    """None / <=0 表示禁用超时；其它数值转为秒（必须有限）。"""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValidationError(f"{field_name} 不是合法超时秒数: {value!r}")
    try:
        seconds = float(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{field_name} 不是合法超时秒数: {value!r}") from exc
    if not math.isfinite(seconds):
        raise ValidationError(f"{field_name} 必须是有限数值: {value!r}")
    if seconds <= 0:
        return None
    return seconds


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


class ApprovalManager:
    def __init__(self, conn, *, config=None):
        if config is not None and not isinstance(config, Mapping):
            raise ValidationError("config 必须是 mapping 或 None")
        self.conn = conn
        self.config = dict(config or {})
        self.tasks = TaskManager(conn)

    # ------------------------------------------------------------------ 能力
    def capabilities(self) -> dict[str, dict]:
        """返回各审批类型的可用性（unavailable 的类型不会被创建）。"""
        return {key: dict(value) for key, value in APPROVAL_CAPABILITIES.items()}

    def approval_capability(self, approval_type: str) -> dict:
        if approval_type not in APPROVAL_CAPABILITIES:
            raise ValidationError(
                f"approval_type 非法: {approval_type!r}，可选 {', '.join(APPROVAL_TYPES)}"
            )
        return dict(APPROVAL_CAPABILITIES[approval_type])

    @staticmethod
    def supports_mid_execution_approval() -> bool:
        """Runtime 级执行中暂停审批是否可用（P4 固定 False）。"""
        return False

    # ------------------------------------------------------------------ 超时
    def _timeout_seconds_for(self, approval, task=None) -> float | None:
        approval_type = approval.approval_type if approval is not None else None
        if task is None and approval is not None:
            task = tasks_repo.get(self.conn, approval.task_id)
        policy = task.approval_policy if task is not None and isinstance(task.approval_policy, Mapping) else {}
        if approval_type:
            for key in (f"{approval_type}_timeout_seconds",):
                if key in policy:
                    return _coerce_timeout(policy[key], key)
        for key in ("approval_timeout_seconds", "timeout_seconds"):
            if key in policy:
                return _coerce_timeout(policy[key], key)
        if approval_type:
            nested = policy.get(approval_type)
            if isinstance(nested, Mapping):
                for key in (
                    f"{approval_type}_timeout_seconds",
                    "approval_timeout_seconds",
                    "timeout_seconds",
                ):
                    if key in nested:
                        return _coerce_timeout(
                            nested[key], f"{approval_type}.{key}"
                        )
        timeouts = self.config.get("timeouts")
        if isinstance(timeouts, Mapping) and approval_type and approval_type in timeouts:
            return _coerce_timeout(timeouts[approval_type], f"timeouts.{approval_type}")
        for key in ("timeout_seconds", "approval_timeout_seconds"):
            if key in self.config:
                return _coerce_timeout(self.config[key], key)
        env_raw = os.environ.get(ENV_APPROVAL_TIMEOUT_SECONDS)
        if env_raw not in (None, ""):
            return _coerce_timeout(env_raw, ENV_APPROVAL_TIMEOUT_SECONDS)
        return DEFAULT_TIMEOUT_SECONDS

    def _timeout_seconds_for_safe(self, approval, *, task=None) -> float | None:
        """读取超时配置；单条任务策略非法时降级为“不超时”并记录告警（M-15）。"""
        try:
            return self._timeout_seconds_for(approval, task=task)
        except ValidationError as exc:
            logger.warning(
                "任务审批超时配置无效，按不超时处理: approval_id=%s task_id=%s error=%s",
                getattr(approval, "id", None),
                getattr(approval, "task_id", None),
                exc,
            )
            return None

    def timeout_seconds_for(self, approval, *, task=None) -> float | None:
        """公开：计算某审批的超时秒数（None = 不超时）。"""
        return self._timeout_seconds_for(approval, task=task)

    @staticmethod
    def _is_expired_at(approval, timeout: float | None, now) -> bool:
        if timeout is None:
            return False
        created = _as_utc(approval.created_at)
        if created is None:
            return False
        current = _as_utc(now) or utcnow()
        return current > created + timedelta(seconds=timeout)

    def is_expired(self, approval, *, task=None, now: datetime | None = None) -> bool:
        """判断审批是否已超时（仅对 pending 有意义）。"""
        timeout = self._timeout_seconds_for(approval, task=task)
        return self._is_expired_at(approval, timeout, now)

    def _cancel_expired(self, approval, task, timeout, now) -> Approval | None:
        cancelled = approvals_repo.cancel(
            self.conn, approval.id, reason="审批超时自动取消"
        )
        if cancelled is None:
            return None
        events_repo.append_task_event(
            self.conn,
            approval.task_id,
            "approval_expired",
            from_status=None,
            to_status=None,
            event_data={
                "approval_id": str(approval.id),
                "approval_type": approval.approval_type,
                "timeout_seconds": timeout,
                "created_at": approval.created_at.isoformat()
                if approval.created_at
                else None,
                "expired_at": now.isoformat(),
            },
            actor="system",
        )
        logger.info(
            "审批超时自动取消: approval_id=%s task_id=%s type=%s timeout=%s",
            approval.id,
            approval.task_id,
            approval.approval_type,
            timeout,
        )
        return cancelled

    def expire_pending_approvals(self, *, task_id=None, now: datetime | None = None) -> dict:
        """扫描 pending 审批并取消已过期项；返回扫描/取消摘要。"""
        current = _as_utc(now) or utcnow()
        with transaction(self.conn):
            pending = approvals_repo.list_pending(self.conn, task_id=task_id, limit=10000)
            expired_ids: list[str] = []
            skipped_ids: list[str] = []
            for approval in pending:
                try:
                    task = tasks_repo.get(self.conn, approval.task_id)
                    timeout = self._timeout_seconds_for(approval, task=task)
                except ValidationError as exc:
                    # M-15：单条任务策略非法只跳过该审批，不能毒化整趟扫描。
                    logger.warning(
                        "审批超时配置无效，跳过该审批: approval_id=%s task_id=%s error=%s",
                        approval.id,
                        approval.task_id,
                        exc,
                    )
                    skipped_ids.append(str(approval.id))
                    continue
                if self._is_expired_at(approval, timeout, current) and (
                    self._cancel_expired(approval, task, timeout, current) is not None
                ):
                    expired_ids.append(str(approval.id))
            return {
                "checked": len(pending),
                "expired_count": len(expired_ids),
                "expired": expired_ids,
                "skipped_count": len(skipped_ids),
                "skipped": skipped_ids,
                "now": current.isoformat(),
            }

    # ------------------------------------------------------------------ 创建
    @staticmethod
    def _validate_requested_by(requested_by) -> str:
        requested_by = "system" if requested_by is None else requested_by
        if not isinstance(requested_by, str) or not requested_by:
            raise ValidationError("requested_by 必须是非空字符串")
        if len(requested_by) > 128:
            raise ValidationError("requested_by 长度不能超过 128")
        return requested_by

    @staticmethod
    def _validate_reviewer(reviewer) -> str:
        if not isinstance(reviewer, str) or not reviewer.strip():
            raise ValidationError("reviewer 必须是非空字符串")
        if len(reviewer) > 128:
            raise ValidationError("reviewer 长度不能超过 128")
        return reviewer

    def create_approval(
        self,
        task_id,
        approval_type,
        *,
        execution_id=None,
        requested_by=None,
    ) -> Approval:
        """创建审批记录（幂等：同 task/type/execution 的未过期 pending 审批直接返回）。"""
        if approval_type not in APPROVAL_CAPABILITIES:
            raise ValidationError(
                f"approval_type 非法: {approval_type!r}，可选 {', '.join(APPROVAL_TYPES)}"
            )
        capability = APPROVAL_CAPABILITIES[approval_type]
        if not capability.get("supported"):
            raise ApprovalUnavailable(
                f"审批类型 {approval_type!r} 当前不可用（{capability.get('status')}）: "
                f"{capability.get('reason')}",
                details={"approval_type": approval_type, **capability},
            )
        requested_by = self._validate_requested_by(requested_by)

        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            if execution_id is not None:
                execution = executions_repo.get(self.conn, execution_id)
                if execution is None:
                    raise NotFoundError(f"Execution 不存在: {execution_id}")
                if execution.task_id != task.id:
                    raise ValidationError("execution_id 必须属于该 task_id")
            if approval_type == "pre_execution" and task.status != "pending_review":
                raise ConflictError(
                    f"pre_execution 审批要求任务处于 pending_review，当前为 {task.status!r}",
                    details={"task_id": str(task.id), "status": task.status},
                )
            if approval_type == "final_acceptance" and task.status not in (
                "awaiting_approval",
                "completed",
            ):
                raise ConflictError(
                    "final_acceptance 审批要求任务处于 awaiting_approval 或 completed，"
                    f"当前为 {task.status!r}",
                    details={"task_id": str(task.id), "status": task.status},
                )

            existing = approvals_repo.find_pending(
                self.conn,
                task_id=task.id,
                approval_type=approval_type,
                execution_id=execution_id,
            )
            if existing is not None:
                now = utcnow()
                timeout = self._timeout_seconds_for_safe(existing, task=task)
                if self._is_expired_at(existing, timeout, now):
                    self._cancel_expired(existing, task, timeout, now)
                else:
                    return existing
            approval = approvals_repo.insert(
                self.conn,
                task_id=task.id,
                approval_type=approval_type,
                execution_id=execution_id,
                requested_by=requested_by,
            )
            events_repo.append_task_event(
                self.conn,
                task.id,
                "approval_requested",
                from_status=None,
                to_status=None,
                event_data={
                    "approval_id": str(approval.id),
                    "approval_type": approval_type,
                    "execution_id": str(execution_id) if execution_id is not None else None,
                    "requested_by": requested_by,
                },
                actor=requested_by,
            )
            log_security_event(
                "approval_requested",
                actor=requested_by,
                task_id=str(task.id),
                execution_id=str(execution_id) if execution_id is not None else None,
                status=approval.status,
                approval_id=str(approval.id),
                approval_type=approval_type,
            )
            return approval

    # ------------------------------------------------------------------ 查询
    def get_approval(self, approval_id) -> Approval:
        approval = approvals_repo.get(self.conn, approval_id)
        if approval is None:
            raise NotFoundError(f"审批记录不存在: {approval_id}")
        return approval

    def list_pending_approvals(self, *, task_id=None) -> list[Approval]:
        """返回未过期的 pending 审批（先自动取消已过期项）。"""
        with transaction(self.conn):
            self.expire_pending_approvals(task_id=task_id)
            return approvals_repo.list_pending(self.conn, task_id=task_id)

    def list_approvals(self, *, task_id=None, status: str | None = None) -> list[Approval]:
        if task_id is None:
            return approvals_repo.list_by_status(self.conn, status or "pending")
        return approvals_repo.list_by_task(self.conn, task_id, status=status)

    # ------------------------------------------------------------------ 决策
    def _transition_event_data(self, approval, reviewer, reason) -> dict:
        return {
            "approval_id": str(approval.id),
            "approval_type": approval.approval_type,
            "execution_id": str(approval.execution_id)
            if approval.execution_id is not None
            else None,
            "reviewer": reviewer,
            "reason": reason,
            "decision": approval.decision,
        }

    def _sync_task_on_approve(self, approval: Approval, task, *, reviewer, reason) -> bool:
        """推进任务状态；返回是否实际发生了状态转换（未转换时调用方补写审计事件）。"""
        event_data = self._transition_event_data(approval, reviewer, reason)
        if approval.approval_type == "pre_execution":
            if task.status == "pending_review":
                self.tasks.transition_task(
                    task.id,
                    "queued",
                    actor=reviewer,
                    event_type="approval_approved",
                    event_data=event_data,
                )
                return True
            if task.status == "queued":
                return False
            raise ConflictError(
                f"任务处于 {task.status!r}，不能通过执行前审批",
                details={"task_id": str(task.id), "status": task.status},
            )
        if approval.approval_type == "final_acceptance":
            if task.status in ("awaiting_approval", "completed"):
                self.tasks.transition_task(
                    task.id,
                    "accepted",
                    actor=reviewer,
                    event_type="approval_approved",
                    event_data=event_data,
                )
                return True
            if task.status == "accepted":
                return False
            raise ConflictError(
                f"任务处于 {task.status!r}，不能通过最终验收",
                details={"task_id": str(task.id), "status": task.status},
            )
        raise ApprovalUnavailable(
            f"审批类型 {approval.approval_type!r} 不支持执行中审批",
            details={"approval_type": approval.approval_type},
        )

    @staticmethod
    def _final_reject_target(task) -> str:
        policy = task.approval_policy if isinstance(task.approval_policy, Mapping) else {}
        candidates: list[Any] = []
        for key in ("reject_action", "on_reject", "final_acceptance_reject_action"):
            if key in policy:
                candidates.append(policy[key])
        final_policy = policy.get("final_acceptance")
        if isinstance(final_policy, Mapping):
            for key in ("reject_action", "on_reject", "on_rejection", "reject_to"):
                if key in final_policy:
                    candidates.append(final_policy[key])
        action = "rejected"
        for value in candidates:
            if isinstance(value, str):
                normalized = value.strip().lower()
                if normalized in _RETRY_ACTIONS:
                    action = "retry_waiting"
                    break
                if normalized in ("rejected", "reject", "fail", "failed"):
                    action = "rejected"
                    break
        if action == "retry_waiting" and task.retry_count >= task.max_retries:
            # 重试次数已耗尽：不再进入 retry_waiting，直接拒绝
            return "rejected"
        return action

    def _sync_task_on_reject(self, approval: Approval, task, *, reviewer, reason) -> bool:
        """推进任务状态；返回是否实际发生了状态转换（未转换时调用方补写审计事件）。"""
        event_data = self._transition_event_data(approval, reviewer, reason)
        if approval.approval_type == "pre_execution":
            if task.status == "pending_review":
                self.tasks.transition_task(
                    task.id,
                    "rejected",
                    actor=reviewer,
                    event_type="approval_rejected",
                    event_data=event_data,
                )
                return True
            if task.status == "rejected":
                return False
            raise ConflictError(
                f"任务处于 {task.status!r}，不能拒绝执行前审批",
                details={"task_id": str(task.id), "status": task.status},
            )
        if approval.approval_type == "final_acceptance":
            current = task
            if current.status == "completed":
                # completed 不能直接 -> rejected/retry_waiting，先进入 awaiting_approval
                current = self.tasks.transition_task(
                    current.id,
                    "awaiting_approval",
                    actor=reviewer,
                    event_type="awaiting_approval",
                    event_data={"reason": "final_acceptance"},
                )
            target = self._final_reject_target(current)
            if current.status == "awaiting_approval":
                event_data = dict(event_data)
                event_data["reject_to"] = target
                self.tasks.transition_task(
                    current.id,
                    target,
                    actor=reviewer,
                    event_type="approval_rejected",
                    event_data=event_data,
                )
                return True
            if current.status == target:
                return False
            raise ConflictError(
                f"任务处于 {current.status!r}，不能拒绝最终验收",
                details={"task_id": str(current.id), "status": current.status},
            )
        raise ApprovalUnavailable(
            f"审批类型 {approval.approval_type!r} 不支持执行中审批",
            details={"approval_type": approval.approval_type},
        )

    def _decide(
        self,
        approval_id,
        reviewer,
        *,
        decision: str,
        reason: str | None,
    ) -> Approval:
        reviewer = self._validate_reviewer(reviewer)
        if reason is not None and not isinstance(reason, str):
            raise ValidationError("reason 必须是字符串或 None")
        with transaction(self.conn):
            # M-14/M-27：统一锁顺序（先 task 后 approval），与 create_approval 一致，
            # 避免并发决定 / 过期替换时互相持锁导致 PostgreSQL 死锁。
            approval = approvals_repo.get(self.conn, approval_id)
            if approval is None:
                raise NotFoundError(f"审批记录不存在: {approval_id}")
            task = tasks_repo.get_for_update(self.conn, approval.task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {approval.task_id}")
            approval = approvals_repo.get_for_update(self.conn, approval_id)
            if approval is None:
                raise NotFoundError(f"审批记录不存在: {approval_id}")
            if approval.status != "pending":
                raise ConflictError(
                    f"审批已完成或已取消，不能重复决定: status={approval.status!r}",
                    details={
                        "approval_id": str(approval.id),
                        "status": approval.status,
                        "decision": approval.decision,
                    },
                )
            now = utcnow()
            timeout = self._timeout_seconds_for_safe(approval, task=task)
            if self._is_expired_at(approval, timeout, now):
                raise ApprovalExpired(
                    f"审批已超时（timeout_seconds={timeout}），不能再决定",
                    details={
                        "approval_id": str(approval.id),
                        "task_id": str(approval.task_id),
                        "timeout_seconds": timeout,
                    },
                )
            updated = approvals_repo.update_decision(
                self.conn,
                approval.id,
                status=decision,
                decision=decision,
                reviewed_by=reviewer,
                reason=reason,
                reviewed_at=now,
            )
            if updated is None:
                raise ConflictError(
                    f"审批状态已变化，无法记录决定: {approval_id}",
                    details={"approval_id": str(approval.id)},
                )
            if decision == "approved":
                transitioned = self._sync_task_on_approve(
                    updated, task, reviewer=reviewer, reason=reason
                )
            else:
                transitioned = self._sync_task_on_reject(
                    updated, task, reviewer=reviewer, reason=reason
                )
            if not transitioned:
                # M-14：仅当任务状态同步分支为 no-op（未写状态转换事件）时补写
                # 独立的审批审计事件，避免正常路径出现两条同 event_type 重复行。
                events_repo.append_task_event(
                    self.conn,
                    approval.task_id,
                    "approval_approved" if decision == "approved" else "approval_rejected",
                    from_status=None,
                    to_status=None,
                    event_data=self._transition_event_data(updated, reviewer, reason),
                    actor=reviewer,
                )
            log_security_event(
                "approval_decision",
                actor=reviewer,
                task_id=str(task.id),
                execution_id=(
                    str(approval.execution_id)
                    if approval.execution_id is not None
                    else None
                ),
                status=decision,
                approval_id=str(updated.id),
                approval_type=updated.approval_type,
                reason=reason,
            )
            return updated

    def approve(self, approval_id, reviewer, *, reason=None) -> Approval:
        """通过审批：记录审批人/理由/时间，并按类型推进任务状态。"""
        return self._decide(approval_id, reviewer, decision="approved", reason=reason)

    def reject(self, approval_id, reviewer, *, reason=None) -> Approval:
        """拒绝审批：记录审批人/理由/时间，并按类型推进任务状态。"""
        return self._decide(approval_id, reviewer, decision="rejected", reason=reason)
