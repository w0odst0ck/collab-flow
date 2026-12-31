"""TaskManager —— 任务生命周期管理（CFAP-03 §2）。

职责：
- 创建 / 查询 / 更新 / 提交 / 取消任务。
- 所有状态变更都经由状态机校验，并在**同一事务**写入 task_events（CFAP-02 §4.5）。
- 创建与提交是两个不同操作（CFAP-03 §2.3）：create 只落 draft，不触发执行。

租约校验：传入 `lease_token` 的操作会验证「是该 Task 当前有效租约」，
否则抛 `LeaseLost`（CFAP-02 §3.9：旧 Dispatcher 不得使用已失效租约更新任务）。
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

from .db import transaction, utcnow
from .errors import InvalidTransition, LeaseLost, NotFoundError, ValidationError
from .lease_manager import LeaseManager
from .models import Task, TaskCreateRequest, TaskEvent, jsonable, normalize_task_request
from .repo import as_uuid
from .repo import events as events_repo
from .repo import tasks as tasks_repo
from .state_machine import TASK_TERMINAL_STATUSES, validate_task_transition

logger = logging.getLogger(__name__)

# 允许修改 execution_config 的状态：任务尚未进入执行流程
EXECUTION_CONFIG_EDITABLE_STATUSES: frozenset[str] = frozenset({"draft", "pending_review", "queued"})

# 已完成/终态任务整体拒绝编辑（含 metadata / budget_limit / approval_policy 等），
# 避免事后改写成本与审批口径的历史记录。
TASK_NON_EDITABLE_STATUSES: frozenset[str] = TASK_TERMINAL_STATUSES | {"completed"}

# update_task 允许修改的字段
UPDATABLE_FIELDS: frozenset[str] = frozenset(
    {
        "title",
        "description",
        "task_type",
        "priority",
        "budget_limit",
        "max_retries",
        "timeout_seconds",
        "approval_policy",
        "execution_config",
        "metadata",
    }
)

# 进入这些状态时记录首次开始时间（started_at）
_STARTED_STATUSES = frozenset({"dispatching", "running"})


def _requires_pre_execution(approval_policy: Mapping[str, Any] | None) -> bool:
    """审批策略是否要求执行前审核（CFAP-03 §12.1: {"pre_execution": true}）。"""
    if not approval_policy:
        return False
    value = approval_policy.get("pre_execution")
    if isinstance(value, bool):
        return value
    if isinstance(value, Mapping):
        return bool(value.get("required") or value.get("enabled"))
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes", "required"}
    return bool(value)


class TaskManager:
    def __init__(self, conn):
        self.conn = conn
        self.leases = LeaseManager(conn)

    # ------------------------------------------------------------------ 校验
    def _validate_title(self, title) -> str:
        if not isinstance(title, str) or not title.strip():
            raise ValidationError("title 必须是非空字符串")
        if len(title) > 255:
            raise ValidationError("title 长度不能超过 255")
        return title

    def _validate_optional_text(self, description, name: str = "description"):
        if description is None:
            return None
        if not isinstance(description, str):
            raise ValidationError(f"{name} 必须是字符串")
        return description

    def _validate_task_type(self, task_type) -> str:
        if not isinstance(task_type, str) or not task_type:
            raise ValidationError("task_type 必须是非空字符串")
        if len(task_type) > 64:
            raise ValidationError("task_type 长度不能超过 64")
        return task_type

    def _validate_priority(self, priority) -> int:
        if isinstance(priority, bool) or not isinstance(priority, int):
            raise ValidationError(f"priority 必须是整数: {priority!r}")
        return priority

    def _validate_budget(self, budget_limit) -> Decimal | None:
        if budget_limit is None:
            return None
        if isinstance(budget_limit, bool):
            raise ValidationError("budget_limit 不是合法数值")
        try:
            value = budget_limit if isinstance(budget_limit, Decimal) else Decimal(str(budget_limit))
        except (InvalidOperation, ValueError) as exc:
            raise ValidationError(f"budget_limit 不是合法数值: {budget_limit!r}") from exc
        if not value.is_finite():
            raise ValidationError("budget_limit 必须是有限数值")
        if value < 0:
            raise ValidationError("budget_limit 不得小于 0")
        return value

    def _validate_max_retries(self, max_retries, *, retry_count: int = 0) -> int:
        if isinstance(max_retries, bool) or not isinstance(max_retries, int):
            raise ValidationError(f"max_retries 必须是整数: {max_retries!r}")
        if max_retries < 0:
            raise ValidationError("max_retries 不能为负")
        if max_retries < retry_count:
            raise ValidationError(f"max_retries ({max_retries}) 不能小于已重试次数 ({retry_count})")
        return max_retries

    def _validate_timeout(self, timeout_seconds) -> int | None:
        if timeout_seconds is None:
            return None
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int):
            raise ValidationError(f"timeout_seconds 必须是整数: {timeout_seconds!r}")
        if timeout_seconds <= 0:
            raise ValidationError("timeout_seconds 必须大于 0")
        return timeout_seconds

    def _validate_mapping(self, value, name: str) -> dict:
        if value is None:
            return {}
        if not isinstance(value, Mapping):
            raise ValidationError(f"{name} 必须是 JSON 对象（mapping）")
        return dict(value)

    def _validate_actor(self, actor) -> str:
        actor = "system" if actor is None else actor
        if not isinstance(actor, str) or not actor:
            raise ValidationError("actor 必须是非空字符串")
        if len(actor) > 128:
            raise ValidationError("actor 长度不能超过 128")
        return actor

    def _validate_request_id(self, request_id) -> str | None:
        if request_id is None:
            return None
        if not isinstance(request_id, str) or not request_id:
            raise ValidationError("request_id 必须是非空字符串")
        if len(request_id) > 128:
            raise ValidationError("request_id 长度不能超过 128")
        return request_id

    def _require_agent(self, agent_id):
        if agent_id is None:
            raise ValidationError("agent_id 不能为空")
        agent = tasks_repo.get_agent(self.conn, agent_id)
        if agent is None:
            raise NotFoundError(f"Agent 不存在: {agent_id}")
        if not agent.enabled:
            raise ValidationError(f"Agent 已禁用: {agent_id}")
        return agent

    def _require_model(self, model_id):
        model = tasks_repo.get_model(self.conn, model_id)
        if model is None:
            raise NotFoundError(f"Model 不存在: {model_id}")
        if not model.enabled:
            raise ValidationError(f"Model 已禁用: {model_id}")
        return model

    def _require_executor(self, executor_id):
        if executor_id is None:
            raise ValidationError("executor_id 不能为空")
        executor = tasks_repo.get_executor(self.conn, executor_id)
        if executor is None:
            raise NotFoundError(f"Executor 不存在: {executor_id}")
        if not executor.enabled:
            raise ValidationError(f"Executor 已禁用: {executor_id}")
        return executor

    def _verify_lease(self, task_id, lease_token, require_lease: bool):
        """校验 lease_token；无效 / 已过期 / 不属于该 Task 时抛 LeaseLost。"""
        if lease_token is None:
            if require_lease:
                raise LeaseLost("该操作需要有效的 lease_token")
            return None
        return self.leases.verify(lease_token, task_id=task_id)

    # ------------------------------------------------------------------ CRUD
    def create_task(self, request) -> Task:
        """创建任务（draft 状态），校验 agent / model / executor 并写入 created 事件。

        幂等：request.request_id 重复提交时返回已存在的 Task，不产生重复记录。
        """
        req: TaskCreateRequest = normalize_task_request(request)
        title = self._validate_title(req.title)
        description = self._validate_optional_text(req.description)
        task_type = self._validate_task_type(req.task_type)
        priority = self._validate_priority(req.priority)
        budget_limit = self._validate_budget(req.budget_limit)
        max_retries = self._validate_max_retries(req.max_retries)
        timeout_seconds = self._validate_timeout(req.timeout_seconds)
        approval_policy = self._validate_mapping(req.approval_policy, "approval_policy")
        execution_config = self._validate_mapping(req.execution_config, "execution_config")
        metadata = self._validate_mapping(req.metadata, "metadata")
        request_id = self._validate_request_id(req.request_id)
        actor = self._validate_actor(req.actor)

        if req.agent_id is None:
            raise ValidationError("agent_id 不能为空")
        if req.executor_id is None:
            raise ValidationError("executor_id 不能为空")
        agent = self._require_agent(req.agent_id)
        model_id = as_uuid(req.model_id, "model_id") if req.model_id is not None else None
        if model_id is not None:
            self._require_model(model_id)
        executor = self._require_executor(req.executor_id)

        with transaction(self.conn):
            task_code = tasks_repo.next_task_code(self.conn)
            fields = {
                "task_code": task_code,
                "title": title,
                "description": description,
                "task_type": task_type,
                "status": "draft",
                "priority": priority,
                "agent_id": agent.id,
                "model_id": model_id,
                "executor_id": executor.id,
                "budget_limit": budget_limit,
                "max_retries": max_retries,
                "retry_count": 0,
                "timeout_seconds": timeout_seconds,
                "approval_policy": approval_policy,
                "execution_config": execution_config,
                "metadata": metadata,
                "request_id": request_id,
            }
            task, created = tasks_repo.insert_idempotent(self.conn, fields)
            if not created:
                if task is None:
                    raise ValidationError("任务创建幂等冲突但未找到已有任务")
                return task
            events_repo.append_task_event(
                self.conn,
                task.id,
                "created",
                from_status=None,
                to_status="draft",
                event_data={"task_code": task.task_code, "request_id": request_id},
                actor=actor,
            )
            logger.info("创建任务: task_id=%s task_code=%s", task.id, task.task_code)
            return task

    def get_task(self, task_id) -> Task:
        task = tasks_repo.get(self.conn, task_id)
        if task is None:
            raise NotFoundError(f"Task 不存在: {task_id}")
        return task

    def list_tasks(self, filters: Mapping[str, Any] | None = None) -> list[Task]:
        return tasks_repo.list_tasks(self.conn, filters)

    def get_task_events(self, task_id, *, limit: int = 200) -> list[TaskEvent]:
        self.get_task(task_id)  # 保证 Task 存在
        return events_repo.list_task_events(self.conn, task_id, limit=limit)

    # ------------------------------------------------------------------ 状态变更
    def _apply_transition(
        self,
        task: Task,
        to_status: str,
        *,
        actor,
        event_type: str,
        event_data: Mapping[str, Any] | None = None,
    ) -> Task:
        """在**已开启的事务**内：校验转换 → 更新状态/时间 → 写 task_events。"""
        validate_task_transition(task.status, to_status)
        now = utcnow()
        extra: dict[str, Any] = {"updated_at": now}
        if to_status in _STARTED_STATUSES and task.started_at is None:
            extra["started_at"] = now
        if to_status in TASK_TERMINAL_STATUSES:
            extra["completed_at"] = now
        updated = tasks_repo.update_status(
            self.conn,
            task.id,
            from_status=task.status,
            to_status=to_status,
            extra_fields=extra,
        )
        if updated is None:
            raise InvalidTransition("task", task.status, to_status, reason="状态已被并发修改")
        events_repo.append_task_event(
            self.conn,
            task.id,
            event_type,
            from_status=task.status,
            to_status=to_status,
            event_data=jsonable(dict(event_data or {})),
            actor=self._validate_actor(actor),
        )
        logger.info(
            "任务状态变更: task_id=%s task_code=%s %s -> %s event=%s actor=%s",
            updated.id,
            updated.task_code,
            task.status,
            to_status,
            event_type,
            actor,
        )
        return updated

    def transition_task(
        self,
        task_id,
        to_status: str,
        *,
        actor: str | None = None,
        event_type: str = "status_changed",
        event_data: Mapping[str, Any] | None = None,
        lease_token=None,
        require_lease: bool = False,
    ) -> Task:
        """通用受保护状态转换（Dispatcher / Approval 等调用入口）。

        非法转换抛 `InvalidTransition`；lease_token 无效抛 `LeaseLost`；
        状态更新与事件写入同一事务。
        """
        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            if lease_token is not None or require_lease:
                self._verify_lease(task.id, lease_token, require_lease)
            return self._apply_transition(
                task,
                to_status,
                actor=actor,
                event_type=event_type,
                event_data=event_data,
            )

    def submit_task(
        self,
        task_id,
        *,
        actor: str | None = None,
        lease_token=None,
        require_lease: bool = False,
    ) -> Task:
        """提交任务（仅 draft）：按 approval_policy 进入 pending_review 或 queued。"""
        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            if lease_token is not None or require_lease:
                self._verify_lease(task.id, lease_token, require_lease)
            target = (
                "pending_review"
                if _requires_pre_execution(task.approval_policy)
                else "queued"
            )
            if task.status != "draft":
                raise InvalidTransition(
                    "task", task.status, target, reason="submit_task 只允许 draft 状态"
                )
            return self._apply_transition(
                task,
                target,
                actor=actor,
                event_type="submitted",
                event_data={
                    "approval_policy": task.approval_policy,
                    "pre_execution_review": target == "pending_review",
                },
            )

    def cancel_task(
        self,
        task_id,
        *,
        actor: str | None = None,
        lease_token=None,
        require_lease: bool = False,
    ) -> Task:
        """取消任务（按 CFAP-02 §4.3：仅 queued / running 可取消）。"""
        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            if lease_token is not None or require_lease:
                self._verify_lease(task.id, lease_token, require_lease)
            return self._apply_transition(
                task,
                "cancelled",
                actor=actor,
                event_type="cancelled",
                event_data={"cancelled_from_status": task.status},
            )

    def update_task(
        self,
        task_id,
        changes: Mapping[str, Any],
        *,
        actor: str | None = None,
        lease_token=None,
        require_lease: bool = False,
    ) -> Task:
        """更新任务配置。

        - 不允许修改 status / task_code / actual_cost / retry_count 等受控字段。
        - 已完成/终态（completed / accepted / rejected / failed / cancelled）的任务拒绝任何编辑。
        - 已进入执行状态（dispatching/running/awaiting_approval/retry_waiting）的任务
          不允许修改 execution_config。
        """
        if not isinstance(changes, Mapping):
            raise ValidationError("changes 必须是 mapping")
        if not changes:
            raise ValidationError("changes 不能为空")
        unknown = sorted(set(changes) - UPDATABLE_FIELDS)
        if unknown:
            raise ValidationError(f"update_task 不支持修改字段: {', '.join(unknown)}")

        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            if lease_token is not None or require_lease:
                self._verify_lease(task.id, lease_token, require_lease)

            if task.status in TASK_NON_EDITABLE_STATUSES:
                raise ValidationError(
                    f"任务处于 {task.status!r} 状态（已完成/终态），不允许编辑任何字段"
                )

            validated: dict[str, Any] = {}
            if "title" in changes:
                validated["title"] = self._validate_title(changes["title"])
            if "description" in changes:
                validated["description"] = self._validate_optional_text(changes["description"])
            if "task_type" in changes:
                validated["task_type"] = self._validate_task_type(changes["task_type"])
            if "priority" in changes:
                validated["priority"] = self._validate_priority(changes["priority"])
            if "budget_limit" in changes:
                validated["budget_limit"] = self._validate_budget(changes["budget_limit"])
            if "max_retries" in changes:
                validated["max_retries"] = self._validate_max_retries(
                    changes["max_retries"], retry_count=task.retry_count
                )
            if "timeout_seconds" in changes:
                validated["timeout_seconds"] = self._validate_timeout(changes["timeout_seconds"])
            if "approval_policy" in changes:
                policy = changes["approval_policy"]
                if policy is None:
                    raise ValidationError("approval_policy 不能为空")
                validated["approval_policy"] = self._validate_mapping(policy, "approval_policy")
            if "metadata" in changes:
                validated["metadata"] = self._validate_mapping(changes["metadata"], "metadata")
            if "execution_config" in changes:
                if task.status not in EXECUTION_CONFIG_EDITABLE_STATUSES:
                    raise ValidationError(
                        f"任务处于 {task.status!r} 状态，已进入执行流程，不允许修改 execution_config"
                    )
                validated["execution_config"] = self._validate_mapping(
                    changes["execution_config"], "execution_config"
                )

            validated["updated_at"] = utcnow()
            updated = tasks_repo.update_fields(self.conn, task.id, validated)
            events_repo.append_task_event(
                self.conn,
                task.id,
                "updated",
                from_status=None,
                to_status=None,
                event_data={
                    "changed_fields": sorted(changes.keys()),
                    "changes": jsonable(dict(changes)),
                },
                actor=self._validate_actor(actor),
            )
            return updated
