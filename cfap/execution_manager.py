"""ExecutionManager —— 执行实例管理（CFAP-03 §3）。

规则（CFAP-02 §3.2 / §4.4 / §6.2）：
- 一个 Task 可以有多个 Execution；重试必须新建 Execution（retry_of 指向原 Execution）。
- execution_no 在 Task 内递增并唯一；idempotency_key 唯一（默认 task_id + execution_no）。
- 创建 Execution 时固化 input_snapshot（Task 当前快照）与预算/模型/执行器信息。
- 状态更新必须经状态机校验，并在**同一事务**追加 execution_events。
- 已进入终态（completed / failed / cancelled）的 Execution 不允许覆盖结果或错误。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Mapping
from typing import Any

from .db import transaction, utcnow
from .errors import (
    ExecutionClosed,
    IdempotencyConflict,
    InvalidTransition,
    NotFoundError,
    ValidationError,
)
from .lease_manager import LeaseManager
from .models import Execution, ExecutionEvent, Task, jsonable
from .repo import as_uuid
from .repo import events as events_repo
from .repo import executions as executions_repo
from .repo import tasks as tasks_repo
from .state_machine import (
    EXECUTION_FINAL_STATUSES,
    validate_execution_transition,
)

_INTERNAL_EVENT_PREFIX = "cfap:internal:"

logger = logging.getLogger(__name__)


def _internal_runtime_event_id(event_type: str) -> str:
    """为 CFAP 内部产生的执行事件生成稳定的去重键前缀（保证唯一）。"""
    return f"{_INTERNAL_EVENT_PREFIX}{event_type}:{uuid.uuid4()}"


class ExecutionManager:
    def __init__(self, conn):
        self.conn = conn
        self.leases = LeaseManager(conn)

    # ------------------------------------------------------------------ 校验
    def _validate_actor(self, actor) -> str:
        actor = "system" if actor is None else actor
        if not isinstance(actor, str) or not actor:
            raise ValidationError("actor 必须是非空字符串")
        if len(actor) > 128:
            raise ValidationError("actor 长度不能超过 128")
        return actor

    def _validate_runtime_event_id(self, runtime_event_id):
        if runtime_event_id is None:
            return None
        if not isinstance(runtime_event_id, str) or not runtime_event_id:
            raise ValidationError("runtime_event_id 必须是非空字符串")
        if len(runtime_event_id) > 255:
            raise ValidationError("runtime_event_id 长度不能超过 255")
        return runtime_event_id

    def _validate_error_code(self, error_code):
        if error_code is None:
            return None
        if not isinstance(error_code, str) or not error_code:
            raise ValidationError("error_code 必须是非空字符串")
        if len(error_code) > 64:
            raise ValidationError("error_code 长度不能超过 64")
        return error_code

    def _validate_error_message(self, error_message):
        if error_message is None:
            return None
        if not isinstance(error_message, str):
            raise ValidationError("error_message 必须是字符串")
        return error_message

    def _verify_lease(self, execution: Execution, lease_token):
        if lease_token is None:
            return None
        return self.leases.verify(lease_token, task_id=execution.task_id)

    def _snapshot_from_task(self, task: Task) -> dict:
        """Execution 输入快照：Task 当前状态与配置（CFAP-03 §3.3）。"""
        return jsonable(
            {
                "task_id": task.id,
                "task_code": task.task_code,
                "title": task.title,
                "description": task.description,
                "task_type": task.task_type,
                "priority": task.priority,
                "task_status": task.status,
                "agent_id": task.agent_id,
                "model_id": task.model_id,
                "executor_id": task.executor_id,
                "budget_limit": task.budget_limit,
                "max_retries": task.max_retries,
                "timeout_seconds": task.timeout_seconds,
                "approval_policy": task.approval_policy or {},
                "execution_config": task.execution_config or {},
                "metadata": task.metadata or {},
                "snapshot_at": utcnow(),
            }
        )

    # ------------------------------------------------------------------ 查询
    def get_execution(self, execution_id) -> Execution:
        execution = executions_repo.get(self.conn, execution_id)
        if execution is None:
            raise NotFoundError(f"Execution 不存在: {execution_id}")
        return execution

    def list_executions(self, task_id) -> list[Execution]:
        # 保证 Task 存在（避免对不存在的 task 静默返回空列表）
        if tasks_repo.get(self.conn, task_id) is None:
            raise NotFoundError(f"Task 不存在: {task_id}")
        return executions_repo.list_by_task(self.conn, task_id)

    def get_execution_events(self, execution_id, *, limit: int = 200) -> list[ExecutionEvent]:
        self.get_execution(execution_id)
        return events_repo.list_execution_events(self.conn, execution_id, limit=limit)

    # ------------------------------------------------------------------ 创建
    def create_execution(
        self,
        task_id,
        *,
        idempotency_key: str | None = None,
        retry_of=None,
        input_snapshot: Mapping[str, Any] | None = None,
        runtime_type: str | None = None,
        actor: str | None = None,
        model_id=None,
        model_routing: Mapping[str, Any] | None = None,
    ) -> Execution:
        """创建一次新的 Execution（status=created）。

        - execution_no 在 Task 内递增（1, 2, 3...）。
        - 幂等：显式 idempotency_key 已存在时返回原 Execution；默认键为
          `task_id:execution_no`（CFAP-02 §6.2）。
        - 重试：传 retry_of 指向原 Execution，会累加 Task.retry_count 并校验 max_retries。
        - `model_id`：Dispatcher 经 ModelRouter 路由后的模型覆盖值（可选）；
          `model_routing`：路由结果快照（可选，写入 input_snapshot["model_router"]）。
        """
        actor = self._validate_actor(actor)
        if idempotency_key is not None:
            if not isinstance(idempotency_key, str) or not idempotency_key:
                raise ValidationError("idempotency_key 必须是非空字符串")
            if len(idempotency_key) > 128:
                raise ValidationError("idempotency_key 长度不能超过 128")
        if input_snapshot is not None and not isinstance(input_snapshot, Mapping):
            raise ValidationError("input_snapshot 必须是 JSON 对象（mapping）")
        if model_routing is not None and not isinstance(model_routing, Mapping):
            raise ValidationError("model_routing 必须是 JSON 对象（mapping）")
        routed_model_id = as_uuid(model_id, "model_id") if model_id is not None else None

        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")

            if idempotency_key is not None:
                existing = executions_repo.get_by_idempotency_key(self.conn, idempotency_key)
                if existing is not None:
                    if existing.task_id != task.id:
                        raise IdempotencyConflict(
                            f"idempotency_key {idempotency_key!r} 已被其它 Task 的 Execution 占用"
                        )
                    return existing

            retry_uuid = None
            if retry_of is not None:
                retry_uuid = as_uuid(retry_of, "retry_of")
                original = executions_repo.get(self.conn, retry_uuid)
                if original is None:
                    raise NotFoundError(f"原 Execution 不存在: {retry_of}")
                if original.task_id != task.id:
                    raise ValidationError("retry_of 必须指向同一 Task 的 Execution")
                if task.retry_count + 1 > task.max_retries:
                    raise ValidationError(
                        f"超过最大重试次数: retry_count={task.retry_count}, max_retries={task.max_retries}"
                    )

            execution_no = executions_repo.next_execution_no(self.conn, task.id)
            execution_code = executions_repo.next_execution_code(self.conn)
            key = idempotency_key or f"{task.id}:{execution_no}"

            if input_snapshot is not None:
                snapshot = jsonable(dict(input_snapshot))
            else:
                snapshot = self._snapshot_from_task(task)
                if routed_model_id is not None and task.model_id is None:
                    snapshot["model_id"] = str(routed_model_id)
                if model_routing is not None:
                    snapshot["model_router"] = jsonable(dict(model_routing))

            executor = tasks_repo.get_executor(self.conn, task.executor_id)
            resolved_runtime_type = runtime_type or (executor.runtime_type if executor else None)
            model_id = routed_model_id if routed_model_id is not None else task.model_id
            if model_id is None:
                agent = tasks_repo.get_agent(self.conn, task.agent_id)
                model_id = agent.default_model_id if agent else None

            fields = {
                "execution_code": execution_code,
                "task_id": task.id,
                "execution_no": execution_no,
                "status": "created",
                "runtime_type": resolved_runtime_type,
                "agent_id": task.agent_id,
                "model_id": model_id,
                "executor_id": task.executor_id,
                "idempotency_key": key,
                "input_snapshot": snapshot,
                "retry_of": retry_uuid,
            }
            execution = executions_repo.insert(self.conn, fields)
            if execution is None:
                # idempotency_key 冲突（并发或同键重复提交）：回读幂等结果
                existing = executions_repo.get_by_idempotency_key(self.conn, key)
                if existing is None:
                    raise ValidationError(f"Execution 创建幂等冲突但未找到已有记录: {key}")
                if existing.task_id != task.id:
                    raise IdempotencyConflict(
                        f"idempotency_key {key!r} 已被其它 Task 的 Execution 占用"
                    )
                return existing

            if retry_uuid is not None:
                tasks_repo.update_fields(
                    self.conn, task.id, {"retry_count": task.retry_count + 1, "updated_at": utcnow()}
                )

            events_repo.append_execution_event(
                self.conn,
                execution.id,
                "execution_created",
                f"cfap:created:{execution.id}",
                payload={
                    "execution_no": execution_no,
                    "execution_code": execution_code,
                    "retry_of": str(retry_uuid) if retry_uuid else None,
                    "idempotency_key": key,
                },
                processed=True,
            )
            events_repo.append_task_event(
                self.conn,
                task.id,
                "execution_created",
                from_status=None,
                to_status=None,
                event_data={
                    "execution_id": execution.id,
                    "execution_no": execution_no,
                    "execution_code": execution_code,
                    "retry_of": retry_uuid,
                },
                actor=actor,
            )
            return execution

    def retry_execution(self, execution_id, *, idempotency_key=None, actor: str | None = None) -> Execution:
        """基于某次 Execution 创建重试 Execution（retry_of 指向原 Execution）。"""
        with transaction(self.conn):
            original = executions_repo.get_for_update(self.conn, execution_id)
            if original is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            return self.create_execution(
                original.task_id,
                idempotency_key=idempotency_key,
                retry_of=original.id,
                actor=actor,
            )

    # ------------------------------------------------------------------ 状态更新
    def _transition(
        self,
        execution: Execution,
        to_status: str,
        *,
        extra_fields: Mapping[str, Any] | None = None,
        runtime_event_id: str | None = None,
        event_payload: Mapping[str, Any] | None = None,
        event_type: str = "status_changed",
        actor: str | None = None,
        sequence_no: int | None = None,
        event_cursor: str | None = None,
    ) -> Execution:
        """在**已开启的事务**内：事件去重 → 校验转换 → 更新状态/时间 → 写 execution_events。"""
        payload: dict[str, Any] = {
            "from_status": execution.status,
            "to_status": to_status,
            **jsonable(dict(event_payload or {})),
        }
        # actor 落盘到 execution_events.payload（表本身没有 actor 列）
        if actor is not None:
            payload["actor"] = actor
        # 外部 runtime_event_id 先落表做去重：重复事件直接幂等返回，不重复更新状态
        if runtime_event_id is not None:
            event = events_repo.append_execution_event(
                self.conn,
                execution.id,
                event_type,
                runtime_event_id,
                payload=payload,
                sequence_no=sequence_no,
                event_cursor=event_cursor,
                processed=True,
            )
            if event is None:
                return execution

        validate_execution_transition(execution.status, to_status)
        now = utcnow()
        extra: dict[str, Any] = {}
        if to_status == "running" and execution.started_at is None:
            extra["started_at"] = now
        if to_status in EXECUTION_FINAL_STATUSES:
            extra["finished_at"] = now
        if extra_fields:
            extra.update(extra_fields)

        updated = executions_repo.update_status(
            self.conn,
            execution.id,
            from_status=execution.status,
            to_status=to_status,
            extra_fields=extra,
        )
        if updated is None:
            raise InvalidTransition(
                "execution", execution.status, to_status, reason="状态已被并发修改"
            )

        if runtime_event_id is None:
            events_repo.append_execution_event(
                self.conn,
                execution.id,
                event_type,
                _internal_runtime_event_id(event_type),
                payload=payload,
                sequence_no=sequence_no,
                event_cursor=event_cursor,
                processed=True,
            )
        logger.info(
            "Execution 状态变更: execution_id=%s task_id=%s %s -> %s event=%s actor=%s",
            updated.id,
            updated.task_id,
            execution.status,
            to_status,
            event_type,
            actor,
        )
        return updated

    def update_execution_status(
        self,
        execution_id,
        status: str,
        *,
        runtime_event_id: str | None = None,
        event_payload: Mapping[str, Any] | None = None,
        actor: str | None = None,
        lease_token=None,
        sequence_no: int | None = None,
        event_cursor: str | None = None,
        error_code: str | None = None,
        error_message: str | None = None,
        output: Any = None,
        runtime_execution_id: str | None = None,
    ) -> Execution:
        """按状态机更新 Execution 状态（同事务写 execution_events）。"""
        if not isinstance(status, str) or not status:
            raise ValidationError("status 必须是非空字符串")
        runtime_event_id = self._validate_runtime_event_id(runtime_event_id)
        error_code = self._validate_error_code(error_code)
        error_message = self._validate_error_message(error_message)
        if runtime_execution_id is not None and (
            not isinstance(runtime_execution_id, str) or len(runtime_execution_id) > 255
        ):
            raise ValidationError("runtime_execution_id 必须是不超过 255 的字符串")
        actor = self._validate_actor(actor)

        with transaction(self.conn):
            execution = executions_repo.get_for_update(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            self._verify_lease(execution, lease_token)

            extra: dict[str, Any] = {}
            if error_code is not None:
                extra["error_code"] = error_code
            if error_message is not None:
                extra["error_message"] = error_message
            if output is not None:
                extra["output"] = jsonable(output)
            if runtime_execution_id is not None:
                extra["runtime_execution_id"] = runtime_execution_id
            return self._transition(
                execution,
                status,
                extra_fields=extra,
                runtime_event_id=runtime_event_id,
                event_payload=event_payload,
                actor=actor,
                sequence_no=sequence_no,
                event_cursor=event_cursor,
            )

    # ------------------------------------------------------------------ 结果 / 错误
    def record_execution_result(
        self,
        execution_id,
        output,
        *,
        status: str | None = None,
        runtime_event_id: str | None = None,
        actor: str | None = None,
        lease_token=None,
    ) -> Execution:
        """记录执行结果（output）。

        - `status` 给定时在同一事务内做状态转换（例如 'completed'）。
        - 终态 Execution 不允许被不同结果覆盖（抛 ExecutionClosed）；相同结果幂等返回。
        """
        runtime_event_id = self._validate_runtime_event_id(runtime_event_id)
        actor = self._validate_actor(actor)
        normalized_output = jsonable(output)

        with transaction(self.conn):
            execution = executions_repo.get_for_update(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            self._verify_lease(execution, lease_token)

            if execution.status in EXECUTION_FINAL_STATUSES:
                if execution.output == normalized_output and status in (None, execution.status):
                    return execution
                raise ExecutionClosed(
                    f"Execution {execution_id} 已处于终态 {execution.status}，不允许覆盖执行结果"
                )
            if status is not None:
                return self._transition(
                    execution,
                    status,
                    extra_fields={"output": normalized_output},
                    runtime_event_id=runtime_event_id,
                    event_payload={"result_recorded": True},
                    event_type="result_recorded",
                    actor=actor,
                )
            # 先写事件做去重：重复的 runtime_event_id 不得覆盖已记录的结果
            event = events_repo.append_execution_event(
                self.conn,
                execution.id,
                "result_recorded",
                runtime_event_id or _internal_runtime_event_id("result_recorded"),
                payload={"result_recorded": True, "actor": actor},
                processed=True,
            )
            if event is None:
                return execution
            return executions_repo.update_fields(
                self.conn, execution.id, {"output": normalized_output}
            )

    def record_execution_error(
        self,
        execution_id,
        error_code: str,
        error_message: str | None = None,
        *,
        status: str | None = None,
        runtime_event_id: str | None = None,
        actor: str | None = None,
        lease_token=None,
    ) -> Execution:
        """记录执行错误（error_code / error_message）。

        - `status` 给定时在同一事务内做状态转换（例如 'failed'）。
        - 终态 Execution 不允许被不同错误覆盖（抛 ExecutionClosed）；相同错误幂等返回。
        """
        error_code = self._validate_error_code(error_code)
        if error_code is None:
            raise ValidationError("error_code 不能为空")
        error_message = self._validate_error_message(error_message)
        runtime_event_id = self._validate_runtime_event_id(runtime_event_id)
        actor = self._validate_actor(actor)

        with transaction(self.conn):
            execution = executions_repo.get_for_update(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            self._verify_lease(execution, lease_token)

            if execution.status in EXECUTION_FINAL_STATUSES:
                if (
                    execution.error_code == error_code
                    and execution.error_message == error_message
                    and status in (None, execution.status)
                ):
                    return execution
                raise ExecutionClosed(
                    f"Execution {execution_id} 已处于终态 {execution.status}，不允许覆盖错误信息"
                )
            if status is not None:
                return self._transition(
                    execution,
                    status,
                    extra_fields={"error_code": error_code, "error_message": error_message},
                    runtime_event_id=runtime_event_id,
                    event_payload={"error_code": error_code, "error_message": error_message},
                    event_type="error_recorded",
                    actor=actor,
                )
            # 先写事件做去重：重复的 runtime_event_id 不得覆盖已记录的错误信息
            event = events_repo.append_execution_event(
                self.conn,
                execution.id,
                "error_recorded",
                runtime_event_id or _internal_runtime_event_id("error_recorded"),
                payload={
                    "error_code": error_code,
                    "error_message": error_message,
                    "actor": actor,
                },
                processed=True,
            )
            if event is None:
                return execution
            return executions_repo.update_fields(
                self.conn,
                execution.id,
                {"error_code": error_code, "error_message": error_message},
            )

    # ------------------------------------------------------------------ 取消 / 恢复
    def cancel_execution(
        self,
        execution_id,
        *,
        confirmed: bool = False,
        runtime_event_id: str | None = None,
        actor: str | None = None,
        lease_token=None,
    ) -> Execution:
        """取消 Execution。

        按 CFAP-02 §4.4：
        - running -> cancelling（发起取消）
        - cancelling -> cancelled（confirmed=True，表示已确认取消完成）
        - 已 cancelled 时幂等返回；其它终态 / 无法取消的状态抛 InvalidTransition。
        """
        runtime_event_id = self._validate_runtime_event_id(runtime_event_id)
        actor = self._validate_actor(actor)

        with transaction(self.conn):
            execution = executions_repo.get_for_update(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            self._verify_lease(execution, lease_token)

            if execution.status == "cancelled":
                return execution
            if execution.status == "cancelling":
                if not confirmed:
                    return execution
                return self._transition(
                    execution,
                    "cancelled",
                    runtime_event_id=runtime_event_id,
                    event_payload={"confirmed": True},
                    actor=actor,
                )
            if execution.status == "running":
                return self._transition(
                    execution,
                    "cancelling",
                    runtime_event_id=runtime_event_id,
                    event_payload={"cancel_requested": True},
                    actor=actor,
                )
            # 状态机中只有 running 能转入 cancelling（cancelling / cancelled 已在上方处理）；
            # created / submitted / waiting / completed / failed / interrupted / recovery_pending
            # 均不可取消，这里显式报错，不再保留不可达的 _transition 兜底路径。
            raise InvalidTransition(
                "execution",
                execution.status,
                "cancelling",
                reason="只有 running 状态的 Execution 才能发起取消",
            )

    def recover_execution(
        self,
        execution_id,
        *,
        outcome: str | None = None,
        runtime_event_id: str | None = None,
        actor: str | None = None,
        lease_token=None,
    ) -> Execution:
        """恢复中断的执行（CFAP-02 §4.4）。

        - interrupted -> recovery_pending
        - recovery_pending -> running | failed（由 `outcome` 指定；P2 Runtime 对账后确认）
        - `outcome=None` 且已在 recovery_pending 时保持不动（等待对账）
        """
        runtime_event_id = self._validate_runtime_event_id(runtime_event_id)
        actor = self._validate_actor(actor)
        if outcome is not None and outcome not in ("running", "failed"):
            raise ValidationError(f"outcome 只能是 'running' 或 'failed': {outcome!r}")

        with transaction(self.conn):
            execution = executions_repo.get_for_update(self.conn, execution_id)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            self._verify_lease(execution, lease_token)

            if execution.status == "interrupted":
                return self._transition(
                    execution,
                    "recovery_pending",
                    runtime_event_id=runtime_event_id,
                    event_payload={"recovery_requested": True},
                    actor=actor,
                )
            if execution.status == "recovery_pending":
                if outcome is None:
                    return execution
                return self._transition(
                    execution,
                    outcome,
                    runtime_event_id=runtime_event_id,
                    event_payload={"recovery_outcome": outcome},
                    actor=actor,
                )
            raise InvalidTransition(
                "execution",
                execution.status,
                "recovery_pending",
                reason="recover_execution 只支持 interrupted / recovery_pending",
            )
