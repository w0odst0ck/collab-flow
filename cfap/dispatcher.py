"""Dispatcher —— 常驻任务调度器（CFAP-03 §4 / CFAP-05 §4.5）。

一轮调度严格按任务书 §3.2 的顺序执行：

1. 过期租约回收：`LeaseManager.expire_stale()`（只改租约状态）
2. 对账：检查 `dispatching` / `running` 任务（租约持有者续期；租约丢失先查
   Execution 再决定接管 / 落完成 / 失败重试，不得仅凭租约过期新建 Execution）
3. 认领可运行任务：先把到期的 `retry_waiting` 按指数退避推进到 `queued`，
   再按 `priority DESC, created_at ASC` 认领，受全局 / per-agent / per-model
   并发上限约束；提交前先查非终态 Execution，有则接管，不新建
4. 超时：对非终态 Execution 按 `started_at + timeout_seconds` 判定并走失败重试路径
5. 并发 guard：本轮结算全局 / per-agent / per-model 占用，超限不认领新任务

常驻入口：`start()` 循环 `dispatch_once()`；`stop()` 或 SIGTERM/SIGINT 优雅退出
（当前轮做完）。多实例安全依赖 `task_leases` 唯一索引 + lease_token 校验，
不使用文件锁。CLI：`python -m cfap.dispatcher [--once|--health-check|常驻]`。
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import logging
import os
import signal
import sys
import threading
import traceback
import uuid
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any
from uuid import UUID

from psycopg.pq import TransactionStatus

from . import db
from .approval_manager import ApprovalManager
from .budget_guard import BudgetGuard
from .db import utcnow
from .errors import (
    IdempotencyConflict,
    InvalidTransition,
    LeaseHeld,
    LeaseLost,
    NotFoundError,
    ValidationError,
)
from .execution_manager import ExecutionManager
from .lease_manager import LeaseManager
from .model_router import ModelRouter
from .models import Execution, Task, TaskLease
from .observability import configure_logging
from .openma_adapter import OpenMAAdapter
from .repo import agent_sessions as agent_sessions_repo
from .repo import as_uuid
from .repo import events as events_repo
from .repo import executions as executions_repo
from .repo import leases as leases_repo
from .repo import tasks as tasks_repo
from .runtime_adapter import RuntimeAdapter, StubRuntimeAdapter
from .state_machine import (
    EXECUTION_FINAL_STATUSES,
    EXECUTION_STATUSES,
    TASK_TERMINAL_STATUSES,
)
from .task_manager import TaskManager

__all__ = [
    "DispatchResult",
    "Dispatcher",
    "DispatcherConfig",
    "main",
]

# Execution 非终态集合（超时扫描 / 对账用）
NON_TERMINAL_EXECUTION_STATUSES: tuple[str, ...] = tuple(
    s for s in EXECUTION_STATUSES if s not in EXECUTION_FINAL_STATUSES
)

# 运行中占用并发额度的任务状态（dispatching/running 代表执行资源被占用）
_CONCURRENCY_TASK_STATUSES: tuple[str, ...] = ("dispatching", "running")

# adapter.get_execution 抛异常时的哨兵（本轮跳过状态更新，等待下次对账）
_RUNTIME_UNAVAILABLE = object()

ENV_PREFIX = "CFAP_DISPATCHER_"

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Display / config / result
# ---------------------------------------------------------------------------


@dataclass
class DispatcherConfig:
    """Dispatcher 配置（全部有默认值，可从 env `CFAP_DISPATCHER_*` 覆盖）。"""

    poll_interval_s: float = 1.0
    max_concurrency: int = 2
    max_concurrency_per_agent: int = 1
    max_concurrency_per_model: int = 2
    lease_ttl_ms: int = 60_000
    dry_run: bool = False
    retry_backoff_base_s: float = 5.0
    retry_backoff_factor: float = 2.0
    retry_backoff_cap_s: float = 300.0

    def __post_init__(self) -> None:
        self._check_number("poll_interval_s", self.poll_interval_s, minimum=0.0)
        self._check_number("max_concurrency", self.max_concurrency, minimum=1, integer=True)
        self._check_number(
            "max_concurrency_per_agent", self.max_concurrency_per_agent, minimum=1, integer=True
        )
        self._check_number(
            "max_concurrency_per_model", self.max_concurrency_per_model, minimum=1, integer=True
        )
        self._check_number("lease_ttl_ms", self.lease_ttl_ms, minimum=0, integer=True)
        if not isinstance(self.dry_run, bool):
            raise ValidationError("dry_run 必须是布尔值")
        self._check_number("retry_backoff_base_s", self.retry_backoff_base_s, minimum=0.0)
        self._check_number(
            "retry_backoff_factor", self.retry_backoff_factor, minimum=0.0, strict=True
        )
        self._check_number("retry_backoff_cap_s", self.retry_backoff_cap_s, minimum=0.0)

    @staticmethod
    def _check_number(name: str, value, *, minimum, integer: bool = False, strict: bool = False):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValidationError(f"{name} 必须是数值: {value!r}")
        if integer and not isinstance(value, int):
            raise ValidationError(f"{name} 必须是整数: {value!r}")
        if strict:
            if value <= minimum:
                raise ValidationError(f"{name} 必须大于 {minimum}: {value!r}")
        elif value < minimum:
            raise ValidationError(f"{name} 不能小于 {minimum}: {value!r}")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> DispatcherConfig:
        """从环境变量读取配置（仅覆盖已设置的项）。"""
        source = os.environ if env is None else env
        overrides: dict[str, Any] = {}
        float_vars = {
            "POLL_INTERVAL_S": ("poll_interval_s", float),
            "RETRY_BACKOFF_BASE_S": ("retry_backoff_base_s", float),
            "RETRY_BACKOFF_FACTOR": ("retry_backoff_factor", float),
            "RETRY_BACKOFF_CAP_S": ("retry_backoff_cap_s", float),
        }
        int_vars = {
            "MAX_CONCURRENCY": ("max_concurrency", int),
            "MAX_CONCURRENCY_PER_AGENT": ("max_concurrency_per_agent", int),
            "MAX_CONCURRENCY_PER_MODEL": ("max_concurrency_per_model", int),
            "LEASE_TTL_MS": ("lease_ttl_ms", int),
        }
        for vars_map in (float_vars, int_vars):
            for suffix, (name, caster) in vars_map.items():
                raw = source.get(f"{ENV_PREFIX}{suffix}")
                if raw in (None, ""):
                    continue
                try:
                    overrides[name] = caster(raw)
                except (TypeError, ValueError) as exc:
                    raise ValidationError(
                        f"环境变量 {ENV_PREFIX}{suffix} 无效: {exc!r}"
                    ) from exc
        raw_dry_run = source.get(f"{ENV_PREFIX}DRY_RUN")
        if raw_dry_run not in (None, ""):
            overrides["dry_run"] = str(raw_dry_run).strip().lower() in {
                "1",
                "true",
                "yes",
                "on",
            }
        try:
            return cls(**overrides)
        except (TypeError, ValueError) as exc:
            raise ValidationError(f"环境变量配置无效: {exc}") from exc

    def backoff_seconds(self, retry_count: int) -> float:
        """指数退避：base * factor^retry_count，上限 cap。"""
        exponent = max(0, int(retry_count))
        try:
            delay = self.retry_backoff_base_s * (self.retry_backoff_factor**exponent)
        except OverflowError:
            delay = self.retry_backoff_cap_s
        return min(delay, self.retry_backoff_cap_s)


@dataclass
class DispatchResult:
    """一轮 dispatch_once 的结果。

    - claimed / started / completed / failed / reconciled：Task ID 列表
    - timed_out：Execution ID 列表
    """

    claimed: list[UUID] = field(default_factory=list)
    started: list[UUID] = field(default_factory=list)
    completed: list[UUID] = field(default_factory=list)
    failed: list[UUID] = field(default_factory=list)
    timed_out: list[UUID] = field(default_factory=list)
    reconciled: list[UUID] = field(default_factory=list)

    def counts(self) -> dict[str, int]:
        return {
            "claimed": len(self.claimed),
            "started": len(self.started),
            "completed": len(self.completed),
            "failed": len(self.failed),
            "timed_out": len(self.timed_out),
            "reconciled": len(self.reconciled),
        }

    def summary(self) -> str:
        counts = self.counts()
        return " ".join(f"{key}={value}" for key, value in counts.items())


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------


def _approval_flag(policy: Mapping[str, Any] | None, *keys: str) -> bool:
    """读取 approval_policy 中的布尔标记（兼容 bool / mapping / 字符串写法）。"""
    if not policy or not isinstance(policy, Mapping):
        return False
    for key in keys:
        if key not in policy:
            continue
        value = policy[key]
        if isinstance(value, bool):
            return value
        if isinstance(value, Mapping):
            if value.get("required") or value.get("enabled"):
                return True
        elif isinstance(value, str):
            if value.strip().lower() in {"true", "1", "yes", "required"}:
                return True
        elif value:
            return True
    return False


def _needs_post_execution_approval(task: Task) -> bool:
    """执行完成后的验收审批（CFAP-03 §12.1：final_acceptance / post_execution）。"""
    return _approval_flag(task.approval_policy, "final_acceptance", "post_execution")


class Dispatcher:
    def __init__(
        self,
        conn,
        *,
        adapter: RuntimeAdapter,
        owner_id: str,
        config: DispatcherConfig | None = None,
        budget_guard: BudgetGuard | None = None,
        approval_manager: ApprovalManager | None = None,
    ):
        if not isinstance(owner_id, str) or not owner_id:
            raise ValidationError("owner_id 必须是非空字符串")
        if len(owner_id) > 128:
            raise ValidationError("owner_id 长度不能超过 128")
        self.conn = conn
        self.adapter = adapter
        self.owner_id = owner_id
        self.config = config or DispatcherConfig()
        self.leases = LeaseManager(conn, default_ttl_ms=self.config.lease_ttl_ms)
        self.tasks = TaskManager(conn)
        self.executions = ExecutionManager(conn)
        # 预算门禁（CFAP-03 §8.3：执行前先检查预算）与验收审批（CFAP-03 §10）
        self.budget_guard = (
            budget_guard
            if budget_guard is not None
            else BudgetGuard(conn, agent_lookup=self._memo_agent)
        )
        self.approvals = (
            approval_manager if approval_manager is not None else ApprovalManager(conn)
        )
        self.model_router = ModelRouter(
            conn, adapter=adapter, agent_lookup=self._memo_agent
        )
        self._stop_event = threading.Event()
        self._running = False
        self._standalone_depth = 0
        # 每轮调度内的查询 memo（agent / executor / task 超时），dispatch_once 重置
        self._round_memo: dict[tuple[str, Any], Any] | None = None

    # ------------------------------------------------------------------ 事务边界
    @contextlib.contextmanager
    def _unit_of_work(self):
        """独立运行时的事务边界（兼容测试的外层事务）。

        psycopg 默认 autocommit=False：任何裸 SELECT 都会隐式开启事务，后续
        `conn.transaction()` 只能建 SAVEPOINT，最终 `conn.close()` 会把整轮写入回滚。
        因此：调用前连接处于 IDLE（独立运行）时，成功结束后提交、异常时回滚；
        调用前已有外层事务（测试用 CfapDBTestCase）时保持原样，由外层决定回滚。
        """
        standalone = self.conn.info.transaction_status == TransactionStatus.IDLE
        if standalone:
            self._standalone_depth += 1
        try:
            yield
        except Exception:
            if standalone:
                try:
                    self.conn.rollback()
                except Exception:  # noqa: BLE001, S110 - 回滚失败不覆盖原异常
                    pass
            raise
        else:
            if standalone and self.conn.info.transaction_status != TransactionStatus.IDLE:
                self.conn.commit()
        finally:
            if standalone:
                self._standalone_depth = max(0, self._standalone_depth - 1)

    def _commit_if_standalone(self) -> None:
        """独立运行时立即提交当前事务（把已落库的 runtime_execution_id 固化）。

        测试中通常处于外层事务（standalone_depth == 0），此时不提交，由外层决定。
        提交后连接回到 IDLE；外层 _unit_of_work 仍保持 standalone 语义，
        后续 SQL 会隐式开启新事务并在轮末提交 / 异常时回滚。
        """
        if self._standalone_depth > 0:
            self.conn.commit()

    # ------------------------------------------------------------------ 公共 API
    def claim_task(self, task_id) -> TaskLease | None:
        """认领 Task 租约；已被有效租约占用时返回 None（LeaseHeld 被吞掉）。"""
        with self._unit_of_work():
            try:
                return self.leases.acquire(
                    task_id, self.owner_id, ttl_ms=self.config.lease_ttl_ms
                )
            except LeaseHeld:
                return None

    def release_lease(self, task_id) -> TaskLease | None:
        """释放本 Dispatcher 持有的有效租约；无租约 / 非自己持有 / 已失效返回 None。"""
        with self._unit_of_work():
            lease = self.leases.get_active_lease(task_id)
            if lease is None or lease.owner_id != self.owner_id:
                return None
            try:
                return self.leases.release(task_id, lease.lease_token)
            except LeaseLost:
                return None

    def renew_lease(self, task_id) -> TaskLease | None:
        """续期本 Dispatcher 持有的有效租约；无租约 / 非自己持有 / 已失效返回 None。"""
        with self._unit_of_work():
            lease = self.leases.get_active_lease(task_id)
            if lease is None or lease.owner_id != self.owner_id:
                return None
            try:
                return self.leases.renew(
                    task_id, lease.lease_token, ttl_ms=self.config.lease_ttl_ms
                )
            except LeaseLost:
                return None

    def handle_timeout(self, execution_id) -> Execution:
        """处理执行超时：Execution -> failed(TIMEOUT)，Task -> retry_waiting / failed。"""
        with self._unit_of_work():
            execution = self.executions.get_execution(execution_id)
            if execution.status in EXECUTION_FINAL_STATUSES:
                return execution
            task = tasks_repo.get(self.conn, execution.task_id)
            if task is None:
                return execution
            timeout_s = self._timeout_seconds_for(task)
            message = (
                f"execution timeout after {timeout_s}s"
                if timeout_s is not None
                else "execution timeout"
            )
            lease = self.leases.get_active_lease(task.id)
            token = lease.lease_token if lease is not None else None
            try:
                failed = self._fail_execution(execution, "TIMEOUT", message, lease_token=token)
            except LeaseLost:
                failed = self._fail_execution(execution, "TIMEOUT", message, lease_token=None)
            if failed.status != "failed":
                return failed
            self._apply_task_failure(
                task,
                error_code="TIMEOUT",
                error_message=message,
                execution=failed,
                lease_token=token,
                result=None,
                orphan=False,
                immediate_requeue=False,
            )
            self._release_active_lease(task.id)
            return failed

    def reconcile_execution(self, execution_id) -> Execution:
        """对单个 Execution 做状态对账（查询 runtime 实际状态并落到本地）。"""
        with self._unit_of_work():
            execution = self.executions.get_execution(execution_id)
            if execution.status in EXECUTION_FINAL_STATUSES:
                return execution
            task = tasks_repo.get(self.conn, execution.task_id)
            if task is None:
                return execution
            lease = self.leases.get_active_lease(task.id)
            token = lease.lease_token if lease is not None else None
            if (
                not self._has_runtime_execution_id(execution)
                and execution.status == "created"
                and token is None
            ):
                # 尚未提交的 Execution 需要租约才能重新发起（CFAP-03 §4.5）
                acquired = self.claim_task(task.id)
                if acquired is None:
                    return execution
                token = acquired.lease_token
            result = DispatchResult()
            return self._reconcile_single_execution(task, execution, token, result, orphan=True)

    def dispatch_once(self) -> DispatchResult:
        """跑一轮调度（严格按任务书 §3.2 的顺序）。"""
        previous_memo = self._round_memo
        self._round_memo = {}
        try:
            with self._unit_of_work():
                result = DispatchResult()
                # 1. 过期租约回收（只改租约状态）
                self.leases.expire_stale()
                # 2. 对账：dispatching / running 任务
                for task in tasks_repo.list_by_statuses(self.conn, _CONCURRENCY_TASK_STATUSES):
                    self._reconcile_task(task, result)
                # 3. 认领可运行任务（先推进到期的 retry_waiting -> queued）
                self._promote_retry_waiting()
                self._claim_queued(result)
                # 4. 超时扫描
                self._scan_timeouts(result)
                return result
        finally:
            self._round_memo = previous_memo

    def start(self) -> None:
        """常驻循环入口：每轮 dispatch_once 后 sleep poll_interval_s。

        `stop()` 或 SIGTERM/SIGINT 会打断等待并在当前轮做完后优雅退出。
        """
        self._stop_event.clear()
        previous_handlers: dict[int, Any] = {}
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    previous_handlers[sig] = signal.getsignal(sig)
                    signal.signal(sig, self._handle_signal)
                except (ValueError, OSError):
                    previous_handlers.pop(sig, None)
        self._running = True
        try:
            while not self._stop_event.is_set():
                try:
                    self.dispatch_once()
                except Exception:  # noqa: BLE001 - 常驻进程不能因单轮异常退出
                    traceback.print_exc()
                if self._stop_event.wait(self.config.poll_interval_s):
                    break
        finally:
            self._running = False
            for sig, handler in previous_handlers.items():
                try:
                    signal.signal(sig, handler)
                except (ValueError, OSError):
                    pass

    def stop(self) -> None:
        """请求优雅退出（当前轮做完后返回）。"""
        self._stop_event.set()

    def _handle_signal(self, signum, frame) -> None:
        self._stop_event.set()

    # ------------------------------------------------------------------ 内部：基础查询
    @staticmethod
    def _has_runtime_execution_id(execution: Execution) -> bool:
        """Execution 是否已绑定 runtime_execution_id（None 与空串都视为未提交）。"""
        return bool(execution.runtime_execution_id)

    def _memo_get(self, kind: str, key, factory):
        """每轮调度内按 (kind, key) 缓存查询结果，避免热循环 N+1。"""
        memo = self._round_memo
        if memo is None:
            return factory()
        cache_key = (kind, key)
        if cache_key in memo:
            return memo[cache_key]
        value = factory()
        memo[cache_key] = value
        return value

    def _timeout_seconds_for(self, task: Task) -> int | None:
        def resolve() -> int | None:
            if task.timeout_seconds is not None:
                return task.timeout_seconds
            if task.executor_id is not None:
                executor_id = task.executor_id
                executor = self._memo_get(
                    "executor",
                    executor_id,
                    lambda: tasks_repo.get_executor(self.conn, executor_id),
                )
                if executor is not None and executor.timeout_seconds is not None:
                    return executor.timeout_seconds
            return None

        return self._memo_get("task_timeout", task.id, resolve)

    def _memo_agent(self, agent_id):
        """轮内缓存的 Agent 查询（供并发统计与 ModelRouter 共用，避免重复查库）。"""
        return self._memo_get(
            "agent", agent_id, lambda: tasks_repo.get_agent(self.conn, agent_id)
        )

    def _effective_model_id(self, task: Task):
        # 与 ModelRouter.select_model 同序：execution_config["model_id"] 先于 task.model_id
        exec_cfg = task.execution_config or {}
        exec_model_raw = (
            exec_cfg.get("model_id") if isinstance(exec_cfg, Mapping) else None
        )
        if isinstance(exec_model_raw, str) and not exec_model_raw.strip():
            exec_model_raw = None
        if exec_model_raw is not None:
            try:
                return as_uuid(exec_model_raw, "model_id")
            except ValidationError:
                # 非法值不早退：继续走 agent 默认模型，避免 per-model 计数缺失
                pass
        elif task.model_id is not None:
            return task.model_id
        if task.agent_id is not None:
            agent = self._memo_agent(task.agent_id)
            return agent.default_model_id if agent is not None else None
        return None

    def _release_active_lease(self, task_id) -> TaskLease | None:
        """释放该 Task 当前 active 租约（系统收尾用，不限 owner）。"""
        lease = leases_repo.get_active_for_task(self.conn, task_id)
        if lease is None:
            return None
        try:
            return self.leases.release(task_id, lease.lease_token)
        except LeaseLost:
            return None

    # ------------------------------------------------------------------ 内部：状态转换
    def _transition_task(
        self,
        task_id,
        to_status: str,
        *,
        lease_token,
        event_type: str = "status_changed",
        event_data: Mapping[str, Any] | None = None,
    ) -> Task:
        kwargs: dict[str, Any] = {
            "actor": self.owner_id,
            "event_type": event_type,
            "event_data": event_data,
        }
        if lease_token is not None:
            kwargs["lease_token"] = lease_token
        return self.tasks.transition_task(task_id, to_status, **kwargs)

    def _safe_transition_task(
        self,
        task_id,
        to_status: str,
        *,
        lease_token,
        event_type: str = "status_changed",
        event_data: Mapping[str, Any] | None = None,
    ) -> Task | None:
        """受保护的状态转换：租约失效时尝试重新认领一次；非法转换返回 None。"""
        for _ in range(2):
            try:
                return self._transition_task(
                    task_id,
                    to_status,
                    lease_token=lease_token,
                    event_type=event_type,
                    event_data=event_data,
                )
            except LeaseLost:
                fresh = self.claim_task(task_id)
                if fresh is None:
                    return None
                lease_token = fresh.lease_token
            except InvalidTransition:
                return None
        return None

    def _force_execution_to_running(
        self, execution: Execution, lease_token=None, runtime_execution_id: str | None = None
    ) -> Execution:
        """把非终态 Execution 逐级推进到 running（满足状态机路径）。

        `runtime_execution_id` 给定时，在缺失绑定的一步顺带写入（避免只改状态
        却没记录 runtime id，后续对账误判 RUNTIME_ID_MISSING）。
        """
        current = execution
        attach = (
            runtime_execution_id
            if runtime_execution_id and not current.runtime_execution_id
            else None
        )
        if current.status == "created":
            current = self.executions.update_execution_status(
                current.id,
                "submitted",
                runtime_execution_id=runtime_execution_id,
                lease_token=lease_token,
                actor=self.owner_id,
            )
        if current.status == "submitted":
            current = self.executions.update_execution_status(
                current.id,
                "running",
                runtime_execution_id=attach,
                lease_token=lease_token,
                actor=self.owner_id,
            )
        if current.status == "waiting":
            current = self.executions.update_execution_status(
                current.id,
                "running",
                runtime_execution_id=attach,
                lease_token=lease_token,
                actor=self.owner_id,
            )
        if current.status == "interrupted":
            current = self.executions.update_execution_status(
                current.id,
                "recovery_pending",
                runtime_execution_id=attach,
                lease_token=lease_token,
                actor=self.owner_id,
            )
        if current.status == "recovery_pending":
            current = self.executions.update_execution_status(
                current.id,
                "running",
                runtime_execution_id=attach,
                lease_token=lease_token,
                actor=self.owner_id,
            )
        return current

    def _complete_execution(self, execution: Execution, output, lease_token=None) -> Execution:
        if execution.status in EXECUTION_FINAL_STATUSES:
            return execution
        if execution.status != "running":
            execution = self._force_execution_to_running(execution, lease_token=lease_token)
        if execution.status != "running":
            return execution
        completed = self.executions.record_execution_result(
            execution.id,
            output,
            status="completed",
            lease_token=lease_token,
            actor=self.owner_id,
        )
        logger.info(
            "执行完成: task_id=%s execution_id=%s",
            execution.task_id,
            execution.id,
        )
        return completed

    def _fail_execution(
        self,
        execution: Execution,
        error_code: str,
        error_message: str | None,
        *,
        lease_token=None,
    ) -> Execution:
        if execution.status in EXECUTION_FINAL_STATUSES:
            return execution
        if execution.status == "cancelling":
            # 状态机中 cancelling 只能 -> cancelled，不能直接 failed
            return execution
        if execution.status != "running":
            execution = self._force_execution_to_running(execution, lease_token=lease_token)
        if execution.status != "running":
            return execution
        message = str(error_message)[:2000] if error_message is not None else None
        failed = self.executions.record_execution_error(
            execution.id,
            error_code[:64],
            message,
            status="failed",
            lease_token=lease_token,
            actor=self.owner_id,
        )
        logger.warning(
            "执行失败: task_id=%s execution_id=%s error_code=%s",
            execution.task_id,
            execution.id,
            error_code[:64],
        )
        return failed

    # ------------------------------------------------------------------ 内部：结束 / 失败处理
    def _finish_task_completed(
        self,
        task: Task,
        execution: Execution,
        lease_token,
        result: DispatchResult | None,
        *,
        orphan: bool,
    ) -> Task | None:
        fresh = tasks_repo.get(self.conn, task.id)
        if fresh is None:
            return None
        if fresh.status in TASK_TERMINAL_STATUSES or fresh.status in {
            "completed",
            "awaiting_approval",
        }:
            if fresh.status == "awaiting_approval" and _needs_post_execution_approval(
                fresh
            ):
                # 恢复路径：任务已在 awaiting_approval，幂等补齐验收审批记录
                self._request_final_acceptance_approval(fresh, execution)
            return fresh
        if fresh.status == "dispatching":
            stepped = self._safe_transition_task(
                fresh.id,
                "running",
                lease_token=lease_token,
                event_type="execution_started",
                event_data={"execution_id": str(execution.id)},
            )
            if stepped is None:
                return None
            fresh = stepped
        if fresh.status != "running":
            return fresh
        completed = self._safe_transition_task(
            fresh.id,
            "completed",
            lease_token=lease_token,
            event_type="execution_completed",
            event_data={
                "execution_id": str(execution.id),
                "runtime_execution_id": execution.runtime_execution_id,
            },
        )
        if completed is None:
            return None
        if _needs_post_execution_approval(completed):
            awaiting = self._safe_transition_task(
                completed.id,
                "awaiting_approval",
                lease_token=lease_token,
                event_type="awaiting_approval",
                event_data={"reason": "final_acceptance"},
            )
            if awaiting is not None:
                completed = awaiting
                self._request_final_acceptance_approval(completed, execution)
        if result is not None:
            result.completed.append(completed.id)
            if orphan and completed.id not in result.reconciled:
                result.reconciled.append(completed.id)
        self._release_active_lease(completed.id)
        return completed

    def _request_final_acceptance_approval(
        self, task: Task, execution: Execution | None = None
    ) -> None:
        """最终验收：进入 awaiting_approval 时幂等创建 final_acceptance 审批记录。"""
        try:
            self.approvals.create_approval(
                task.id,
                "final_acceptance",
                execution_id=execution.id if execution is not None else None,
                requested_by=self.owner_id,
            )
        except Exception:
            logger.warning(
                "创建最终验收审批记录失败（不影响任务完成流程）: task_id=%s",
                task.id,
                exc_info=True,
            )

    def _apply_task_failure(
        self,
        task: Task,
        *,
        error_code: str,
        error_message: str | None,
        execution: Execution | None,
        lease_token,
        result: DispatchResult | None,
        orphan: bool,
        immediate_requeue: bool = False,
    ) -> Task | None:
        fresh = tasks_repo.get(self.conn, task.id)
        if fresh is None:
            return None
        if fresh.status not in _CONCURRENCY_TASK_STATUSES:
            return fresh
        target = "retry_waiting" if fresh.retry_count < fresh.max_retries else "failed"
        event_data: dict[str, Any] = {
            "error_code": error_code,
            "error_message": error_message,
            "execution_id": str(execution.id) if execution is not None else None,
            "retry_count": fresh.retry_count,
            "max_retries": fresh.max_retries,
            "will_retry": target == "retry_waiting",
        }
        if target == "retry_waiting" and immediate_requeue:
            event_data["immediate_requeue"] = True
            event_data["backoff_seconds"] = 0
        updated = self._safe_transition_task(
            fresh.id,
            target,
            lease_token=lease_token,
            event_type="execution_failed",
            event_data=event_data,
        )
        if updated is None:
            return None
        if result is not None:
            result.failed.append(updated.id)
            if orphan and updated.id not in result.reconciled:
                result.reconciled.append(updated.id)
        self._release_active_lease(updated.id)
        return updated

    # ------------------------------------------------------------------ 内部：runtime 对账
    def _query_runtime(self, execution: Execution):
        if not self._has_runtime_execution_id(execution):
            return None
        try:
            response = self.adapter.get_execution(execution.runtime_execution_id)
        except Exception:  # noqa: BLE001 - adapter 暂时不可用时保留状态等待下次对账
            return _RUNTIME_UNAVAILABLE
        if not isinstance(response, Mapping):
            return {
                "status": "unknown",
                "output": None,
                "error": f"invalid adapter.get_execution response: {response!r}",
                "error_code": "RUNTIME_INVALID_RESPONSE",
            }
        return response

    def _reconcile_single_execution(
        self,
        task: Task,
        execution: Execution,
        lease_token,
        result: DispatchResult,
        *,
        orphan: bool,
    ) -> Execution:
        if execution.status in EXECUTION_FINAL_STATUSES:
            return execution
        if not self._has_runtime_execution_id(execution):
            if execution.status == "created":
                if self.config.dry_run:
                    return execution
                # 先按幂等键/execution_id 查 runtime 是否已经有这次执行（「已接受但
                # 响应丢失」/ 提交后崩溃对账）：找到就接管，不重复提交。
                found = self._lookup_runtime_execution(task, execution, lease_token, result)
                if found is _RUNTIME_UNAVAILABLE:
                    # runtime 不可达：保留 created 等待下一轮对账，不盲目失败重试
                    self._maybe_timeout(task, execution, result)
                    return self.executions.get_execution(execution.id)
                if found is not None:
                    if orphan and task.id not in result.reconciled:
                        result.reconciled.append(task.id)
                    return found
                # 确认未提交：复用该 Execution 重新发起（不新建）
                started = self._start_execution(task, execution, lease_token, result)
                if started is not None and orphan and task.id not in result.reconciled:
                    result.reconciled.append(task.id)
                return started if started is not None else self.executions.get_execution(
                    execution.id
                )
            updated = self._fail_execution(
                execution,
                "RUNTIME_ID_MISSING",
                "execution is submitted/running but has no runtime_execution_id",
                lease_token=lease_token,
            )
            if updated.status == "failed":
                self._apply_task_failure(
                    task,
                    error_code="RUNTIME_ID_MISSING",
                    error_message="execution has no runtime_execution_id",
                    execution=updated,
                    lease_token=lease_token,
                    result=result,
                    orphan=orphan,
                )
            return updated

        # Session 状态对账：execution 已绑定 runtime_execution_id 时，幂等补齐
        # agent_sessions 映射（进程崩溃/映射写入失败后的自愈，CFAP-02 §3.4）
        self._record_agent_session(task, execution, execution.runtime_execution_id)
        runtime = self._query_runtime(execution)
        if runtime is _RUNTIME_UNAVAILABLE:
            self._maybe_timeout(task, execution, result)
            return self.executions.get_execution(execution.id)
        try:
            return self._apply_runtime_result(
                task, execution, runtime, lease_token, result, orphan=orphan
            )
        except LeaseLost:
            # 租约在对账期间失效：以系统对账身份完成状态落盘（避免重复执行）
            return self._apply_runtime_result(
                task, execution, runtime, None, result, orphan=orphan
            )

    def _apply_runtime_result(
        self,
        task: Task,
        execution: Execution,
        runtime: Mapping[str, Any],
        lease_token,
        result: DispatchResult,
        *,
        orphan: bool,
    ) -> Execution:
        status = str(runtime.get("status") or "").strip().lower()
        output = runtime.get("output")
        error_message = runtime.get("error")
        error_code = runtime.get("error_code")

        if status == "completed":
            updated = self._complete_execution(execution, output, lease_token=lease_token)
            if updated.status == "completed":
                self._finish_task_completed(
                    task, updated, lease_token, result, orphan=orphan
                )
            return updated

        if status in {"failed", "error", "cancelled", "canceled", "timed_out", "timeout"}:
            code = error_code or (
                "RUNTIME_CANCELLED" if status in {"cancelled", "canceled"} else "RUNTIME_FAILED"
            )
            message = error_message or f"runtime execution {status}"
            updated = self._fail_execution(
                execution, str(code), str(message), lease_token=lease_token
            )
            if updated.status == "failed":
                self._apply_task_failure(
                    task,
                    error_code=str(code)[:64],
                    error_message=str(message),
                    execution=updated,
                    lease_token=lease_token,
                    result=result,
                    orphan=orphan,
                )
            return updated

        if status in {"running", "submitted", "pending", "queued", "starting", "waiting"}:
            updated = execution
            if updated.status != "running":
                updated = self._force_execution_to_running(updated, lease_token=lease_token)
            fresh = tasks_repo.get(self.conn, task.id)
            if fresh is not None and fresh.status == "dispatching":
                self._safe_transition_task(
                    fresh.id,
                    "running",
                    lease_token=lease_token,
                    event_type="execution_started",
                    event_data={
                        "execution_id": str(updated.id),
                        "runtime_execution_id": updated.runtime_execution_id,
                    },
                )
            if orphan and task.id not in result.reconciled:
                result.reconciled.append(task.id)
            self._maybe_timeout(task, updated, result)
            return updated

        message = f"unknown runtime execution status: {status or 'empty'}"
        updated = self._fail_execution(
            execution, "RUNTIME_UNKNOWN", message, lease_token=lease_token
        )
        if updated.status == "failed":
            self._apply_task_failure(
                task,
                error_code="RUNTIME_UNKNOWN",
                error_message=message,
                execution=updated,
                lease_token=lease_token,
                result=result,
                orphan=orphan,
            )
        return updated

    # ------------------------------------------------------------------ 内部：reconcile 步骤
    def _reconcile_task(self, task: Task, result: DispatchResult) -> None:
        lease = self.leases.get_active_lease(task.id)
        if lease is not None:
            if lease.owner_id != self.owner_id:
                return  # 其它活跃 Dispatcher 持有租约，交给它
            renewed = self.renew_lease(task.id)
            token = renewed.lease_token if renewed is not None else lease.lease_token
            self._reconcile_owned_task(task, token, result, orphan=False)
            return
        # 租约过期/丢失：先接管新租约，再按 Execution 实际状态对账（CFAP-03 §4.5）
        acquired = self.claim_task(task.id)
        if acquired is None:
            return
        self._reconcile_owned_task(task, acquired.lease_token, result, orphan=True)

    def _reconcile_owned_task(
        self,
        task: Task,
        lease_token,
        result: DispatchResult,
        *,
        orphan: bool,
    ) -> None:
        executions = executions_repo.list_by_task(self.conn, task.id)
        active = [e for e in executions if e.status not in EXECUTION_FINAL_STATUSES]
        if active:
            execution = max(active, key=lambda e: e.execution_no)
            self._reconcile_single_execution(
                task, execution, lease_token, result, orphan=orphan
            )
            return
        if executions:
            latest = max(executions, key=lambda e: e.execution_no)
            if latest.status == "completed":
                self._finish_task_completed(
                    task, latest, lease_token, result, orphan=orphan
                )
                return
            if latest.status in {"failed", "cancelled"}:
                self._apply_task_failure(
                    task,
                    error_code=latest.error_code or "EXECUTION_FAILED",
                    error_message=latest.error_message
                    or f"latest execution status is {latest.status}",
                    execution=latest,
                    lease_token=lease_token,
                    result=result,
                    orphan=orphan,
                )
                return
        # 没有任何 Execution：租约丢失发生在提交前，任务回到可认领（dispatching/running
        # -> retry_waiting -> queued；该路径不消耗重试次数，也不做退避等待）
        self._apply_task_failure(
            task,
            error_code="LEASE_LOST_NO_EXECUTION",
            error_message="task has no execution after lease loss",
            execution=None,
            lease_token=lease_token,
            result=result,
            orphan=orphan,
            immediate_requeue=True,
        )

    # ------------------------------------------------------------------ 内部：重试退避
    def _promote_retry_waiting(self) -> None:
        now = utcnow()
        for task in tasks_repo.list_by_statuses(self.conn, ("retry_waiting",)):
            last_event = events_repo.get_last_task_event(
                self.conn, task.id, to_status="retry_waiting"
            )
            last_at = None
            if last_event is not None:
                last_at = last_event.created_at
            if last_at is None:
                last_at = task.updated_at or task.created_at
            if last_at is None:
                continue
            event_data = (last_event.event_data or {}) if last_event is not None else {}
            if event_data.get("immediate_requeue"):
                delay = 0.0
            else:
                delay = self.config.backoff_seconds(task.retry_count)
            if now < last_at + timedelta(seconds=delay):
                continue
            self._safe_transition_task(
                task.id,
                "queued",
                lease_token=None,
                event_type="retry_ready",
                event_data={
                    "retry_count": task.retry_count,
                    "backoff_seconds": delay,
                    "last_retry_waiting_at": last_at.isoformat(),
                },
            )

    # ------------------------------------------------------------------ 内部：预算门禁
    @contextlib.contextmanager
    def _budget_cycle(self):
        """一轮调度内复用预算聚合快照（M-12/M-21），避免 per-task 重复全表聚合。"""
        cycle = getattr(self.budget_guard, "cycle", None)
        if callable(cycle):
            with cycle():
                yield
        else:
            yield

    def _check_budget(self, task: Task) -> dict:
        """认领前预算检查（任务 + 全局 + 模型）；异常时 fail-closed 阻断认领。"""
        try:
            return self.budget_guard.check_all(task)
        except Exception:
            logger.exception("预算门禁检查异常，跳过认领: task_id=%s", task.id)
            return {
                "allowed": False,
                "denied_dimensions": ["error"],
                "checks": {},
                "task_id": str(task.id),
            }

    def _record_budget_blocked(self, task: Task, check: Mapping[str, Any]) -> None:
        reason = ",".join(check.get("denied_dimensions") or []) or "budget_exceeded"
        denied_checks = {}
        for name, result in (check.get("checks") or {}).items():
            if isinstance(result, Mapping) and not result.get("allowed"):
                denied_checks[name] = {
                    key: result.get(key)
                    for key in ("limit", "spent", "reserved", "remaining", "message")
                }
        logger.warning(
            "预算门禁阻断认领: task_id=%s reason=%s", task.id, reason
        )
        try:
            # M-13：按 event_type 精确判重，避免中间插入其它事件后重复写 block 行。
            last = events_repo.get_last_task_event(
                self.conn, task.id, event_type="budget_blocked"
            )
            if last is not None:
                return
            events_repo.append_task_event(
                self.conn,
                task.id,
                "budget_blocked",
                from_status=None,
                to_status=None,
                event_data={
                    "reason": reason,
                    "denied_dimensions": list(check.get("denied_dimensions") or []),
                    "denied_checks": denied_checks,
                    "task_status": task.status,
                },
                actor=self.owner_id,
            )
        except Exception:
            logger.warning(
                "写入 budget_blocked 事件失败: task_id=%s", task.id, exc_info=True
            )

    # ------------------------------------------------------------------ 内部：认领步骤
    def _claim_queued(self, result: DispatchResult) -> None:
        with self._budget_cycle():
            self._claim_queued_impl(result)

    def _claim_queued_impl(self, result: DispatchResult) -> None:
        active_tasks = tasks_repo.list_by_statuses(self.conn, _CONCURRENCY_TASK_STATUSES)
        total = len(active_tasks)
        per_agent: Counter = Counter(t.agent_id for t in active_tasks if t.agent_id is not None)
        per_model: Counter = Counter()
        for t in active_tasks:
            model_id = self._effective_model_id(t)
            if model_id is not None:
                per_model[model_id] += 1

        limit = max(100, self.config.max_concurrency * 10)
        for task in tasks_repo.list_queued(self.conn, limit=limit):
            if total >= self.config.max_concurrency:
                break
            if task.status != "queued":
                continue
            agent_id = task.agent_id
            model_id = self._effective_model_id(task)
            if per_agent[agent_id] >= self.config.max_concurrency_per_agent:
                continue
            if model_id is not None and per_model[model_id] >= self.config.max_concurrency_per_model:
                continue
            budget_check = self._check_budget(task)
            if not budget_check.get("allowed"):
                # 超预算阻断：不认领、不流转状态（queued 状态机不允许直接 -> failed），
                # 记录一次性 budget_blocked 事件供人工/审计处理。
                self._record_budget_blocked(task, budget_check)
                continue

            lease = self.claim_task(task.id)
            if lease is None:
                continue
            token = lease.lease_token

            if self.config.dry_run:
                # dry_run：只认领（拿租约并立即释放），不流转状态、不建 Execution、不启动
                result.claimed.append(task.id)
                self._release_active_lease(task.id)
                total += 1
                per_agent[agent_id] += 1
                if model_id is not None:
                    per_model[model_id] += 1
                continue

            try:
                dispatched = self.tasks.transition_task(
                    task.id,
                    "dispatching",
                    lease_token=token,
                    require_lease=True,
                    actor=self.owner_id,
                    event_type="dispatched",
                    # lease_token 是授权凭证，不写入 append-only 的 task_events；
                    # 仅记录非授权来源信息（owner / 租约行 id）。
                    event_data={"owner_id": self.owner_id, "lease_id": str(lease.id)},
                )
            except (LeaseLost, InvalidTransition):
                self._release_active_lease(task.id)
                continue
            result.claimed.append(task.id)
            total += 1
            per_agent[agent_id] += 1
            if model_id is not None:
                per_model[model_id] += 1
            logger.info(
                "认领任务: task_id=%s task_code=%s owner_id=%s lease_id=%s",
                task.id,
                task.task_code,
                self.owner_id,
                lease.id,
            )

            executions = executions_repo.list_by_task(self.conn, task.id)
            active = [e for e in executions if e.status not in EXECUTION_FINAL_STATUSES]
            if active:
                # 防重复执行：已有非终态 Execution → 接管，不新建
                execution = max(active, key=lambda e: e.execution_no)
                self._reconcile_single_execution(
                    dispatched, execution, token, result, orphan=False
                )
                continue

            retry_of = max(executions, key=lambda e: e.execution_no).id if executions else None
            routing_result = None
            routed_model_id = None
            override_model_id = None
            try:
                if dispatched.model_id is None:
                    # 任务未指定模型：由 ModelRouter 按 CFAP-03 §7 路由规则选模型；
                    # 失败（无可用模型等）抛 ValidationError/NotFoundError 走既有失败路径。
                    routing_result = self.model_router.select_model(dispatched)
                    routed_model_id = as_uuid(routing_result["model_id"], "model_id")
                    # M-19：实际执行在 routed_model_id 上，同步修正 per-model 并发计数
                    if routed_model_id != model_id:
                        if model_id is not None:
                            per_model[model_id] -= 1
                            if per_model[model_id] <= 0:
                                per_model.pop(model_id, None)
                        per_model[routed_model_id] += 1
                        model_id = routed_model_id
                    agent_default = None
                    if dispatched.agent_id is not None:
                        agent = self._memo_agent(dispatched.agent_id)
                        agent_default = agent.default_model_id if agent else None
                    would_resolve = (
                        dispatched.model_id
                        if dispatched.model_id is not None
                        else agent_default
                    )
                    if routed_model_id != would_resolve:
                        override_model_id = routed_model_id
                execution = self.executions.create_execution(
                    dispatched.id,
                    retry_of=retry_of,
                    actor=self.owner_id,
                    model_id=override_model_id,
                    model_routing=routing_result,
                )
            except (
                ValidationError,
                InvalidTransition,
                IdempotencyConflict,
                NotFoundError,
            ) as exc:
                self._apply_task_failure(
                    dispatched,
                    error_code="EXECUTION_CREATE_FAILED",
                    error_message=str(exc),
                    execution=None,
                    lease_token=token,
                    result=result,
                    orphan=False,
                )
                continue
            if routed_model_id is not None and dispatched.model_id != routed_model_id:
                # 把路由结果固化到 Task，后续重试/对账不再重复路由（model_switched 已留痕）
                updated = tasks_repo.update_fields(
                    self.conn,
                    dispatched.id,
                    {"model_id": routed_model_id, "updated_at": utcnow()},
                )
                if updated is not None:
                    dispatched = updated
            if execution.status == "created":
                self._start_execution(dispatched, execution, token, result)
            else:
                self._reconcile_single_execution(
                    dispatched, execution, token, result, orphan=False
                )

    def _record_agent_session(
        self, task: Task, execution: Execution, runtime_execution_id: str
    ) -> None:
        """写入 agent_sessions 映射（CFAP-02 §3.4）。

        P2 起 OpenMA 的 `runtime_execution_id` 就是 OpenMA session id；映射是辅助
        记录，写失败不覆盖「runtime 已启动」这一事实（runtime_execution_id 已在
        executions 表落库，下一轮对账/重试不依赖它）。

        H-6：写入包在 savepoint（`db.transaction`）里，DB 层失败只回滚这条语句，
        不会把整轮隐式事务打成 aborted（否则后续 transition_task 会抛
        InFailedSqlTransaction 并回滚 `submitted -> running`）。失败改为 logger 告警，
        不再静默 pass。
        """
        try:
            with db.transaction(self.conn):
                agent_sessions_repo.insert_agent_session(
                    self.conn,
                    task_id=task.id,
                    execution_id=execution.id,
                    agent_id=execution.agent_id,
                    runtime_session_id=runtime_execution_id,
                    session_status="active",
                    session_type=execution.runtime_type,
                )
        except Exception:  # 映射失败不影响调度主链路
            logger.warning(
                "写入 agent_sessions 映射失败（已回滚 savepoint，不影响调度主链路）: "
                "task_id=%s execution_id=%s runtime_execution_id=%s",
                task.id,
                execution.id,
                runtime_execution_id,
                exc_info=True,
            )

    def _build_start_request(self, task: Task, execution: Execution) -> dict:
        return {
            "task_id": str(task.id),
            "task_code": task.task_code,
            "execution_id": str(execution.id),
            "execution_code": execution.execution_code,
            "execution_no": execution.execution_no,
            "idempotency_key": execution.idempotency_key,
            "runtime_type": execution.runtime_type,
            # 已落库的 runtime 绑定（P2：OpenMA 用 session id 作 runtime_execution_id；
            # 重试/对账时 Adapter 可据此直接复用已有 session，不再新建）
            "runtime_execution_id": execution.runtime_execution_id,
            "runtime_session_id": execution.runtime_execution_id,
            "agent_id": str(execution.agent_id) if execution.agent_id else None,
            "model_id": str(execution.model_id) if execution.model_id else None,
            "executor_id": str(execution.executor_id) if execution.executor_id else None,
            "title": task.title,
            "description": task.description,
            "task_type": task.task_type,
            "timeout_seconds": self._timeout_seconds_for(task),
            "execution_config": task.execution_config or {},
            "metadata": task.metadata or {},
            "input_snapshot": execution.input_snapshot or {},
        }

    def _persist_runtime_submission(
        self, execution: Execution, runtime_execution_id: str, lease_token
    ) -> Execution:
        """状态感知地记录 runtime_execution_id 并推进 Execution 到 running。

        LeaseLost 可能来自第一次 created -> submitted，也可能来自第二次
        submitted -> running（第一次已落库）。每一步都重新读取当前状态，
        回退路径不重复请求已完成的转换，避免 InvalidTransition 中止整轮。
        standalone 运行时在写入 runtime_execution_id 后立即提交，防止后续
        失败回滚丢掉绑定而导致下一轮重复提交（CFAP-03 §4.5）。
        """
        current = executions_repo.get(self.conn, execution.id)
        if current is None:
            return execution
        if current.status in EXECUTION_FINAL_STATUSES:
            return current
        if current.status == "created":
            current = self.executions.update_execution_status(
                current.id,
                "submitted",
                runtime_execution_id=runtime_execution_id,
                lease_token=lease_token,
                actor=self.owner_id,
            )
            # runtime 已经启动：先把 runtime_execution_id 固化到数据库
            self._commit_if_standalone()
        if current.status == "submitted":
            extra_runtime_id = (
                runtime_execution_id
                if current.runtime_execution_id != runtime_execution_id
                else None
            )
            current = self.executions.update_execution_status(
                current.id,
                "running",
                runtime_execution_id=extra_runtime_id,
                lease_token=lease_token,
                actor=self.owner_id,
            )
        elif current.status not in EXECUTION_FINAL_STATUSES and current.status != "running":
            current = self._force_execution_to_running(
                current,
                lease_token=lease_token,
                runtime_execution_id=(
                    runtime_execution_id
                    if current.runtime_execution_id != runtime_execution_id
                    else None
                ),
            )
        return current

    def _lookup_runtime_execution(
        self,
        task: Task,
        execution: Execution,
        lease_token,
        result: DispatchResult,
    ) -> Execution | None | object:
        """按幂等键 / execution_id 查 runtime 是否已有这次执行。

        返回：
        - 找到：接管成功的 Execution（写入 runtime_execution_id / 推进状态）
        - 确认不存在：None（adapter 明确返回 None 或空 mapping）
        - 无法确认（adapter 查询失败 / 返回非空但缺少 runtime id 的 mapping /
          非法结构）：`_RUNTIME_UNAVAILABLE`

        M-5：只有空 mapping 才算「不存在」；非空但缺 runtime_execution_id /
        runtime_session_id 视为不可确认，避免调用方误以为未提交而再次提交。
        """
        request = self._build_start_request(task, execution)
        lookup = getattr(self.adapter, "find_execution", None)
        if lookup is None:
            return None
        try:
            response = lookup(request)
        except Exception:  # noqa: BLE001 - 查询失败视为无法确认，保留可对账状态
            return _RUNTIME_UNAVAILABLE
        if response is None:
            return None
        if not isinstance(response, Mapping):
            return _RUNTIME_UNAVAILABLE
        if len(response) == 0:
            return None
        runtime_execution_id = response.get("runtime_execution_id")
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id:
            runtime_execution_id = response.get("runtime_session_id")
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id:
            return _RUNTIME_UNAVAILABLE
        return self._finish_started_execution(
            task, execution, runtime_execution_id, lease_token, result
        )

    def _finish_started_execution(
        self,
        task: Task,
        execution: Execution,
        runtime_execution_id: str,
        lease_token,
        result: DispatchResult,
    ) -> Execution:
        """runtime 已确认启动后的统一收尾：落 runtime id / 写映射 / 推进 Task。"""
        try:
            running = self._persist_runtime_submission(
                execution, runtime_execution_id, lease_token
            )
        except LeaseLost:
            # runtime 已启动但租约失效：改用系统身份按当前状态补写，
            # 不重复请求已完成的转换（避免 InvalidTransition / 重复提交）
            try:
                running = self._persist_runtime_submission(
                    execution, runtime_execution_id, None
                )
            except (InvalidTransition, LeaseLost):
                running = executions_repo.get(self.conn, execution.id) or execution

        # CFAP-02 §3.4：记 Execution -> Runtime Session 映射（P2）；失败不影响已启动的执行
        self._record_agent_session(task, execution, runtime_execution_id)

        try:
            self.tasks.transition_task(
                task.id,
                "running",
                lease_token=lease_token,
                require_lease=lease_token is not None,
                actor=self.owner_id,
                event_type="execution_started",
                event_data={
                    "execution_id": str(running.id),
                    "runtime_execution_id": runtime_execution_id,
                },
            )
        except (LeaseLost, InvalidTransition):
            # 任务状态由后续对账修正（Execution 已有 runtime_execution_id，不会重复提交）
            pass
        logger.info(
            "启动执行: task_id=%s task_code=%s execution_id=%s runtime_execution_id=%s",
            task.id,
            task.task_code,
            running.id,
            runtime_execution_id,
        )
        result.started.append(task.id)
        return running

    def _start_execution(
        self,
        task: Task,
        execution: Execution,
        lease_token,
        result: DispatchResult,
    ) -> Execution | None:
        if self.config.dry_run:
            return execution
        request = self._build_start_request(task, execution)
        try:
            response = self.adapter.start_execution(request)
        except Exception as exc:  # noqa: BLE001 - 提交失败先对账，再按失败重试路径处理
            message = str(exc) or exc.__class__.__name__
            # 「OpenMA 已接受但响应丢失」：异常不代表 runtime 一定没创建执行。
            # 先按幂等键/execution_id 对账；找到就接管，查询失败就保持可对账状态，
            # 不盲目把 Execution 落 failed（否则下一轮会新建第二个 Execution）。
            found = self._lookup_runtime_execution(task, execution, lease_token, result)
            if found is _RUNTIME_UNAVAILABLE:
                logger.warning(
                    "start_execution 异常且 runtime 对账不可用，保留可对账状态: "
                    "execution_id=%s error=%s",
                    execution.id,
                    message,
                )
                self._maybe_timeout(task, execution, result)
                return self.executions.get_execution(execution.id)
            if found is not None:
                return found
            failed = self._fail_execution(
                execution, "START_FAILED", message, lease_token=lease_token
            )
            self._apply_task_failure(
                task,
                error_code="START_FAILED",
                error_message=message,
                execution=failed,
                lease_token=lease_token,
                result=result,
                orphan=False,
            )
            return failed

        runtime_execution_id = (
            response.get("runtime_execution_id") if isinstance(response, Mapping) else None
        )
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id:
            message = f"adapter.start_execution 返回无效结果: {response!r}"
            failed = self._fail_execution(
                execution, "START_RESPONSE_INVALID", message, lease_token=lease_token
            )
            self._apply_task_failure(
                task,
                error_code="START_RESPONSE_INVALID",
                error_message=message,
                execution=failed,
                lease_token=lease_token,
                result=result,
                orphan=False,
            )
            return failed

        return self._finish_started_execution(
            task, execution, runtime_execution_id, lease_token, result
        )

    # ------------------------------------------------------------------ 内部：超时步骤
    def _maybe_timeout(
        self, task: Task, execution: Execution, result: DispatchResult
    ) -> bool:
        if execution.status in EXECUTION_FINAL_STATUSES:
            return False
        timeout_s = self._timeout_seconds_for(task)
        if timeout_s is None:
            return False
        started_at = execution.started_at
        if started_at is None:
            # M-6：尚未进入 running 的 Execution（如 created 等待提交对账）没有
            # started_at，用 execution.created_at / task.started_at / task.created_at
            # 中最早非空时间作为任务级 deadline 起点，避免 runtime 不可达时永久卡住
            # 并持续占用并发槽。
            candidates = [
                value
                for value in (
                    execution.created_at,
                    task.started_at,
                    task.created_at,
                )
                if value is not None
            ]
            if not candidates:
                return False
            started_at = min(candidates)
        if started_at is None:
            return False
        deadline = started_at + timedelta(seconds=timeout_s)
        if utcnow() < deadline:
            return False
        before_task = tasks_repo.get(self.conn, task.id)
        updated = self.handle_timeout(execution.id)
        if updated.status != "failed":
            return False
        result.timed_out.append(execution.id)
        if before_task is not None and before_task.status in _CONCURRENCY_TASK_STATUSES:
            after_task = tasks_repo.get(self.conn, task.id)
            if (
                after_task is not None
                and after_task.status in {"retry_waiting", "failed"}
                and after_task.id not in result.failed
            ):
                result.failed.append(after_task.id)
        return True

    def _scan_timeouts(self, result: DispatchResult) -> None:
        # SQL 侧只返回真正到期的候选（started_at 非空且已超过有效超时），
        # 避免每轮拉全量非终态 Execution 再逐条补查。
        for execution in executions_repo.list_timeout_candidates(
            self.conn, NON_TERMINAL_EXECUTION_STATUSES, now=utcnow()
        ):
            if execution.status in EXECUTION_FINAL_STATUSES:
                continue
            if execution.started_at is None:
                continue
            task = tasks_repo.get(self.conn, execution.task_id)
            if task is None:
                continue
            self._maybe_timeout(task, execution, result)


# ---------------------------------------------------------------------------
# CLI 入口：python -m cfap.dispatcher
# ---------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cfap.dispatcher",
        description="CFAP Dispatcher 常驻进程 / 单轮调度 / 健康检查（P1-B，默认 Stub adapter）",
    )
    parser.add_argument("--once", action="store_true", help="运行一轮 dispatch_once 后退出")
    parser.add_argument(
        "--health-check", action="store_true", help="调用 adapter.health_check() 并退出"
    )
    parser.add_argument("--owner-id", default=None, help="Dispatcher 实例标识（默认随机）")
    parser.add_argument(
        "--adapter",
        choices=["stub", "openma"],
        default="stub",
        help="Runtime adapter：stub（内存假执行器，默认）/ openma（真 OpenMA）",
    )
    # OpenMA adapter 参数
    parser.add_argument(
        "--openma-url",
        default=None,
        help="OpenMA base URL（默认取环境变量 CFAP_OPENMA_URL，否则 http://localhost:8787）",
    )
    parser.add_argument(
        "--openma-agent", default=None, help="默认 OpenMA agent id（execution_config.openma_agent 优先）"
    )
    parser.add_argument(
        "--openma-env",
        default=None,
        help="默认 OpenMA environment id（execution_config.environment_id 优先）",
    )
    parser.add_argument("--poll", type=float, default=None, help="轮询间隔秒（默认 1.0）")
    parser.add_argument("--max-concurrency", type=int, default=None, help="全局并发上限（默认 2）")
    parser.add_argument(
        "--max-concurrency-per-agent", type=int, default=None, help="单 Agent 并发上限（默认 1）"
    )
    parser.add_argument(
        "--max-concurrency-per-model", type=int, default=None, help="单 Model 并发上限（默认 2）"
    )
    parser.add_argument("--lease-ttl-ms", type=int, default=None, help="租约 TTL 毫秒（默认 60000）")
    parser.add_argument(
        "--retry-backoff-base", type=float, default=None, help="指数退避基数秒（默认 5.0）"
    )
    parser.add_argument(
        "--retry-backoff-factor", type=float, default=None, help="指数退避因子（默认 2.0）"
    )
    parser.add_argument(
        "--retry-backoff-cap", type=float, default=None, help="指数退避上限秒（默认 300）"
    )
    parser.add_argument(
        "--dry-run", action="store_true", default=False, help="只认领不启动（便于观测）"
    )
    # Stub adapter 行为参数
    parser.add_argument(
        "--stub-auto-complete-after",
        type=float,
        default=None,
        help="Stub：执行启动后经过该秒数自动完成（0=下次查询即完成）",
    )
    parser.add_argument(
        "--stub-pending-forever", action="store_true", help="Stub：执行永不自动完成"
    )
    parser.add_argument(
        "--stub-fail-next", type=int, default=0, help="Stub：接下来 N 次启动直接 failed"
    )
    parser.add_argument(
        "--stub-raise-on-start", action="store_true", help="Stub：start_execution 抛异常"
    )
    return parser


def _build_config(args: argparse.Namespace) -> DispatcherConfig:
    overrides: dict[str, Any] = {}
    if args.poll is not None:
        overrides["poll_interval_s"] = args.poll
    if args.max_concurrency is not None:
        overrides["max_concurrency"] = args.max_concurrency
    if args.max_concurrency_per_agent is not None:
        overrides["max_concurrency_per_agent"] = args.max_concurrency_per_agent
    if args.max_concurrency_per_model is not None:
        overrides["max_concurrency_per_model"] = args.max_concurrency_per_model
    if args.lease_ttl_ms is not None:
        overrides["lease_ttl_ms"] = args.lease_ttl_ms
    if args.retry_backoff_base is not None:
        overrides["retry_backoff_base_s"] = args.retry_backoff_base
    if args.retry_backoff_factor is not None:
        overrides["retry_backoff_factor"] = args.retry_backoff_factor
    if args.retry_backoff_cap is not None:
        overrides["retry_backoff_cap_s"] = args.retry_backoff_cap
    if args.dry_run:
        overrides["dry_run"] = True
    config = DispatcherConfig.from_env()
    return dataclasses.replace(config, **overrides) if overrides else config


def _build_adapter(args: argparse.Namespace) -> RuntimeAdapter:
    """按 `--adapter` 构造 Runtime adapter（默认 stub，保持 P1 行为）。"""
    if getattr(args, "adapter", "stub") == "openma":
        base_url = (
            getattr(args, "openma_url", None)
            or os.environ.get("CFAP_OPENMA_URL")
            or "http://localhost:8787"
        )
        return OpenMAAdapter(
            base_url,
            default_agent_id=getattr(args, "openma_agent", None),
            default_environment_id=getattr(args, "openma_env", None),
        )
    return StubRuntimeAdapter(
        auto_complete_after_s=args.stub_auto_complete_after,
        pending_forever=args.stub_pending_forever,
        fail_next=args.stub_fail_next,
        raise_on_start=args.stub_raise_on_start,
    )


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging()
    adapter = _build_adapter(args)

    if args.health_check:
        healthy = bool(adapter.health_check())
        print(f"health_check: {'OK' if healthy else 'FAILED'} ({healthy})")
        return 0 if healthy else 1

    try:
        config = _build_config(args)
    except (ValidationError, ValueError) as exc:
        print(f"配置无效: {exc}", file=sys.stderr)
        return 2

    owner_id = args.owner_id or f"dispatcher:{uuid.uuid4().hex[:8]}"
    try:
        conn = db.connect()
    except Exception as exc:  # noqa: BLE001 - CLI 启动失败给出可读提示
        print(f"连接数据库失败: {exc}", file=sys.stderr)
        return 2

    try:
        dispatcher = Dispatcher(conn, adapter=adapter, owner_id=owner_id, config=config)
        if args.once:
            result = dispatcher.dispatch_once()
            print(f"dispatch_once: {result.summary()}")
            print(f"owner_id={owner_id} dry_run={config.dry_run}")
            for name in ("claimed", "started", "completed", "failed", "timed_out", "reconciled"):
                ids = getattr(result, name)
                if ids:
                    print(f"  {name}: {', '.join(str(item) for item in ids)}")
            return 0
        print(
            f"dispatcher 启动: owner_id={owner_id} poll={config.poll_interval_s}s "
            f"max_concurrency={config.max_concurrency} lease_ttl_ms={config.lease_ttl_ms} "
            f"dry_run={config.dry_run}",
            flush=True,
        )
        dispatcher.start()
        print("dispatcher 已停止", flush=True)
        return 0
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001, S110 - 关闭失败不影响退出码
            pass


if __name__ == "__main__":
    sys.exit(main())
