"""BudgetGuard —— 预算门禁模块（CFAP-03 §8 / CFAP-05 §7.2）。

检查维度：
- 任务预算：`tasks.budget_limit`（NULL = 不限制）对比 `tasks.actual_cost` + 有效预留；
- 全局预算：`config["global_budget_limit"]` > 环境变量 `CFAP_GLOBAL_BUDGET` > 不限制，
  对比 `cost_ledger` 净额 + 全部有效预留；
- 模型预算：`config["model_budgets"][model]` > `models.config["budget_limit"]`
  > `models.config["budget"]["limit"]` > 不限制，对比该模型 ledger 净额 + 有效预留；
- 执行前预估：`estimate_execution_budget(task, model)` 按模型单价与任务文本/元数据估算；
- 预留 / 释放：不新增表 —— 预留额持久化在 `executions.estimated_cost`，
  预留/释放生命周期以 `execution_events`（`budget_reserved` / `budget_released`，
  以 `cfap:budget_*:<execution_id>:<generation>` 为代际去重键，`sequence_no`
  记录代际号）追加记录，作为审计与“是否已释放”的依据；已释放后再次预留会
  开启新代际，避免幂等重放把已释放预留误报为仍生效；
- 并发控制：`reserve_budget` / `release_reservation` 在事务内先取
  `pg_advisory_xact_lock('cfap_budget', 'reserve')`，再对执行/任务行加锁，
  保证「检查 + 预留」原子串行，防止两个任务同时通过检查后超额。

接口约定：
- `check_*` 返回 dict（`allowed` / `reason` / 金额明细），业务拒绝不抛异常；
- `reserve_budget` 在所有维度通过时返回 dict，否则抛 `BudgetExceeded`
  （`details` 含被拒维度与金额明细）。
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from contextlib import contextmanager
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from .cost_manager import CostManager
from .db import transaction, utcnow
from .errors import BudgetExceeded, NotFoundError, ValidationError
from .models import Task
from .repo import advisory_xact_lock, as_uuid
from .repo import budget as budget_repo
from .repo import events as events_repo
from .repo import executions as executions_repo
from .repo import models as models_repo
from .repo import tasks as tasks_repo
from .state_machine import EXECUTION_FINAL_STATUSES

logger = logging.getLogger(__name__)

__all__ = [
    "ENV_GLOBAL_BUDGET",
    "BudgetGuard",
    "budget_released_event_id",
    "budget_reserved_event_id",
]

ENV_GLOBAL_BUDGET = "CFAP_GLOBAL_BUDGET"

RESERVED_EVENT_TYPE = "budget_reserved"
RELEASED_EVENT_TYPE = "budget_released"

_ESTIMATE_QUANT = Decimal("0.00000001")
_ADVISORY_NAMESPACE = "cfap_budget"
_ADVISORY_LOCK_KEY = "reserve"


def budget_reserved_event_id(execution_id, generation=None) -> str:
    base = f"cfap:budget_reserved:{as_uuid(execution_id, 'execution_id')}"
    if generation is None:
        return base
    return f"{base}:{int(generation)}"


def budget_released_event_id(execution_id, generation=None) -> str:
    base = f"cfap:budget_released:{as_uuid(execution_id, 'execution_id')}"
    if generation is None:
        return base
    return f"{base}:{int(generation)}"


def _to_decimal(value, field_name: str) -> Decimal | None:
    if value is None or value == "":
        return None
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, bool):
        raise ValidationError(f"{field_name} 不是合法数值: {value!r}")
    else:
        try:
            result = Decimal(str(value))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise ValidationError(f"{field_name} 不是合法数值: {value!r}") from exc
    if not result.is_finite():
        raise ValidationError(f"{field_name} 必须是有限数值: {value!r}")
    return result


def _fmt_money(value: Decimal | None) -> str | None:
    if value is None:
        return None
    return format(value.quantize(_ESTIMATE_QUANT, rounding=ROUND_HALF_UP), "f")


def _within_limit(limit: Decimal | None, committed: Decimal, requested: Decimal) -> bool:
    """预算判定：无限制放行；有预留/预估时允许花到上限，不带预估时要求仍有余额。"""
    if limit is None:
        return True
    if requested > 0:
        return committed + requested <= limit
    return committed < limit


class BudgetGuard:
    def __init__(self, conn, *, config=None, agent_lookup=None):
        if config is not None and not isinstance(config, Mapping):
            raise ValidationError("config 必须是 mapping 或 None")
        self.conn = conn
        self.config = dict(config or {})
        self._agent_lookup = agent_lookup
        self.cost_manager = CostManager(self.conn, pricing=self.config.get("pricing"))
        # 调度轮内的聚合快照缓存（cycle() 内有效；轮外为 None，始终实时查询）
        self._cycle_cache: dict | None = None
        # 提前校验显式配置的全局预算，避免检查时才暴露格式错误
        self._global_budget_limit()

    @contextmanager
    def cycle(self):
        """在一轮调度内复用全局 / 模型预算的聚合快照（M-21/M-12）。"""
        previous = self._cycle_cache
        self._cycle_cache = {}
        try:
            yield self
        finally:
            self._cycle_cache = previous

    def _cycle_cached(self, key, factory):
        cache = self._cycle_cache
        if cache is None:
            return factory()
        if key in cache:
            return cache[key]
        value = factory()
        cache[key] = value
        return value

    # ------------------------------------------------------------------ 配置
    def _global_budget_limit(self) -> Decimal | None:
        raw = self.config.get("global_budget_limit")
        if raw in (None, ""):
            raw = os.environ.get(ENV_GLOBAL_BUDGET)
        if raw in (None, ""):
            return None
        value = _to_decimal(raw, "global_budget_limit")
        if value is None:
            return None
        if value < 0:
            raise ValidationError("global_budget_limit 不得小于 0")
        return value

    def _model_budget_limit(self, model) -> Decimal | None:
        overrides = self.config.get("model_budgets")
        if isinstance(overrides, Mapping):
            for key in (str(model.id), model.name, model.model_name):
                if key is not None and key in overrides:
                    value = _to_decimal(overrides[key], "model_budget_limit")
                    if value is not None and value < 0:
                        raise ValidationError("model_budget_limit 不得小于 0")
                    return value
        cfg = dict(model.config or {})
        raw = cfg.get("budget_limit")
        if raw is None and isinstance(cfg.get("budget"), Mapping):
            raw = cfg["budget"].get("limit")
        if raw in (None, ""):
            return None
        value = _to_decimal(raw, "models.config.budget_limit")
        if value is None:
            return None
        if value < 0:
            raise ValidationError(f"模型 {model.name} 的 budget_limit 不得小于 0")
        return value

    # ------------------------------------------------------------------ 解析辅助
    def _resolve_task(self, task) -> Task:
        if isinstance(task, Mapping):
            task_id = task.get("id") or task.get("task_id")
        elif isinstance(task, Task):
            task_id = task.id
        else:
            task_id = task
        if task_id is None:
            raise ValidationError("task 必须是 Task、task_id 或包含 id 的 mapping")
        if self._cycle_cache is not None and isinstance(task, Task):
            # 调度轮内调用方传入的 Task 已在当前事务中新鲜读取，避免重复查库
            return task
        fresh = tasks_repo.get(self.conn, task_id)
        if fresh is not None:
            return fresh
        if isinstance(task, Task):
            return task
        raise NotFoundError(f"Task 不存在: {task_id}")

    def _effective_model_id(self, task: Task, model=None):
        model_id = model
        if model_id is None:
            exec_cfg = task.execution_config if isinstance(task.execution_config, Mapping) else {}
            raw = exec_cfg.get("model_id")
            if isinstance(raw, str) and not raw.strip():
                raw = None
            if raw is not None:
                model_id = raw
        if model_id is None:
            model_id = task.model_id
        if model_id is None and task.agent_id is not None:
            if self._agent_lookup is not None:
                agent = self._agent_lookup(task.agent_id)
            else:
                agent = tasks_repo.get_agent(self.conn, task.agent_id)
            if agent is not None:
                model_id = agent.default_model_id
        if model_id is None:
            return None
        if isinstance(model_id, Mapping):
            model_id = model_id.get("id") or model_id.get("model_id")
        if hasattr(model_id, "id"):
            model_id = model_id.id
        return as_uuid(model_id, "model_id")

    # ------------------------------------------------------------------ 预算检查
    def _task_budget_result(self, task_obj: Task, requested_d: Decimal) -> dict:
        limit = task_obj.budget_limit
        committed = task_obj.actual_cost or Decimal(0)
        reserved = budget_repo.sum_active_reservations(self.conn, task_id=task_obj.id)
        base = committed + reserved
        allowed = _within_limit(limit, base, requested_d)
        remaining = (limit - base) if limit is not None else None
        return {
            "dimension": "task",
            "task_id": str(task_obj.id),
            "allowed": allowed,
            "reason": "ok" if allowed else "task_budget_exceeded",
            "limit": _fmt_money(limit),
            "spent": _fmt_money(committed),
            "reserved": _fmt_money(reserved),
            "requested": _fmt_money(requested_d),
            "remaining": _fmt_money(remaining),
            "message": (
                "任务预算检查通过"
                if allowed
                else (
                    f"任务 {task_obj.task_code} 预算不足：limit={_fmt_money(limit)} "
                    f"spent={_fmt_money(committed)} reserved={_fmt_money(reserved)} "
                    f"requested={_fmt_money(requested_d)}"
                )
            ),
        }

    def check_task_budget(self, task, *, requested=0) -> dict:
        """任务预算检查（task.budget_limit 为 NULL 表示不限制）。"""
        task_obj = self._resolve_task(task)
        requested_d = _to_decimal(requested, "requested") or Decimal(0)
        if requested_d < 0:
            raise ValidationError("requested 不能为负")
        return self._task_budget_result(task_obj, requested_d)

    def _global_snapshot(self) -> tuple[Decimal, Decimal]:
        def load():
            spent = budget_repo.sum_ledger_amount(self.conn)
            if spent < 0:
                spent = Decimal(0)
            reserved = budget_repo.sum_active_reservations(self.conn)
            return spent, reserved

        return self._cycle_cached("global", load)

    def check_global_budget(self, *, requested=0) -> dict:
        """全局预算检查（config.global_budget_limit > env CFAP_GLOBAL_BUDGET）。"""
        requested_d = _to_decimal(requested, "requested") or Decimal(0)
        if requested_d < 0:
            raise ValidationError("requested 不能为负")
        limit = self._global_budget_limit()
        spent, reserved = self._global_snapshot()
        base = spent + reserved
        allowed = _within_limit(limit, base, requested_d)
        remaining = (limit - base) if limit is not None else None
        return {
            "dimension": "global",
            "task_id": None,
            "allowed": allowed,
            "reason": "ok" if allowed else "global_budget_exceeded",
            "limit": _fmt_money(limit),
            "spent": _fmt_money(spent),
            "reserved": _fmt_money(reserved),
            "requested": _fmt_money(requested_d),
            "remaining": _fmt_money(remaining),
            "message": (
                "全局预算检查通过"
                if allowed
                else (
                    f"全局预算不足：limit={_fmt_money(limit)} spent={_fmt_money(spent)} "
                    f"reserved={_fmt_money(reserved)} requested={_fmt_money(requested_d)}"
                )
            ),
        }

    def _model_snapshot(self, model_id):
        model_uuid = as_uuid(model_id, "model_id")

        def load():
            model = models_repo.get_model(self.conn, model_uuid)
            if model is None:
                raise NotFoundError(f"Model 不存在: {model_id}")
            limit = self._model_budget_limit(model)
            spent = budget_repo.sum_ledger_amount(self.conn, model_id=model.id)
            if spent < 0:
                spent = Decimal(0)
            reserved = budget_repo.sum_active_reservations(
                self.conn, model_id=model.id
            )
            return model, limit, spent, reserved

        return self._cycle_cached(("model", model_uuid), load)

    def check_model_budget(self, model_id, *, requested=0) -> dict:
        """模型预算检查（models.config.budget_limit / config.model_budgets）。"""
        requested_d = _to_decimal(requested, "requested") or Decimal(0)
        if requested_d < 0:
            raise ValidationError("requested 不能为负")
        model, limit, spent, reserved = self._model_snapshot(model_id)
        base = spent + reserved
        allowed = _within_limit(limit, base, requested_d)
        remaining = (limit - base) if limit is not None else None
        return {
            "dimension": "model",
            "model_id": str(model.id),
            "task_id": None,
            "allowed": allowed,
            "reason": "ok" if allowed else "model_budget_exceeded",
            "limit": _fmt_money(limit),
            "spent": _fmt_money(spent),
            "reserved": _fmt_money(reserved),
            "requested": _fmt_money(requested_d),
            "remaining": _fmt_money(remaining),
            "message": (
                "模型预算检查通过"
                if allowed
                else (
                    f"模型 {model.name} 预算不足：limit={_fmt_money(limit)} "
                    f"spent={_fmt_money(spent)} reserved={_fmt_money(reserved)} "
                    f"requested={_fmt_money(requested_d)}"
                )
            ),
        }

    def check_all(self, task, *, model_id=None, requested=0) -> dict:
        """汇总检查：任务 + 全局 + 模型（无模型时跳过模型维度）。"""
        task_obj = self._resolve_task(task)
        requested_d = _to_decimal(requested, "requested") or Decimal(0)
        if requested_d < 0:
            raise ValidationError("requested 不能为负")
        checks: dict[str, dict] = {
            "task": self._task_budget_result(task_obj, requested_d),
            "global": self.check_global_budget(requested=requested_d),
        }
        effective_model = None
        try:
            effective_model = self._effective_model_id(task_obj, model_id)
        except ValidationError as exc:
            # M-20：无法确定有效模型时不能静默跳过模型预算（fail-open），
            # 显式记录模型维度检查失败，由 check_all 汇总为 allowed=False。
            checks["model"] = {
                "dimension": "model",
                "model_id": None,
                "task_id": str(task_obj.id),
                "allowed": False,
                "reason": "model_id_invalid",
                "limit": None,
                "spent": None,
                "reserved": None,
                "requested": _fmt_money(requested_d),
                "remaining": None,
                "message": f"无法确定有效 model_id，模型预算检查失败: {exc.message}",
            }
            effective_model = None
        if effective_model is not None:
            checks["model"] = self.check_model_budget(
                effective_model, requested=requested_d
            )
        denied = [name for name, result in checks.items() if not result["allowed"]]
        return {
            "allowed": not denied,
            "denied_dimensions": denied,
            "checks": checks,
            "task_id": str(task_obj.id),
            "model_id": str(effective_model) if effective_model is not None else None,
            "requested": _fmt_money(requested_d),
        }

    # ------------------------------------------------------------------ 预估
    def estimate_execution_budget(self, task, model=None) -> Decimal:
        """预估一次执行成本（Decimal）；缺少模型或定价时返回 0。"""
        task_obj = self._resolve_task(task)
        model_id = self._effective_model_id(task_obj, model)
        if model_id is None:
            return Decimal(0)
        metadata = task_obj.metadata if isinstance(task_obj.metadata, Mapping) else {}

        def _meta_int(*keys):
            for key in keys:
                value = metadata.get(key)
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    return max(0, int(value))
            return None

        input_tokens = _meta_int(
            "estimated_input_tokens", "input_tokens", "prompt_tokens", "estimated_tokens"
        )
        if input_tokens is None:
            title = task_obj.title or ""
            description = task_obj.description or ""
            text_len = 0
            if isinstance(title, str):
                text_len += len(title)
            if isinstance(description, str):
                text_len += len(description)
            input_tokens = max(1, text_len // 4) if text_len else 1
        output_tokens = _meta_int(
            "estimated_output_tokens", "output_tokens", "max_output_tokens"
        )
        if output_tokens is None:
            output_tokens = max(1, input_tokens // 2)
        raw = self.cost_manager._compute_cost(
            {
                "model_id": model_id,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
            }
        )
        amount = raw.get("amount")
        if not raw.get("known") or amount is None:
            return Decimal(0)
        return amount.quantize(_ESTIMATE_QUANT, rounding=ROUND_HALF_UP)

    # ------------------------------------------------------------------ 预留 / 释放
    def _budget_lifecycle(self, execution_id) -> dict:
        """解析某 Execution 的预留生命周期（按代际判定 active / released / none）。

        `sequence_no` 作为代际号（旧数据为空时按 0 处理）：最大已预留代际
        大于最大已释放代际即为当前有效预留；同代际释放后再次预留会写入
        更大的代际号，从而避免旧的 `budget_released` 事件永久遮蔽新预留。
        """
        rows = self.conn.execute(
            "SELECT id, event_type, sequence_no, payload "
            "FROM execution_events "
            "WHERE execution_id = %s AND event_type IN (%s, %s) "
            "ORDER BY COALESCE(sequence_no, 0) ASC, received_at ASC, id ASC",
            (execution_id, RESERVED_EVENT_TYPE, RELEASED_EVENT_TYPE),
        ).fetchall()
        reserved_rows = [r for r in rows if r["event_type"] == RESERVED_EVENT_TYPE]
        released_rows = [r for r in rows if r["event_type"] == RELEASED_EVENT_TYPE]
        max_any = max(
            (int(r["sequence_no"] or 0) for r in rows), default=0
        )
        result = {
            "state": "none",
            "active_reserved": None,
            "latest_released": None,
            "next_generation": max_any + 1,
        }
        if not reserved_rows:
            return result
        max_reserved = max(int(r["sequence_no"] or 0) for r in reserved_rows)
        latest_reserved = None
        for row in reserved_rows:
            if int(row["sequence_no"] or 0) == max_reserved:
                latest_reserved = row
        result["active_reserved"] = latest_reserved
        if not released_rows:
            result["state"] = "active"
            return result
        max_released = max(int(r["sequence_no"] or 0) for r in released_rows)
        latest_released = None
        for row in released_rows:
            if int(row["sequence_no"] or 0) == max_released:
                latest_released = row
        result["latest_released"] = latest_released
        result["state"] = (
            "active" if max_reserved > max_released else "released"
        )
        return result

    def reserve_budget(self, execution_id, amount=None) -> dict:
        """执行前预留预算（幂等）。任一维度不足抛 `BudgetExceeded`。

        预留额写入 `executions.estimated_cost`，并追加 `execution_events`
        （event_type=budget_reserved）。`amount=None` 时按
        `estimate_execution_budget` 自动估算。

        H-28：幂等重放只在“当前代际仍有效（未释放）”时返回已存在预留；
        已释放后再次预留会开启新代际重新校验并写入新的预留事件。
        """
        execution_uuid = as_uuid(execution_id, "execution_id")
        requested = None
        if amount is not None:
            requested = _to_decimal(amount, "amount")
            if requested is None:
                raise ValidationError("amount 不能为空")
            if requested < 0:
                raise ValidationError("amount 不能为负")
            requested = requested.quantize(_ESTIMATE_QUANT, rounding=ROUND_HALF_UP)

        with transaction(self.conn):
            advisory_xact_lock(self.conn, _ADVISORY_NAMESPACE, _ADVISORY_LOCK_KEY)
            execution = executions_repo.get_for_update(self.conn, execution_uuid)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            lifecycle = self._budget_lifecycle(execution.id)
            if lifecycle["state"] == "active":
                existing = lifecycle["active_reserved"]
                payload = existing["payload"] or {}
                return {
                    "allowed": True,
                    "reserved": True,
                    "idempotent": True,
                    "execution_id": str(execution.id),
                    "task_id": str(execution.task_id),
                    "amount": payload.get("amount"),
                    "currency": payload.get("currency"),
                    "reservation_event_id": str(existing["id"]),
                }
            if execution.status in EXECUTION_FINAL_STATUSES:
                raise ValidationError(
                    f"Execution 已处于终态 {execution.status!r}，不能预留预算"
                )
            task = tasks_repo.get_for_update(self.conn, execution.task_id)
            if task is None:
                raise NotFoundError(f"Task 不存在: {execution.task_id}")
            model_id = self._effective_model_id(task, execution.model_id)
            if requested is None:
                estimated = self.estimate_execution_budget(task, model_id).quantize(
                    _ESTIMATE_QUANT, rounding=ROUND_HALF_UP
                )
                if estimated <= 0:
                    # M-17：缺少模型/定价时预估为 0，不能假装已占用预算。
                    return {
                        "allowed": True,
                        "reserved": False,
                        "reason": "pricing_unknown",
                        "pricing_unknown": True,
                        "execution_id": str(execution.id),
                        "task_id": str(task.id),
                        "amount": None,
                        "model_id": str(model_id) if model_id is not None else None,
                        "message": "无法预估执行成本（缺少模型定价），未预留预算",
                    }
                requested = estimated

            checks: dict[str, dict] = {}
            checks["task"] = self.check_task_budget(task, requested=requested)
            checks["global"] = self.check_global_budget(requested=requested)
            if model_id is not None:
                checks["model"] = self.check_model_budget(model_id, requested=requested)
            for name, result in checks.items():
                if not result["allowed"]:
                    details = dict(result)
                    details.update(
                        {
                            "execution_id": str(execution.id),
                            "task_id": str(task.id),
                            "dimension": name,
                        }
                    )
                    raise BudgetExceeded(result["message"], details=details)

            generation = lifecycle["next_generation"]
            reserve_key = budget_reserved_event_id(execution.id, generation)
            executions_repo.update_fields(
                self.conn, execution.id, {"estimated_cost": requested}
            )
            reservation_event = events_repo.append_execution_event(
                self.conn,
                execution.id,
                RESERVED_EVENT_TYPE,
                reserve_key,
                sequence_no=generation,
                payload={
                    "execution_id": str(execution.id),
                    "task_id": str(task.id),
                    "amount": _fmt_money(requested),
                    "model_id": str(model_id) if model_id is not None else None,
                    "reserved_at": utcnow().isoformat(),
                    "generation": generation,
                },
                processed=True,
            )
            return {
                "allowed": True,
                "reserved": True,
                "execution_id": str(execution.id),
                "task_id": str(task.id),
                "amount": _fmt_money(requested),
                "model_id": str(model_id) if model_id is not None else None,
                "checks": checks,
                "generation": generation,
                "reservation_event_id": (
                    str(reservation_event.id) if reservation_event is not None else None
                ),
            }

    def release_reservation(self, execution_id) -> dict:
        """释放预算预留（幂等）：清除 estimated_cost 并追加 budget_released 事件。

        未使用额度 = 预留额 - 实际成本；实际成本取 `executions.actual_cost`，
        为空时回落到 `cost_ledger` 净额。实际成本超过预留额时记 `overrun`；
        预留额为 0（无有效预留）时不计 overrun。
        """
        execution_uuid = as_uuid(execution_id, "execution_id")
        with transaction(self.conn):
            advisory_xact_lock(self.conn, _ADVISORY_NAMESPACE, _ADVISORY_LOCK_KEY)
            execution = executions_repo.get_for_update(self.conn, execution_uuid)
            if execution is None:
                raise NotFoundError(f"Execution 不存在: {execution_id}")
            lifecycle = self._budget_lifecycle(execution.id)
            if lifecycle["state"] == "released":
                existing = lifecycle["latest_released"]
                payload = existing["payload"] or {}
                return {
                    "allowed": True,
                    "released": True,
                    "idempotent": True,
                    "execution_id": str(execution.id),
                    "task_id": str(execution.task_id),
                    "reserved_amount": payload.get("reserved_amount"),
                    "actual_cost": payload.get("actual_cost"),
                    "unused_released": payload.get("unused_released"),
                    "overrun": payload.get("overrun"),
                    "release_event_id": str(existing["id"]),
                }
            if lifecycle["state"] != "active":
                return {
                    "allowed": True,
                    "released": False,
                    "reason": "no_reservation",
                    "execution_id": str(execution.id),
                    "task_id": str(execution.task_id),
                    "reserved_amount": None,
                    "actual_cost": None,
                    "unused_released": None,
                    "overrun": None,
                }
            reserve_event = lifecycle["active_reserved"]
            payload = reserve_event["payload"] or {}
            reserved = execution.estimated_cost
            if reserved is None:
                reserved = _to_decimal(payload.get("amount", 0), "reserved_amount") or Decimal(0)
            actual = execution.actual_cost
            if actual is None:
                actual = budget_repo.sum_ledger_amount(self.conn, execution_id=execution.id)
            actual = actual or Decimal(0)
            if actual < 0:
                actual = Decimal(0)
            if reserved <= 0:
                # 未实际占用预算（例如历史零预估记录）：不把真实成本误报为 overrun。
                unused = Decimal(0)
                overrun = Decimal(0)
            else:
                unused = reserved - actual
                overrun = Decimal(0)
                if unused < 0:
                    overrun = -unused
                    unused = Decimal(0)
            generation = int(reserve_event["sequence_no"] or 0)
            release_key = budget_released_event_id(execution.id, generation)
            executions_repo.update_fields(
                self.conn, execution.id, {"estimated_cost": Decimal(0)}
            )
            release_event = events_repo.append_execution_event(
                self.conn,
                execution.id,
                RELEASED_EVENT_TYPE,
                release_key,
                sequence_no=generation,
                payload={
                    "execution_id": str(execution.id),
                    "task_id": str(execution.task_id),
                    "reserved_amount": _fmt_money(reserved),
                    "actual_cost": _fmt_money(actual),
                    "unused_released": _fmt_money(unused),
                    "overrun": _fmt_money(overrun),
                    "released_at": utcnow().isoformat(),
                    "generation": generation,
                },
                processed=True,
            )
            logger.info(
                "预算预留已释放: execution_id=%s reserved=%s actual=%s unused=%s",
                execution.id,
                _fmt_money(reserved),
                _fmt_money(actual),
                _fmt_money(unused),
            )
            return {
                "allowed": True,
                "released": True,
                "execution_id": str(execution.id),
                "task_id": str(execution.task_id),
                "reserved_amount": _fmt_money(reserved),
                "actual_cost": _fmt_money(actual),
                "unused_released": _fmt_money(unused),
                "overrun": _fmt_money(overrun),
                "generation": generation,
                "release_event_id": (
                    str(release_event.id) if release_event is not None else None
                ),
            }
