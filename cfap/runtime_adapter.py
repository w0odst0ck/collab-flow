"""Runtime Adapter 抽象与本地 Stub 实现（CFAP-03 §5）。

- `RuntimeAdapter` 是 CFAP 与 Runtime（P2 起为 OpenMA）之间唯一的正式集成入口
  （CFAP-03 §5.1：业务模块不得绕过 Adapter 直接调用 OpenMA）。
- P1-B 阶段先用 `StubRuntimeAdapter`（内存假执行器）跑通调度闭环，P2 再实现
  OpenMA Adapter；Dispatcher 只依赖 `RuntimeAdapter` 接口。

CFAP-03 §5.2 列出 8 个方法；本模块按 P1-B 任务书把其中 6 个作为 `@abstractmethod`，
其余两个可选方法（`list_events` / `get_usage`）提供默认实现，子类可按能力覆盖：

    health_check / create_session / start_execution / get_execution /
    get_session / cancel_execution          —— 必须实现
    list_events / get_events / get_usage    —— 可选（默认空实现）
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

__all__ = [
    "RuntimeAdapter",
    "StubRuntimeAdapter",
]

logger = logging.getLogger(__name__)


class RuntimeAdapter(ABC):
    """Runtime 统一接口（CFAP-03 §5.2）。"""

    # ------------------------------------------------------------------ 必须实现
    @abstractmethod
    def health_check(self) -> bool:
        """返回运行时是否健康。"""

    @abstractmethod
    def create_session(self, request) -> dict:
        """创建运行时 Session，返回至少包含 runtime_session_id 的 dict。"""

    @abstractmethod
    def start_execution(self, request) -> dict:
        """提交一次执行，返回至少包含 runtime_execution_id 的 dict。

        `request` 携带稳定的 `idempotency_key`；Adapter 应保证同一幂等键重复提交
        不会创建第二个运行时执行（CFAP-03 §4.5）。
        """

    @abstractmethod
    def get_execution(self, runtime_execution_id) -> dict:
        """查询运行时执行状态，返回 {"status": ..., "output": ..., "error": ...}。"""

    @abstractmethod
    def get_session(self, runtime_session_id) -> dict:
        """查询运行时 Session。"""

    @abstractmethod
    def cancel_execution(self, runtime_execution_id) -> dict:
        """取消运行时执行。"""

    # ------------------------------------------------------------------ 可选能力
    def find_execution(self, request) -> dict | None:
        """可选：按 `request` 的 `idempotency_key` / `execution_id` 查找已存在的运行时执行。

        用于「已接受但响应丢失」场景的提交前/失败后对账：返回至少包含
        `runtime_execution_id` 的 dict；确认不存在返回 None；无法确认时应抛异常
        （调用方据此保持可对账状态而不是盲目失败重试）。默认实现返回 None。
        """
        return None

    def list_events(self, runtime_execution_id, cursor=None) -> list:
        """可选：按游标拉取运行时事件（P2 Event Worker 使用）。默认空列表。"""
        return []

    def list_events_page(self, runtime_execution_id, cursor=None) -> dict:
        """可选：拉取一页运行时事件，返回 `{"events": [...], "next_cursor": ...}`。

        默认实现把 `list_events` 的结果包成一页且无后续游标（不翻页）；
        具备分页能力的 Adapter（如 OpenMA）可覆盖以透出 `next_cursor`。
        """
        raw = self.list_events(runtime_execution_id, cursor=cursor)
        if isinstance(raw, Mapping):
            if isinstance(raw.get("events"), list):
                events = list(raw["events"])
            elif isinstance(raw.get("data"), list):
                events = list(raw["data"])
            else:
                events = []
            next_cursor = raw.get("next_cursor") or raw.get("next_page")
            if not isinstance(next_cursor, str) or not next_cursor:
                next_cursor = None
            return {"events": events, "next_cursor": next_cursor}
        return {"events": list(raw or []), "next_cursor": None}

    def get_events(self, runtime_execution_id, cursor=None) -> list:
        """`list_events` 的别名（任务书中的可选方法名）。"""
        return self.list_events(runtime_execution_id, cursor=cursor)

    def get_usage(self, runtime_execution_id) -> dict:
        """可选：查询运行时用量。默认返回零用量。"""
        return {
            "runtime_execution_id": runtime_execution_id,
            "input_tokens": 0,
            "output_tokens": 0,
            "cached_input_tokens": 0,
            "usage_source": "unknown",
        }


# ---------------------------------------------------------------------------
# StubRuntimeAdapter：内存假执行器
# ---------------------------------------------------------------------------


@dataclass
class _StubExecutionRecord:
    runtime_execution_id: str
    idempotency_key: str | None
    request: dict
    status: str = "running"
    output: Any = None
    error: str | None = None
    error_code: str | None = None
    started_at: float = 0.0
    finished_at: float | None = None
    auto_complete_after_s: float | None = None
    pending_forever: bool = False

    def as_dict(self) -> dict:
        return {
            "runtime_execution_id": self.runtime_execution_id,
            "status": self.status,
            "output": self.output,
            "error": self.error,
            "error_code": self.error_code,
        }


class StubRuntimeAdapter(RuntimeAdapter):
    """内存假执行器，供 P1 测试与本地演练使用。

    构造器行为参数（均可组合）：

    - `auto_complete_after_s`: 启动后经过该秒数，`get_execution` 返回 completed
      （0 表示下一次查询即完成；None 表示不自动完成）。
    - `fail_next`: 接下来 N 次 `start_execution` 创建的执行直接进入 failed 状态。
    - `pending_forever`: 执行永不自动完成（始终 running），用于测超时。
    - `raise_on_start`: `start_execution` 直接抛 `RuntimeError`，模拟提交失败。
    - `healthy`: `health_check()` 的返回值。
    - `clock`: 时钟函数，默认 `time.monotonic`（测试可注入假时钟避免 sleep）。

    幂等：`start_execution` 收到已出现过的 `idempotency_key` 时直接返回原
    `runtime_execution_id`，不创建第二个运行时执行（CFAP-03 §4.5）。
    """

    def __init__(
        self,
        *,
        auto_complete_after_s: float | None = None,
        fail_next: int = 0,
        pending_forever: bool = False,
        raise_on_start: bool = False,
        healthy: bool = True,
        clock: Callable[[], float] | None = None,
        failure_message: str = "stub runtime failure",
        default_output: Any = None,
    ):
        if auto_complete_after_s is not None:
            if isinstance(auto_complete_after_s, bool) or not isinstance(
                auto_complete_after_s, (int, float)
            ):
                raise ValueError("auto_complete_after_s 必须是数值或 None")
            if auto_complete_after_s < 0:
                raise ValueError("auto_complete_after_s 不能为负")
        if isinstance(fail_next, bool) or not isinstance(fail_next, int) or fail_next < 0:
            raise ValueError("fail_next 必须是非负整数")
        self.auto_complete_after_s = auto_complete_after_s
        self._fail_next = fail_next
        self.pending_forever = pending_forever
        self.raise_on_start = raise_on_start
        self.healthy = healthy
        self.failure_message = failure_message
        self.default_output = default_output
        self._clock = clock or time.monotonic

        self._lock = threading.Lock()
        self._executions: dict[str, _StubExecutionRecord] = {}
        self._by_idempotency_key: dict[str, str] = {}
        self._sessions: dict[str, dict] = {}
        self._start_calls = 0

    # ------------------------------------------------------------------ 只读观测（测试/演练）
    @property
    def start_calls(self) -> int:
        """`start_execution` 被调用的次数（含幂等命中）。"""
        with self._lock:
            return self._start_calls

    @property
    def execution_count(self) -> int:
        """实际创建的运行时执行数量。"""
        with self._lock:
            return len(self._executions)

    def list_executions(self) -> list[dict]:
        with self._lock:
            return [record.as_dict() for record in self._executions.values()]

    def get_record(self, runtime_execution_id: str) -> dict | None:
        with self._lock:
            record = self._executions.get(runtime_execution_id)
            return record.as_dict() if record else None

    # ------------------------------------------------------------------ 测试辅助
    def complete_execution(self, runtime_execution_id: str, output: Any = None) -> dict:
        """把一次假执行标记为 completed（供测试显式驱动完成）。"""
        with self._lock:
            record = self._executions.get(runtime_execution_id)
            if record is None:
                return {"status": "not_found", "output": None, "error": "unknown execution"}
            if record.status not in ("completed", "failed", "cancelled"):
                record.status = "completed"
                record.output = output if output is not None else {"stub": True}
                record.error = None
                record.error_code = None
                record.finished_at = self._clock()
            return record.as_dict()

    def fail_execution(
        self,
        runtime_execution_id: str,
        error: str | None = None,
        *,
        error_code: str = "STUB_FAILED",
    ) -> dict:
        """把一次假执行标记为 failed（供测试显式驱动失败）。"""
        with self._lock:
            record = self._executions.get(runtime_execution_id)
            if record is None:
                return {"status": "not_found", "output": None, "error": "unknown execution"}
            if record.status not in ("completed", "failed", "cancelled"):
                record.status = "failed"
                record.error = error or self.failure_message
                record.error_code = error_code
                record.finished_at = self._clock()
            return record.as_dict()

    # ------------------------------------------------------------------ RuntimeAdapter
    def health_check(self) -> bool:
        return bool(self.healthy)

    def create_session(self, request) -> dict:
        session_id = f"stub-session-{uuid.uuid4().hex[:12]}"
        session = {
            "runtime_session_id": session_id,
            "status": "active",
            "request": dict(request) if isinstance(request, Mapping) else request,
        }
        with self._lock:
            self._sessions[session_id] = session
        return dict(session)

    def get_session(self, runtime_session_id) -> dict:
        with self._lock:
            session = self._sessions.get(runtime_session_id)
        if session is None:
            return {
                "runtime_session_id": runtime_session_id,
                "status": "not_found",
                "error": f"runtime session not found: {runtime_session_id}",
            }
        return dict(session)

    def start_execution(self, request) -> dict:
        with self._lock:
            self._start_calls += 1
            if self.raise_on_start:
                raise RuntimeError(self.failure_message)

            key = None
            if isinstance(request, Mapping):
                raw_key = request.get("idempotency_key")
                if isinstance(raw_key, str) and raw_key:
                    key = raw_key
            if key is not None and key in self._by_idempotency_key:
                existing = self._executions[self._by_idempotency_key[key]]
                return {
                    "runtime_execution_id": existing.runtime_execution_id,
                    "status": existing.status,
                    "idempotent_replay": True,
                }

            runtime_execution_id = f"stub-{uuid.uuid4().hex}"
            now = self._clock()
            record = _StubExecutionRecord(
                runtime_execution_id=runtime_execution_id,
                idempotency_key=key,
                request=dict(request) if isinstance(request, Mapping) else {"raw": str(request)},
                status="running",
                started_at=now,
                auto_complete_after_s=self.auto_complete_after_s,
                pending_forever=self.pending_forever,
            )
            if self._fail_next > 0:
                self._fail_next -= 1
                record.status = "failed"
                record.error = self.failure_message
                record.error_code = "STUB_FAILED"
                record.finished_at = now
            self._executions[runtime_execution_id] = record
            if key is not None:
                self._by_idempotency_key[key] = runtime_execution_id
            return {
                "runtime_execution_id": runtime_execution_id,
                "status": record.status,
            }

    def find_execution(self, request) -> dict | None:
        """按 `idempotency_key`（优先）或 `execution_id` 查已存在的运行时执行。"""
        if not isinstance(request, Mapping):
            return None
        raw_key = request.get("idempotency_key")
        key = raw_key if isinstance(raw_key, str) and raw_key else None
        execution_id = request.get("execution_id")
        with self._lock:
            record = None
            if key is not None and key in self._by_idempotency_key:
                record = self._executions.get(self._by_idempotency_key[key])
            if record is None and execution_id is not None:
                for candidate in self._executions.values():
                    if str((candidate.request or {}).get("execution_id")) == str(execution_id):
                        record = candidate
                        break
            if record is None:
                return None
            return {
                "runtime_execution_id": record.runtime_execution_id,
                "status": record.status,
                "idempotent_replay": True,
            }

    def get_execution(self, runtime_execution_id) -> dict:
        with self._lock:
            record = self._executions.get(runtime_execution_id)
            if record is None:
                return {
                    "status": "not_found",
                    "output": None,
                    "error": f"runtime execution not found: {runtime_execution_id}",
                    "error_code": "NOT_FOUND",
                }
            if (
                record.status == "running"
                and not record.pending_forever
                and record.auto_complete_after_s is not None
                and (self._clock() - record.started_at) >= record.auto_complete_after_s
            ):
                record.status = "completed"
                record.output = (
                    self.default_output
                    if self.default_output is not None
                    else {"stub": True, "runtime_execution_id": runtime_execution_id}
                )
                record.finished_at = self._clock()
            return {
                "status": record.status,
                "output": record.output,
                "error": record.error,
                "error_code": record.error_code,
            }

    def cancel_execution(self, runtime_execution_id) -> dict:
        with self._lock:
            record = self._executions.get(runtime_execution_id)
            if record is None:
                return {
                    "runtime_execution_id": runtime_execution_id,
                    "status": "not_found",
                    "error": f"runtime execution not found: {runtime_execution_id}",
                }
            if record.status not in ("completed", "failed", "cancelled"):
                record.status = "cancelled"
                record.error_code = "CANCELLED"
                record.finished_at = self._clock()
            return {
                "runtime_execution_id": runtime_execution_id,
                "status": record.status,
            }

    def list_events(self, runtime_execution_id, cursor=None) -> list:
        return []
