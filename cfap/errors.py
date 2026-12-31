"""CFAP 统一异常。

错误码段位参考 CFAP-03 第十三章（仅作为异常上的 `code` 属性，不依赖 HTTP 层）：
- 10001 参数无效 / 10002 资源不存在 / 10003 操作冲突
- 11001 任务状态不允许 / 12001 执行不存在
"""

from __future__ import annotations

from typing import Any


class CfapError(Exception):
    """CFAP 异常基类。"""

    code = 10000

    def __init__(self, message: str = "", *, code: int | None = None, details: Any = None):
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        self.details = details


class ValidationError(CfapError):
    """参数 / 数据校验失败（CFAP-03 错误码 10001）。"""

    code = 10001


class NotFoundError(CfapError):
    """资源不存在（CFAP-03 错误码 10002）。"""

    code = 10002


class ConflictError(CfapError):
    """操作冲突（CFAP-03 错误码 10003）。"""

    code = 10003


class IdempotencyConflict(ConflictError):
    """幂等键已被其它主体占用（例如同一 idempotency_key 对应不同 task）。"""


class InvalidTransition(CfapError):
    """非法状态转换（CFAP-02 §4.3 / §4.4 / §4.5，CFAP-03 错误码 11001）。"""

    code = 11001

    def __init__(self, entity: str, from_status: str, to_status: str, reason: str | None = None):
        self.entity = entity
        self.from_status = from_status
        self.to_status = to_status
        msg = f"{entity} 不允许状态转换: {from_status!r} -> {to_status!r}"
        if reason:
            msg = f"{msg} ({reason})"
        super().__init__(msg)


class ExecutionClosed(ConflictError):
    """已进入终态（completed/failed/cancelled）的 Execution 不得被覆盖。"""


class LeaseLost(CfapError):
    """租约 token 无效 / 已释放 / 已过期 / 不属于该 Task（CFAP-02 §3.9）。"""

    code = 11001


class LeaseHeld(ConflictError):
    """该 Task 已存在有效租约（CFAP-02 §3.9 同一个 Task 同一时刻只能有一个有效租约）。"""


class BudgetExceeded(CfapError):
    """预算门禁拒绝（CFAP-03 §8，P4 治理错误码 14001）。

    `details` 形如：
    ``{"dimension": "task"|"global"|"model", "limit": str|None, "spent": str,
    "reserved": str, "requested": str, "remaining": str|None, "message": str}``
    """

    code = 14001

    def __init__(self, message: str = "", *, details: Any = None):
        super().__init__(message, details=details)


class ApprovalUnavailable(CfapError):
    """审批类型不可用：当前 Runtime 不支持执行中暂停/受控审批边界（P4 错误码 14002）。

    对应 `tool_permission` / `execution_checkpoint`：按 CFAP-03 §10.3 明确标记为
    unavailable，而不是假装可以暂停执行。
    """

    code = 14002


class ApprovalExpired(ConflictError):
    """审批已超过超时阈值，不能再通过/拒绝（需先由超时策略取消）。"""

    code = 10003


class RuntimeUnavailable(CfapError):
    """Runtime（OpenMA）不可达 / 连接失败 / 超时（CFAP-03 §5，错误码 13001）。"""

    code = 13001


class RuntimeRequestFailed(CfapError):
    """Runtime 可达但拒绝了请求或返回非预期结构（HTTP 4xx/5xx，错误码 13002）。"""

    code = 13002

    def __init__(
        self,
        message: str = "",
        *,
        status_code: int | None = None,
        details: Any = None,
        code: int | None = None,
    ):
        super().__init__(message, code=code, details=details)
        self.status_code = status_code
