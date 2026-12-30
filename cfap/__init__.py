"""CFAP（CollabFlow Agent Platform）控制平面数据层。

P1（A 段）范围：
- PostgreSQL 数据层（13 张核心表）
- Task / Execution 状态机
- TaskManager / ExecutionManager / LeaseManager
- 事件追加与幂等、成本账本仓储

P1（B 段）范围：
- RuntimeAdapter 抽象与 StubRuntimeAdapter（内存假执行器）
- Dispatcher 常驻进程（认领 / 租约 / 并发 / 超时 / 重试 / 恢复 / 对账）
"""

__all__ = ["__version__"]

__version__ = "0.1.0"
