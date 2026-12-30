"""CFAP（CollabFlow Agent Platform）控制平面数据层。

P1（A 段）范围：
- PostgreSQL 数据层（13 张核心表）
- Task / Execution 状态机
- TaskManager / ExecutionManager / LeaseManager
- 事件追加与幂等、成本账本仓储

Runtime Adapter / Dispatcher 常驻进程不在本段范围内。
"""

__all__ = ["__version__"]

__version__ = "0.1.0"
