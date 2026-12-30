
# CollabFlow Agent Platform（CFAP）
## 核心模块与接口集成设计 V1.0

| 项目属性 | 内容 |
|---|---|
| 项目名称 | CollabFlow Agent Platform |
| 文档编号 | CFAP-03 |
| 文档版本 | V1.0 |
| 文档类型 | 核心模块与接口集成设计 |
| 上位文档 | CFAP-00、CFAP-01、CFAP-02 |
| 核心语言 | Python |
| API 框架 | FastAPI |
| 数据访问 | SQLAlchemy |
| Agent Runtime | OpenMA（以 P0 验证结果为准） |

---

# 第一章 模块总体设计

## 1.1 设计目标

本文件明确 CFAP 的核心软件模块、内部接口、外部 API 和服务调用关系。

需要实现：

1. 统一任务创建和管理。
2. 统一执行实例管理。
3. 统一 OpenMA 接入。
4. 统一任务调度。
5. 统一事件接收和处理。
6. 统一模型路由。
7. 统一预算控制。
8. 统一成本核算。
9. 统一审批和人工干预。
10. 统一异常处理与执行恢复。

## 1.2 模块划分

系统划分为九个核心模块。

| 模块 | 主要职责 |
|---|---|
| Task Manager | 任务生命周期管理 |
| Execution Manager | 执行实例管理 |
| Dispatcher | 任务调度与执行分发 |
| Runtime Adapter | OpenMA 集成 |
| Event Worker | 运行时事件处理 |
| Model Router | 模型选择与路由 |
| Budget Guard | 预算门禁 |
| Cost Manager | 用量与成本核算 |
| Approval Manager | 人工审核 |

## 1.3 代码目录

```text
cfap/
├── apps/
│   ├── api/
│   │   ├── main.py
│   │   ├── routes/
│   │   ├── dependencies.py
│   │   └── middleware.py
│   │
│   ├── dispatcher/
│   │   └── main.py
│   │
│   └── event_worker/
│       └── main.py
│
├── core/
│   ├── task/
│   ├── execution/
│   ├── state_machine/
│   ├── dispatcher/
│   ├── model_router/
│   ├── budget/
│   ├── cost/
│   ├── approval/
│   └── recovery/
│
├── adapters/
│   ├── runtime/
│   │   ├── base.py
│   │   └── openma/
│   ├── model/
│   └── executor/
│
├── services/
│   ├── event/
│   ├── artifact/
│   ├── usage/
│   └── notification/
│
├── repositories/
│
├── schemas/
│
├── config/
│
├── tests/
│
└── deploy/
```

---

# 第二章 Task Manager 任务管理模块

## 2.1 模块职责

Task Manager 负责业务任务的完整生命周期。

功能：

- 创建任务。
- 查询任务。
- 更新任务信息。
- 提交任务。
- 取消任务。
- 查询任务历史。
- 管理任务优先级。
- 管理任务预算。
- 管理任务审批策略。

Task Manager 不直接调用 OpenMA。

## 2.2 内部接口

```python
class TaskManager:

    def create_task(self, request):
        """创建任务"""
        pass

    def get_task(self, task_id):
        """获取任务"""
        pass

    def list_tasks(self, filters):
        """查询任务列表"""
        pass

    def submit_task(self, task_id):
        """提交任务"""
        pass

    def cancel_task(self, task_id):
        """取消任务"""
        pass

    def update_task(self, task_id, changes):
        """更新任务配置"""
        pass
```

## 2.3 任务创建规则

创建任务时必须完成：

1. 参数验证。
2. Agent 验证。
3. Model 验证。
4. Executor 验证。
5. 预算验证。
6. 审批策略验证。
7. 生成 Task ID。
8. 保存任务。
9. 记录创建事件。

任务创建与提交执行是两个不同操作。

创建任务不代表立即执行。

---

# 第三章 Execution Manager 执行管理模块

## 3.1 模块职责

Execution Manager 管理每一次真实执行。

一个 Task 可以有多个 Execution。

例如：

```text
Task-001
   |
   +-- Execution-001（第一次失败）
   |
   +-- Execution-002（第二次失败）
   |
   +-- Execution-003（第三次成功）
```

每次重试都生成新的 Execution。

## 3.2 内部接口

```python
class ExecutionManager:

    def create_execution(self, task_id):
        pass

    def get_execution(self, execution_id):
        pass

    def list_executions(self, task_id):
        pass

    def update_execution_status(self, execution_id, status):
        pass

    def record_execution_result(self, execution_id, result):
        pass

    def record_execution_error(self, execution_id, error):
        pass

    def cancel_execution(self, execution_id):
        pass

    def recover_execution(self, execution_id):
        pass
```

## 3.3 Execution 创建规则

创建 Execution 时必须保存：

- Task ID。
- Execution 序号。
- Agent ID。
- 模型路由结果。
- Executor ID。
- 输入快照。
- 预算快照。
- 幂等键。
- 创建时间。

执行开始后，输入快照不可直接修改。

---

# 第四章 Dispatcher 调度模块

## 4.1 模块职责

Dispatcher 是系统的任务执行调度器。

采用常驻进程运行，不依赖 cron。

主要职责：

- 获取待执行任务。
- 任务认领。
- 租约管理。
- 并发控制。
- 执行前检查。
- 创建 Execution。
- 调用 Runtime Adapter。
- 监控执行状态。
- 处理执行超时。
- 协调任务恢复。

## 4.2 调度流程

```text
Dispatcher
    |
    v
扫描 queued 任务
    |
    v
申请 Lease
    |
    v
Budget Guard
    |
    v
Model Router
    |
    v
Execution Manager
    |
    v
Runtime Adapter
    |
    v
OpenMA
    |
    v
记录 Runtime ID
    |
    v
等待事件
```

## 4.3 内部接口

```python
class Dispatcher:

    def start(self):
        pass

    def stop(self):
        pass

    def dispatch_once(self):
        pass

    def claim_task(self, task_id):
        pass

    def release_lease(self, task_id):
        pass

    def renew_lease(self, task_id):
        pass

    def handle_timeout(self, execution_id):
        pass

    def reconcile_execution(self, execution_id):
        pass
```

## 4.4 调度策略

首期采用以下规则：

| 维度 | 策略 |
|---|---|
| 优先级 | 高优先级优先 |
| 并发 | 全局并发限制 |
| Agent | 支持 Agent 并发限制 |
| 模型 | 支持模型并发限制 |
| 重试 | 指数退避 |
| 预算 | 执行前检查 |
| 超时 | 按任务配置 |
| 失败 | 根据错误类型决定是否重试 |

任务调度不能仅依据优先级，还必须考虑预算、Agent 可用性和执行资源。

## 4.5 防止重复执行

Dispatcher 调用 OpenMA 前，必须先创建持久化 Execution。

提交请求必须携带稳定幂等键。

如果 Dispatcher 在提交后发生异常，恢复时先查询原 Execution 对应的 OpenMA 运行状态。

只有确认未提交，才允许重新发起。

如果 OpenMA 不支持幂等提交，则必须由 Adapter 建立提交意图记录，并设计提交结果不确定时的对账机制。

---

# 第五章 Runtime Adapter 集成模块

## 5.1 模块职责

Runtime Adapter 是 CFAP 与 OpenMA 之间唯一的正式集成入口。

业务模块不得绕过 Adapter 直接调用 OpenMA。

## 5.2 统一接口

```python
from abc import ABC, abstractmethod

class RuntimeAdapter(ABC):

    @abstractmethod
    def health_check(self):
        pass

    @abstractmethod
    def create_session(self, request):
        pass

    @abstractmethod
    def start_execution(self, request):
        pass

    @abstractmethod
    def get_execution(self, runtime_execution_id):
        pass

    @abstractmethod
    def get_session(self, runtime_session_id):
        pass

    @abstractmethod
    def cancel_execution(self, runtime_execution_id):
        pass

    @abstractmethod
    def list_events(self, runtime_execution_id, cursor=None):
        pass

    @abstractmethod
    def get_usage(self, runtime_execution_id):
        pass
```

注意：`resume_execution` 不作为所有 Runtime 必须实现的基础能力。只有 P0 验证确认 OpenMA 支持某种恢复操作后，才通过能力扩展接口开放。

## 5.3 OpenMA Adapter

OpenMA Adapter 负责：

- 请求数据转换。
- Session ID 映射。
- Execution ID 映射。
- 模型配置转换。
- 工具配置转换。
- 执行状态转换。
- 事件数据转换。
- 错误码转换。
- 用量数据转换。

## 5.4 能力探测

OpenMA Adapter 启动时应获取或验证运行时能力。

建议定义能力集合：

```python
class RuntimeCapabilities:

    session_create: bool
    execution_submit: bool
    execution_cancel: bool
    execution_query: bool
    event_stream: bool
    event_polling: bool
    usage_reporting: bool
    execution_resume: bool
    workspace_persistence: bool
    sandbox_support: bool
```

这些字段是 CFAP 的能力抽象，不代表 OpenMA 已经具备全部能力。

未验证的能力必须标记为 unavailable 或 unknown。

---

# 第六章 Event Worker 事件处理模块

## 6.1 模块职责

Event Worker 负责接收 OpenMA 事件并转化为 CFAP 内部事件。

## 6.2 事件处理接口

```python
class EventWorker:

    def receive_event(self, event):
        pass

    def validate_event(self, event):
        pass

    def persist_event(self, event):
        pass

    def process_event(self, event_id):
        pass

    def retry_failed_event(self, event_id):
        pass

    def reconcile_events(self, execution_id):
        pass
```

## 6.3 事件映射

| OpenMA 事件语义 | CFAP 处理 |
|---|---|
| Session Created | 保存 Session 映射 |
| Execution Started | 更新 Execution 为 running |
| Tool Called | 保存工具调用事件 |
| Tool Completed | 保存工具结果事件 |
| Model Called | 建立用量关联 |
| Model Completed | 处理模型用量 |
| Execution Completed | 更新 Execution 为 completed |
| Execution Failed | 更新 Execution 为 failed |
| Execution Cancelled | 更新 Execution 为 cancelled |

实际事件名称以 P0 确认的 OpenMA 事件协议为准。

## 6.4 事件顺序

Event Worker 必须处理：

- 重复事件。
- 乱序事件。
- 延迟事件。
- 缺失事件。
- 事件处理失败。

不得仅凭一个迟到的事件覆盖更新后的最终状态。

必要时应重新查询 OpenMA 当前 Execution 状态进行对账。

---

# 第七章 Model Router 模型路由模块

## 7.1 模块职责

Model Router 根据任务属性选择合适的模型。

不直接负责模型推理。

## 7.2 路由规则

支持以下路由条件：

| 条件 | 示例 |
|---|---|
| 任务类型 | 编码、分析、总结 |
| 模型能力 | 推理、代码、通用 |
| 成本 | 单次成本、Token 单价 |
| 可用性 | 服务是否可用 |
| 上下文 | 最大上下文长度 |
| 用户指定 | 指定模型优先 |

## 7.3 内部接口

```python
class ModelRouter:

    def select_model(self, task):
        pass

    def validate_model(self, model_id):
        pass

    def get_model_config(self, model_id):
        pass

    def estimate_cost(self, task, model_id):
        pass

    def fallback_model(self, model_id, error):
        pass
```

## 7.4 路由结果

路由结果必须保存：

- Model ID。
- Provider。
- Model Name。
- 路由策略。
- 价格版本。
- 预估成本。
- 选择原因。

模型切换必须产生明确事件，不能静默切换。

---

# 第八章 Budget Guard 预算门禁模块

## 8.1 模块职责

Budget Guard 负责控制任务是否允许进入执行阶段。

检查维度：

- 任务预算。
- 全局预算。
- 模型预算。
- 累计成本。
- 预估执行成本。
- 并发成本风险。

## 8.2 内部接口

```python
class BudgetGuard:

    def check_task_budget(self, task):
        pass

    def check_global_budget(self):
        pass

    def check_model_budget(self, model_id):
        pass

    def estimate_execution_budget(self, task, model):
        pass

    def reserve_budget(self, execution_id):
        pass

    def release_reservation(self, execution_id):
        pass
```

## 8.3 预算处理规则

执行前先检查，再预留预算。

执行结束后：

1. 获取实际用量。
2. 计算实际成本。
3. 落账。
4. 释放未使用预算预留。
5. 更新任务累计成本。

预算预留必须防止并发任务同时通过检查后超额执行。

---

# 第九章 Cost Manager 成本管理模块

## 9.1 模块职责

Cost Manager 负责模型用量和执行成本的统一管理。

## 9.2 内部接口

```python
class CostManager:

    def record_usage(self, usage):
        pass

    def calculate_cost(self, usage):
        pass

    def write_ledger(self, cost):
        pass

    def reconcile_execution_cost(self, execution_id):
        pass

    def get_task_cost(self, task_id):
        pass

    def generate_cost_report(self, filters):
        pass
```

## 9.3 成本数据来源

优先级：

1. 模型提供商实际用量。
2. OpenMA Runtime 返回的用量。
3. CFAP 估算用量。

不同来源必须保留来源标记。

## 9.4 成本报表

首期支持：

- 单任务成本。
- 单次执行成本。
- 单模型成本。
- 单 Agent 成本。
- 每日成本。
- 每周成本。
- 月度成本。

原有周报 CLI 应继续保留，并逐步改为读取统一 Cost Ledger。

---

# 第十章 Approval Manager 审批模块

## 10.1 模块职责

负责执行前审批、执行中审批和执行结果验收。

## 10.2 审批类型

| 类型 | 说明 |
|---|---|
| pre_execution | 执行前审核 |
| tool_permission | 高风险工具调用审批 |
| execution_checkpoint | 执行过程中的审核 |
| final_acceptance | 执行结果验收 |

## 10.3 内部接口

```python
class ApprovalManager:

    def create_approval(self, task_id, approval_type):
        pass

    def approve(self, approval_id, reviewer):
        pass

    def reject(self, approval_id, reviewer, reason):
        pass

    def get_approval(self, approval_id):
        pass

    def list_pending_approvals(self):
        pass
```

如果 OpenMA 不支持暂停执行并等待审批，则执行中审批只能在可控的执行边界实现，不能假设任意工具调用都能被暂停。

---

# 第十一章 对外 API 设计

## 11.1 API 规范

统一前缀：

`/api/v1`

采用 JSON。

所有响应包含：

- code。
- message。
- data。
- request_id。

错误响应必须保留稳定错误码。

## 11.2 Task API

| 方法 | 路径 | 功能 |
|---|---|---|
| POST | /tasks | 创建任务 |
| GET | /tasks | 查询任务列表 |
| GET | /tasks/{task_id} | 查询任务 |
| PATCH | /tasks/{task_id} | 更新任务 |
| POST | /tasks/{task_id}/submit | 提交任务 |
| POST | /tasks/{task_id}/cancel | 取消任务 |
| GET | /tasks/{task_id}/events | 查询任务事件 |

## 11.3 Execution API

| 方法 | 路径 | 功能 |
|---|---|---|
| GET | /executions | 查询执行列表 |
| GET | /executions/{id} | 查询执行详情 |
| GET | /tasks/{id}/executions | 查询任务执行历史 |
| POST | /executions/{id}/cancel | 取消执行 |
| POST | /executions/{id}/reconcile | 触发执行对账 |
| GET | /executions/{id}/events | 查询执行事件 |

恢复接口只有在上游能力验证通过后开放。

## 11.4 Agent API

| 方法 | 路径 | 功能 |
|---|---|---|
| POST | /agents | 创建 Agent 配置 |
| GET | /agents | 查询 Agent |
| GET | /agents/{id} | 查询 Agent 详情 |
| PATCH | /agents/{id} | 修改 Agent 配置 |
| POST | /agents/{id}/disable | 禁用 Agent |

## 11.5 Model API

| 方法 | 路径 | 功能 |
|---|---|---|
| POST | /models | 新增模型 |
| GET | /models | 查询模型 |
| GET | /models/{id} | 查询模型 |
| PATCH | /models/{id} | 修改模型配置 |
| POST | /models/{id}/health | 检查模型可用性 |

## 11.6 Cost API

| 方法 | 路径 | 功能 |
|---|---|---|
| GET | /costs/tasks/{id} | 查询任务成本 |
| GET | /costs/executions/{id} | 查询执行成本 |
| GET | /costs/summary | 成本汇总 |
| GET | /costs/ledger | 成本明细 |
| GET | /usages | 模型用量 |

## 11.7 Approval API

| 方法 | 路径 | 功能 |
|---|---|---|
| GET | /approvals | 查询审批 |
| GET | /approvals/{id} | 审批详情 |
| POST | /approvals/{id}/approve | 通过 |
| POST | /approvals/{id}/reject | 拒绝 |

---

# 第十二章 API 数据结构规范

## 12.1 创建任务请求

```json
{
  "title": "任务标题",
  "description": "任务内容",
  "task_type": "coding",
  "agent_id": "uuid",
  "model_id": "uuid",
  "executor_id": "uuid",
  "priority": 5,
  "budget_limit": 1.0,
  "timeout_seconds": 1800,
  "approval_policy": {
    "pre_execution": false,
    "final_acceptance": true
  },
  "metadata": {}
}
```

## 12.2 创建任务响应

```json
{
  "code": 0,
  "message": "success",
  "data": {
    "task_id": "uuid",
    "task_code": "CFAP-TASK-000001",
    "status": "draft"
  },
  "request_id": "uuid"
}
```

## 12.3 Execution 查询响应

```json
{
  "code": 0,
  "message": "success",
  "data": {
    "execution_id": "uuid",
    "task_id": "uuid",
    "status": "running",
    "runtime_type": "openma",
    "runtime_execution_id": "runtime-id",
    "model": "qwen3",
    "started_at": "2026-12-29T10:00:00Z"
  },
  "request_id": "uuid"
}
```

以上 JSON 均为接口结构示例，实际字段由 Pydantic Schema 统一校验。

---

# 第十三章 错误码设计

## 13.1 错误码分类

| 错误码范围 | 分类 |
|---|---|
| 10000-10999 | 通用错误 |
| 11000-11999 | Task 错误 |
| 12000-12999 | Execution 错误 |
| 13000-13999 | Runtime 错误 |
| 14000-14999 | Model 错误 |
| 15000-15999 | Budget 错误 |
| 16000-16999 | Cost 错误 |
| 17000-17999 | Approval 错误 |
| 18000-18999 | Storage 错误 |

## 13.2 典型错误

| 错误码 | 含义 |
|---|---|
| 10001 | 参数无效 |
| 10002 | 资源不存在 |
| 10003 | 操作冲突 |
| 11001 | 任务状态不允许 |
| 11002 | 任务已取消 |
| 12001 | 执行不存在 |
| 12002 | 执行超时 |
| 13001 | Runtime 不可用 |
| 13002 | Runtime 提交失败 |
| 13003 | Runtime 状态未知 |
| 14001 | 模型不可用 |
| 14002 | 模型调用失败 |
| 15001 | 任务预算不足 |
| 15002 | 全局预算超限 |
| 16001 | 用量数据无效 |
| 16002 | 成本落账失败 |
| 17001 | 审批未完成 |
| 18001 | 数据库不可用 |

---

# 第十四章 安全与权限接口

## 14.1 认证

API 必须具备认证机制。

首期可以使用 API Key。

API Key 应支持：

- 独立生成。
- 撤销。
- 权限范围。
- 过期时间。
- 操作审计。

## 14.2 权限角色

| 角色 | 权限 |
|---|---|
| Admin | 全部管理权限 |
| Operator | 任务和执行管理 |
| Reviewer | 审批 |
| ReadOnly | 查询 |
| Service | 服务间调用 |

## 14.3 高风险操作

以下操作必须记录审计日志：

- 执行取消。
- 执行重试。
- 审批通过。
- 审批拒绝。
- 模型配置修改。
- 预算修改。
- Agent 配置修改。
- 执行器权限修改。
- 成本冲正。

---

# 第十五章 测试与验收标准

## 15.1 模块单元测试

- [ ] Task Manager 单元测试。
- [ ] Execution Manager 单元测试。
- [ ] Dispatcher 单元测试。
- [ ] Runtime Adapter 单元测试。
- [ ] Event Worker 单元测试。
- [ ] Model Router 单元测试。
- [ ] Budget Guard 单元测试。
- [ ] Cost Manager 单元测试。
- [ ] Approval Manager 单元测试。

## 15.2 API 测试

- [ ] Task API 创建和查询。
- [ ] Task API 状态变更。
- [ ] Execution API 查询。
- [ ] Agent API 配置管理。
- [ ] Model API 配置管理。
- [ ] Cost API 成本查询。
- [ ] Approval API 审批。
- [ ] API 认证和权限控制。

## 15.3 集成测试

- [ ] Flow 可以通过 Dispatcher 分发任务。
- [ ] Adapter 可以提交 OpenMA 执行。
- [ ] OpenMA 事件能够进入 Event Worker。
- [ ] 执行状态能够同步回 Flow。
- [ ] 模型用量能够进入 Cost Manager。
- [ ] 预算门禁能够阻止超预算任务。
- [ ] 失败任务能够创建新 Execution 重试。
- [ ] 重复请求不会产生重复执行。

## 15.4 故障测试

- [ ] OpenMA 不可用时任务不会丢失。
- [ ] Dispatcher 重启后任务可以继续处理。
- [ ] Event Worker 重启后未处理事件可以恢复。
- [ ] PostgreSQL 重启后数据完整。
- [ ] Runtime 状态未知时不会盲目重复提交。
- [ ] 成本落账失败后能够补偿处理。

---

# 第十六章 开发约束

1. 所有业务模块必须通过 Service 层调用。
2. 所有数据库访问必须经过 Repository 层。
3. OpenMA 请求必须经过 Runtime Adapter。
4. 状态更新必须经过 State Machine。
5. 成本写入必须经过 Cost Manager。
6. 预算判断必须经过 Budget Guard。
7. 所有外部请求必须具备超时。
8. 所有可重试请求必须具备幂等保护。
9. 所有执行事件必须持久化。
10. 所有关键操作必须保留审计记录。
11. 未验证的 OpenMA 能力不得写成强制依赖。
12. 不能通过伪造 Runtime 返回值使集成测试通过。

---

# 第十七章 后续文档衔接

本文件确定 CFAP 核心模块和接口规范。

下一份：

**CFAP-04《部署运维、安全与故障恢复设计 V1.0》**

主要确定：

- Docker Compose 部署。
- PostgreSQL 持久化。
- OpenMA Runtime 部署。
- Ollama 部署。
- 环境变量与密钥。
- 目录和文件权限。
- 日志与监控。
- 数据库备份。
- 故障恢复。
- 执行中断处理。
- 版本升级。
- 运维验收。

---

**文档结束**

**CFAP-03 V1.0：通过统一模块接口、API 规范、Runtime Adapter 和事件处理机制，实现 Flow 控制平面与 OpenMA 执行运行时之间的标准化集成。**
