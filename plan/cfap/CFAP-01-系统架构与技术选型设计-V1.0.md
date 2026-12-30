
# CollabFlow Agent Platform（CFAP）
## 系统架构与技术选型设计 V1.0

| 项目属性 | 内容 |
|---|---|
| 项目名称 | CollabFlow Agent Platform |
| 文档编号 | CFAP-01 |
| 文档版本 | V1.0 |
| 文档类型 | 系统架构与技术选型设计 |
| 上位文档 | CFAP-00 项目总体设计与需求规格书 |
| 基础执行框架 | OpenMA（以 P0 验证结果为准） |
| 控制平面 | Flow |
| 集成方式 | 独立服务 + API Adapter |
| 部署方式 | Linux + Docker Compose |

---

# 第一章 架构设计原则

## 1.1 总体原则

系统采用控制平面与执行运行时分离的架构。

Flow 负责任务业务管理和执行治理，OpenMA 负责 Agent 实际运行，CFAP Adapter 负责两者之间的通信、状态同步和执行协调。

遵循以下原则：

1. 控制平面与执行运行时独立部署。
2. 优先通过 API 和 SDK 集成。
3. 不直接修改 OpenMA 核心代码。
4. 任务业务状态以 Flow 为准。
5. Agent 运行状态以 OpenMA 为准。
6. 执行事件必须持久化后再处理。
7. 所有跨服务请求具备幂等标识。
8. 核心服务不依赖人工触发或 cron 心跳。
9. 首期支持单机部署，架构预留多机扩展能力。
10. 所有外部接口必须具备超时、错误处理和重试策略。

## 1.2 架构目标

需要解决原有 Flow 的以下问题：

| 原有问题 | 新架构解决方式 |
|---|---|
| reasonix 执行链断裂 | 使用 OpenMA Agent Runtime |
| cron pump 停止 | 建设常驻 Dispatcher |
| 任务状态与执行过程耦合 | Flow 与 OpenMA 职责分离 |
| 执行中断无法可靠恢复 | Session 恢复与执行对账 |
| 多执行器维护困难 | 统一 Adapter 接口 |
| 成本和执行数据分散 | 统一 Usage 与 Cost Ledger |
| 状态重复写入 | 事件同步与唯一状态权威 |

---

# 第二章 总体服务架构

## 2.1 服务组成

系统分为以下服务。

| 服务 | 技术 | 职责 |
|---|---|---|
| Flow Core | Python | 任务控制、状态机、预算、成本 |
| CFAP API | Python | 对外统一接口 |
| CFAP Dispatcher | Python | 获取任务、执行分发、租约管理 |
| CFAP Adapter | Python | OpenMA API 封装与协议转换 |
| CFAP Event Worker | Python | 事件接收、持久化、状态同步 |
| OpenMA Runtime | TypeScript / Node.js | Agent 执行与 Session 管理 |
| OpenMA Database | 按上游支持 | 保存 OpenMA 原生数据 |
| CFAP Database | PostgreSQL | 保存 Flow 和 CFAP 业务数据 |
| Ollama | Ollama | 本地模型服务 |
| Docker Sandbox | Docker | 受控执行环境 |

以上为逻辑服务划分。部署初期允许将 CFAP API、Dispatcher、Adapter 和 Event Worker 合并为一个 Python 服务进程中的不同模块，但代码职责必须保持独立。

## 2.2 服务拓扑

```text
                    User / CLI
                        |
                        v
                +----------------+
                |    CFAP API    |
                +----------------+
                        |
                        v
                +----------------+
                |   Flow Core    |
                |                |
                | Task Manager   |
                | State Machine  |
                | Budget Guard   |
                | Model Router   |
                | Cost Ledger    |
                +----------------+
                        |
                        v
                +----------------+
                |  Dispatcher    |
                |                |
                | Task Polling   |
                | Lease Manager  |
                | Retry Manager  |
                +----------------+
                        |
                        v
                +----------------+
                | CFAP Adapter   |
                |                |
                | OpenMA Client  |
                | Session Mapper |
                | Request Mapper |
                +----------------+
                        |
                        v
                +----------------+
                | OpenMA Runtime |
                |                |
                | Agent          |
                | Session        |
                | Execution      |
                | Tools          |
                | Sandbox        |
                +----------------+
                        |
              +---------+---------+
              |                   |
              v                   v
         Ollama / API         Docker Sandbox
              |
              v
          Model Usage

OpenMA Events
      |
      v
CFAP Event Worker
      |
      v
Event Store
      |
      v
Flow State Machine / Cost Ledger
```

## 2.3 部署原则

首期采用 Docker Compose。

所有服务可以在一台 Linux 主机上运行。

部署时应将以下资源分开管理：

- CFAP 应用容器。
- OpenMA 应用容器。
- 数据库持久化卷。
- Agent 工作目录。
- 执行产物目录。
- 模型缓存目录。
- 日志目录。
- 密钥配置。

不能将数据库文件、Session 数据或 Agent 工作目录仅存放在容器临时文件系统中。

---

# 第三章 核心服务设计

## 3.1 Flow Core

Flow Core 是整个系统的业务控制中心。

保留原有核心能力：

- 任务状态机。
- 任务队列。
- 任务优先级。
- 模型路由。
- 预算门禁。
- 成本核算。
- 任务台账。
- 审批逻辑。
- 任务归档。

新增能力：

- OpenMA 执行状态映射。
- Session 关联管理。
- Execution 记录。
- 外部事件处理接口。
- 执行恢复协调。
- 任务对账。

Flow 不直接管理 Agent 内部执行细节。

## 3.2 CFAP API

提供统一的外部调用入口。

首期接口类别：

| 接口类别 | 功能 |
|---|---|
| Task API | 创建、查询、取消任务 |
| Execution API | 查询执行状态 |
| Approval API | 审批和拒绝任务 |
| Model API | 模型配置管理 |
| Usage API | 查询模型用量 |
| Cost API | 查询任务成本 |
| Health API | 服务健康检查 |

接口应采用统一的 JSON 数据结构。

所有 API 必须具备输入验证、错误码、请求追踪 ID 和操作日志。

## 3.3 Dispatcher

Dispatcher 是新架构最重要的新增组件之一。

它取代原来的 cron pump，负责持续消费待执行任务。

### 核心职责

1. 获取符合执行条件的任务。
2. 获取任务执行租约。
3. 执行预算检查。
4. 选择执行器。
5. 请求 CFAP Adapter 创建执行实例。
6. 记录执行关联关系。
7. 监控执行超时。
8. 协调失败重试。
9. 检查异常遗留任务。

### 运行模式

Dispatcher 采用常驻进程。

建议初期单实例运行，后续允许多个实例并发工作。

多实例运行时必须使用数据库事务和租约机制避免重复认领任务。

### 任务认领流程

```text
Dispatcher 启动
      |
      v
获取待执行任务
      |
      v
申请任务租约
      |
      v
检查任务状态
      |
      v
执行预算门禁
      |
      v
生成 Execution ID
      |
      v
提交 OpenMA
      |
      v
记录 Session ID
      |
      v
进入执行监控
```

任务租约必须包含：

- Task ID。
- Lease Owner。
- Lease Token。
- Lease Expiration。
- Heartbeat Time。

租约续期失败时，当前 Dispatcher 不得继续启动新的执行操作。

对已经提交到 OpenMA 的任务，必须先通过 Execution ID 和幂等键确认其真实执行状态，不能简单重新提交。

## 3.4 CFAP Adapter

Adapter 负责屏蔽 OpenMA API 的具体差异。

Flow 不应该直接依赖 OpenMA 的内部数据结构。

建议接口：

```python
class AgentRuntimeAdapter:

    def create_session(self, task):
        pass

    def start_execution(self, execution):
        pass

    def get_execution(self, execution_id):
        pass

    def get_session(self, session_id):
        pass

    def cancel_execution(self, execution_id):
        pass

    def resume_execution(self, execution_id):
        pass

    def list_events(self, execution_id, cursor=None):
        pass

    def get_usage(self, execution_id):
        pass
```

以上为 CFAP 内部接口设计示意，具体方法应根据 P0 阶段确认的 OpenMA API 能力确定。

禁止在业务代码中直接散布 OpenMA HTTP 请求。

## 3.5 Event Worker

Event Worker 负责接收和处理执行事件。

事件类型至少包括：

- Session Created。
- Execution Started。
- Execution Progress。
- Tool Called。
- Tool Completed。
- Model Called。
- Model Completed。
- Execution Completed。
- Execution Failed。
- Execution Cancelled。
- Usage Reported。

事件处理流程：

```text
接收事件
   |
   v
校验事件格式
   |
   v
检查事件唯一 ID
   |
   v
写入持久化事件表
   |
   v
确认接收成功
   |
   v
异步消费事件
   |
   v
更新 Execution 状态
   |
   v
同步 Flow Task 状态
   |
   v
更新 Usage / Cost
```

如果 OpenMA 不提供满足要求的事件推送机制，则采用有游标的轮询方式。

事件处理必须支持：

- 重复事件去重。
- 乱序事件处理。
- 事件重放。
- 处理失败重试。
- 未处理事件查询。

---

# 第四章 OpenMA 集成设计

## 4.1 集成方式

采用独立服务集成。

CFAP 通过 OpenMA 提供的正式 API 或 SDK 访问执行能力。

不直接依赖其内部数据库表结构。

不允许通过修改 OpenMA 数据库记录的方式控制 Agent 执行。

## 4.2 Agent 管理

CFAP 维护业务侧 Agent 配置。

OpenMA 负责实际 Agent 实例管理。

业务配置包括：

- Agent ID。
- Agent Name。
- Agent 类型。
- 模型策略。
- 工具集合。
- Sandbox 策略。
- 执行超时。
- 权限等级。

OpenMA 原生 Agent ID 应与 CFAP Agent ID 建立映射关系。

## 4.3 Session 管理

一个 Task 可以对应多个 Execution。

一个 Execution 可以对应一个或多个运行时 Session，具体关系由实际执行路径决定。

CFAP 必须保存：

- Task ID。
- Execution ID。
- OpenMA Agent ID。
- OpenMA Session ID。
- 创建时间。
- 最后活动时间。
- 当前状态。

不得将 Session ID 直接当作业务 Task ID。

## 4.4 模型接入

模型配置由 Flow 统一管理。

模型请求实际由 OpenMA 执行环境调用。

首期支持：

| 类型 | 方案 |
|---|---|
| 本地模型 | Ollama |
| 云端模型 | OpenAI 兼容 API |
| 自定义端点 | 通过模型适配配置 |

必须验证：

- 模型调用是否成功。
- 模型路由是否生效。
- 请求超时。
- Token 统计。
- 错误响应。
- 上下文长度。
- 模型名称映射。

如果 OpenMA 不支持某个模型提供商，应优先使用兼容接口或自定义 Provider Adapter。

## 4.5 Sandbox

所有可能执行不可信代码的任务必须进入受控环境。

首期使用 Docker Sandbox。

基础限制：

- 不默认使用 privileged 模式。
- 限制 CPU 和内存。
- 限制容器执行时间。
- 控制文件挂载。
- 控制网络访问。
- 敏感凭证不直接暴露给执行环境。
- 任务结束后按保留策略清理容器。

对于普通模型推理任务，不强制要求每次调用都创建独立 Docker 容器。

---

# 第五章 数据库与持久化技术选型

## 5.1 数据库分工

采用逻辑隔离的数据存储方案。

| 数据库 | 主要用途 |
|---|---|
| CFAP PostgreSQL | 任务、执行记录、租约、事件、成本和审核 |
| OpenMA 原生存储 | Agent、Session、运行时内部数据 |
| 文件存储 | 工作区、日志、执行产物和附件 |

两个系统不共享内部数据库表。

如果 P0 验证确认 OpenMA 仅支持其他持久化方式，则按上游要求部署其原生存储，不强行改造。

## 5.2 数据库选型

首期建议 PostgreSQL 作为 CFAP 主数据库。

原因：

- 支持事务。
- 支持行级锁。
- 支持多实例 Dispatcher。
- 支持 JSONB。
- 适合任务租约与事件存储。
- 便于后续扩展。

SQLite 可以用于 P0 技术验证或单元测试，但不作为正式多实例 Dispatcher 的共享任务存储。

## 5.3 文件存储

建议采用统一目录：

```text
cfap-data/
├── workspaces/
│   └── {task_id}/
├── artifacts/
│   └── {task_id}/
├── logs/
│   └── {execution_id}/
├── backups/
└── cache/
```

实际 OpenMA 工作目录与 CFAP 产物目录之间通过明确的挂载和导出规则关联。

---

# 第六章 模型路由与成本管理架构

## 6.1 模型路由

Flow 负责模型选择策略。

路由维度包括：

- 任务类型。
- 模型能力。
- 成本预算。
- 模型可用性。
- 上下文要求。
- 用户指定偏好。

路由结果必须固化到 Execution 记录中。

执行开始后，除非进入明确的模型切换流程，不得静默更换模型。

## 6.2 预算门禁

执行流程必须满足：

```text
任务进入调度
     |
     v
读取任务预算
     |
     v
检查全局预算
     |
     v
检查模型预算
     |
     v
检查历史成本
     |
     v
预算允许？
  /       \
否         是
|          |
拒绝       创建执行
```

## 6.3 成本核算

成本系统独立于 OpenMA。

OpenMA 提供实际模型调用信息，CFAP 负责：

- 用量标准化。
- 价格匹配。
- 成本计算。
- 去重落账。
- 汇总统计。

必须区分：

- 实际 Token 用量。
- 估算 Token 用量。
- 无法获取用量。

不得将三者混为一类。

---

# 第七章 服务通信与异常处理

## 7.1 通信方式

首期采用 HTTP API。

主要通信关系：

| 调用方 | 接收方 | 通信方式 |
|---|---|---|
| CLI | CFAP API | HTTP |
| CFAP API | Flow Core | 内部调用 |
| Dispatcher | CFAP Adapter | 内部调用 |
| Adapter | OpenMA | HTTP / SDK |
| Event Worker | OpenMA | 事件接口或轮询 |
| Event Worker | Flow Core | 内部调用 |
| Flow Core | PostgreSQL | SQL |

## 7.2 超时和重试

所有跨服务调用必须设置超时。

重试必须遵循：

1. 仅对可重试错误执行重试。
2. 采用指数退避。
3. 设置最大重试次数。
4. 保留原始错误。
5. 记录每次重试。
6. 不允许无限重试。
7. 不得对非幂等请求进行无保护重试。

## 7.3 服务异常处理

| 异常 | 处理方式 |
|---|---|
| Flow 不可用 | Dispatcher 暂停领取新任务 |
| OpenMA 不可用 | 保留任务，等待恢复 |
| Ollama 不可用 | 根据策略重试或失败 |
| PostgreSQL 不可用 | 停止新的任务认领 |
| Event Worker 停止 | 事件保留，恢复后继续消费 |
| Dispatcher 停止 | 租约过期后重新认领 |
| Agent 执行失败 | 写入执行结果并按策略重试 |

所有恢复操作都必须先检查原 Execution 状态。

---

# 第八章 部署架构

## 8.1 推荐部署方式

采用 Docker Compose。

服务包括：

```text
cfap-api
cfap-dispatcher
cfap-event-worker
cfap-postgres
openma-runtime
openma-storage
ollama
```

其中 OpenMA Storage 的具体实现以 P0 确认的上游存储方案为准。

## 8.2 目录结构

建议 CFAP 自有仓库：

```text
cfap/
├── apps/
│   ├── api/
│   ├── dispatcher/
│   └── event-worker/
│
├── core/
│   ├── flow/
│   ├── task/
│   ├── execution/
│   ├── budget/
│   └── cost/
│
├── adapters/
│   ├── openma/
│   ├── models/
│   └── executors/
│
├── storage/
│   ├── repositories/
│   └── migrations/
│
├── config/
│   ├── models.yaml
│   ├── executors.yaml
│   └── pricing.yaml
│
├── deploy/
│   ├── docker/
│   └── compose.yaml
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── smoke/
│
├── scripts/
├── docs/
└── README.md
```

该目录为目标结构，最终需要根据原有 Flow 仓库实际组织情况决定是否直接迁移或采用双仓库管理。

## 8.3 配置管理

所有环境配置与代码分离。

配置包括：

- 数据库连接。
- OpenMA 服务地址。
- Ollama 服务地址。
- 模型参数。
- 执行器参数。
- 预算参数。
- 日志等级。
- 超时参数。

敏感信息通过环境变量或专门的密钥管理机制注入。

---

# 第九章 技术选型汇总

| 技术领域 | 选型 | 说明 |
|---|---|---|
| Agent Runtime | OpenMA | 上游执行基础框架 |
| 控制平面 | Flow | 复用原有 Python 系统 |
| API | FastAPI | CFAP 接口服务 |
| 数据库 | PostgreSQL | 业务数据和事件数据 |
| ORM | SQLAlchemy | Python 数据访问 |
| 数据迁移 | Alembic | 数据库版本管理 |
| 调度 | 自研 Dispatcher | 数据库租约与任务认领 |
| 本地模型 | Ollama | 本地推理 |
| 云端模型 | OpenAI 兼容接口 | 多模型扩展 |
| 沙箱 | Docker | 受控执行 |
| 部署 | Docker Compose | 单机自托管 |
| 测试 | pytest / unittest | 自动化测试 |
| CI | GitHub Actions | 持续集成 |

具体版本号必须在 P0 阶段根据上游兼容矩阵和实际测试锁定。

---

# 第十章 架构验收标准

## 10.1 服务架构验收

- [ ] Flow 与 OpenMA 可以独立启动。
- [ ] CFAP Adapter 可以连接 OpenMA。
- [ ] Dispatcher 可以持续运行。
- [ ] Event Worker 可以独立运行。
- [ ] 服务之间通过明确接口通信。
- [ ] 服务异常不会导致其他服务数据丢失。

## 10.2 执行集成验收

- [ ] 可以创建 Agent。
- [ ] 可以创建 Session。
- [ ] 可以提交执行请求。
- [ ] 可以获取执行事件。
- [ ] 可以获取执行结果。
- [ ] 可以查询模型用量。
- [ ] 可以取消支持取消的执行任务。
- [ ] 可以恢复支持恢复的执行任务。

## 10.3 调度验收

- [ ] Dispatcher 不依赖 cron。
- [ ] 支持任务租约。
- [ ] 支持租约续期。
- [ ] 支持过期任务重新认领。
- [ ] 支持最大并发限制。
- [ ] 支持失败重试。
- [ ] 支持幂等执行。

## 10.4 数据验收

- [ ] CFAP 与 OpenMA 数据独立持久化。
- [ ] Task、Execution、Session 关系正确。
- [ ] 事件可以持久化。
- [ ] 重复事件能够去重。
- [ ] 成本数据可以追溯。
- [ ] 文件和执行产物不会随容器删除而丢失。

## 10.5 部署验收

- [ ] Docker Compose 可以完成部署。
- [ ] 所有必要数据具备持久化卷。
- [ ] 服务具备健康检查。
- [ ] 服务能够自动重启。
- [ ] 配置与密钥分离。
- [ ] 数据库备份与恢复可用。

---

# 第十一章 后续设计文档衔接

本文件确定系统服务边界、通信关系、技术选型和部署架构。

后续文档按以下顺序展开：

| 文档 | 主要内容 |
|---|---|
| CFAP-02 | 数据模型、数据库表、状态机、租约、事件与成本账本 |
| CFAP-03 | API、Adapter、Dispatcher、Event Worker 的具体接口与模块实现 |
| CFAP-04 | 部署、运维、安全、备份、故障恢复 |
| CFAP-05 | 开发顺序、阶段交付、测试方案和最终验收 |

后续文档不得重复定义本文件已经确定的服务职责。

如果 P0 技术验证发现 OpenMA 实际接口与设计不一致，必须以实际可用接口为准，更新相关设计。

---

**文档结束**

**CFAP-01 V1.0：通过 Flow 控制平面、CFAP 集成层与 OpenMA Agent Runtime 的分层协作，构建可扩展、可恢复、可治理的本地 Agent 执行架构。**
