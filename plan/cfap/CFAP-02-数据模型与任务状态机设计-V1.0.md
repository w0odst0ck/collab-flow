
# CollabFlow Agent Platform（CFAP）
## 数据模型与任务状态机设计 V1.0

| 项目属性 | 内容 |
|---|---|
| 项目名称 | CollabFlow Agent Platform |
| 文档编号 | CFAP-02 |
| 文档版本 | V1.0 |
| 文档类型 | 数据模型与任务状态机设计 |
| 上位文档 | CFAP-00、CFAP-01 |
| 主数据库 | PostgreSQL |
| 数据访问 | SQLAlchemy |
| 数据迁移 | Alembic |
| 数据管理原则 | 业务数据与运行时数据分离 |

---

# 第一章 数据模型总体设计

## 1.1 设计目标

本项目需要建立统一的数据管理体系，解决以下问题：

1. 任务、执行实例和 Agent Session 之间的关系。
2. Flow 与 OpenMA 之间的状态映射。
3. 多次执行和失败重试的数据保存。
4. Dispatcher 任务认领和租约管理。
5. 执行事件的持久化、去重和重放。
6. 模型调用用量及成本记录。
7. 人工审批和执行结果的关联。
8. 服务异常后的数据恢复。

数据库设计必须保证：

- 任务数据持久化。
- 执行记录不可随意覆盖。
- 事件可以重复接收但不能重复处理。
- 成本记录可以独立审计。
- 任务状态具备明确的转换规则。
- 所有执行记录可以追溯到原始任务。

## 1.2 数据管理原则

采用 CFAP 自有数据库与 OpenMA 原生存储分离的方案。

| 数据类别 | 存储位置 | 管理方 |
|---|---|---|
| Task | CFAP PostgreSQL | Flow |
| Execution | CFAP PostgreSQL | Flow |
| Agent 配置 | CFAP PostgreSQL | Flow |
| Session 映射 | CFAP PostgreSQL | CFAP |
| 任务租约 | CFAP PostgreSQL | Dispatcher |
| 执行事件 | CFAP PostgreSQL | Event Worker |
| 模型用量 | CFAP PostgreSQL | CFAP |
| 成本账本 | CFAP PostgreSQL | Flow |
| 审批记录 | CFAP PostgreSQL | Flow |
| Agent 内部运行数据 | OpenMA 原生存储 | OpenMA |
| 工作区和产物 | 文件存储 | CFAP / OpenMA |

禁止直接依赖 OpenMA 内部数据库表作为 CFAP 的业务数据来源。

## 1.3 数据实体总览

系统由以下核心实体组成：

| 实体 | 表名 | 说明 |
|---|---|---|
| 任务 | tasks | 业务任务 |
| 执行记录 | executions | 每次任务执行 |
| Agent | agents | Agent 配置 |
| Session 映射 | agent_sessions | Flow 与 OpenMA Session 关联 |
| 模型配置 | models | 模型信息 |
| 执行器配置 | executors | 执行器信息 |
| 任务事件 | task_events | 业务状态事件 |
| 执行事件 | execution_events | 运行时事件 |
| 任务租约 | task_leases | Dispatcher 认领信息 |
| 模型用量 | model_usages | Token 与调用信息 |
| 成本账本 | cost_ledger | 实际成本记录 |
| 审批记录 | approvals | 人工审核 |
| 执行产物 | artifacts | 文件和结果 |
| 系统配置 | system_configs | 系统参数 |

---

# 第二章 核心实体关系设计

## 2.1 ER 关系

```text
                  agents
                    |
                    | 1:N
                    v
                  tasks
                    |
          +---------+---------+
          |         |         |
          v         v         v
      executions  approvals  task_events
          |
          |
     +----+----------------+
     |         |           |
     v         v           v
agent_sessions execution_events model_usages
     |                       |
     |                       v
     |                   cost_ledger
     |
     v
  OpenMA Session

executions
     |
     v
  artifacts

tasks
     |
     v
 task_leases

models
     |
     +---- executions
     |
     +---- model_usages

executors
     |
     v
 executions
```

## 2.2 关系约束

| 关系 | 类型 | 约束 |
|---|---|---|
| Agent → Task | 1:N | 一个 Agent 可以执行多个任务 |
| Task → Execution | 1:N | 一个任务可以有多次执行 |
| Task → Approval | 1:N | 一个任务可以有多次审批 |
| Task → TaskEvent | 1:N | 每次状态变化都可以产生事件 |
| Execution → Session | 1:N | 一次执行可关联多个 Session |
| Execution → ExecutionEvent | 1:N | 每次执行有独立事件记录 |
| Execution → ModelUsage | 1:N | 一次执行可以产生多次模型调用 |
| ModelUsage → CostLedger | 1:N | 一个用量记录可以对应多个计价明细 |
| Execution → Artifact | 1:N | 一次执行可以产生多个产物 |

以上关系为 CFAP 业务模型，不要求 OpenMA 内部数据结构与其完全一致。

---

# 第三章 数据库表设计

## 3.1 tasks：任务主表

保存业务任务的完整信息。

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_code | VARCHAR(64) | 可读任务编号 |
| title | VARCHAR(255) | 任务标题 |
| description | TEXT | 任务描述 |
| task_type | VARCHAR(64) | 任务类型 |
| status | VARCHAR(32) | 业务状态 |
| priority | INTEGER | 优先级 |
| agent_id | UUID | Agent ID |
| model_id | UUID | 指定模型，可为空 |
| executor_id | UUID | 执行器 ID |
| budget_limit | NUMERIC(18,8) | 任务预算 |
| actual_cost | NUMERIC(18,8) | 累计成本 |
| max_retries | INTEGER | 最大重试次数 |
| retry_count | INTEGER | 已重试次数 |
| timeout_seconds | INTEGER | 执行超时 |
| approval_policy | JSONB | 审批策略 |
| execution_config | JSONB | 执行配置 |
| metadata | JSONB | 扩展属性 |
| created_at | TIMESTAMPTZ | 创建时间 |
| updated_at | TIMESTAMPTZ | 更新时间 |
| started_at | TIMESTAMPTZ | 首次开始时间 |
| completed_at | TIMESTAMPTZ | 完成时间 |

约束：

- `id` 为主键。
- `task_code` 唯一。
- `status` 必须符合状态枚举。
- `budget_limit` 不得小于零。
- `retry_count` 不得大于 `max_retries`。
- 已进入执行状态的任务不得随意修改执行配置。

## 3.2 executions：执行记录表

每次真正发起执行，都生成独立 Execution。

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| execution_code | VARCHAR(64) | 执行编号 |
| task_id | UUID | 所属任务 |
| execution_no | INTEGER | 任务内执行序号 |
| status | VARCHAR(32) | 执行状态 |
| runtime_type | VARCHAR(32) | 运行时类型 |
| runtime_execution_id | VARCHAR(255) | OpenMA 执行 ID |
| agent_id | UUID | Agent ID |
| model_id | UUID | 实际使用模型 |
| executor_id | UUID | 执行器 |
| idempotency_key | VARCHAR(128) | 幂等键 |
| input_snapshot | JSONB | 执行输入快照 |
| output | JSONB | 执行结果 |
| error_code | VARCHAR(64) | 错误代码 |
| error_message | TEXT | 错误信息 |
| retry_of | UUID | 原执行记录 |
| estimated_cost | NUMERIC(18,8) | 预估成本 |
| actual_cost | NUMERIC(18,8) | 实际成本 |
| started_at | TIMESTAMPTZ | 开始时间 |
| finished_at | TIMESTAMPTZ | 结束时间 |
| created_at | TIMESTAMPTZ | 创建时间 |

关键约束：

1. `(task_id, execution_no)` 唯一。
2. `idempotency_key` 唯一。
3. Execution 创建后不得删除。
4. 已完成的 Execution 不得覆盖为新的执行记录。
5. 重试必须创建新 Execution。
6. `retry_of` 用于建立执行重试关系。

## 3.3 agents：Agent 配置表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| name | VARCHAR(128) | Agent 名称 |
| agent_type | VARCHAR(64) | Agent 类型 |
| runtime_type | VARCHAR(32) | 运行时 |
| runtime_agent_id | VARCHAR(255) | OpenMA Agent ID |
| default_model_id | UUID | 默认模型 |
| system_prompt | TEXT | 系统提示词 |
| tool_config | JSONB | 工具配置 |
| sandbox_config | JSONB | 沙箱配置 |
| enabled | BOOLEAN | 是否启用 |
| created_at | TIMESTAMPTZ | 创建时间 |
| updated_at | TIMESTAMPTZ | 更新时间 |

Agent 配置和 OpenMA Agent 实例必须保持映射关系。

## 3.4 agent_sessions：Session 映射表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_id | UUID | 关联任务 |
| execution_id | UUID | 关联执行 |
| agent_id | UUID | CFAP Agent ID |
| runtime_session_id | VARCHAR(255) | OpenMA Session ID |
| session_status | VARCHAR(32) | Session 状态 |
| session_type | VARCHAR(32) | Session 类型 |
| workspace_path | TEXT | 工作区路径 |
| last_event_cursor | TEXT | 最后事件游标 |
| last_activity_at | TIMESTAMPTZ | 最后活动时间 |
| created_at | TIMESTAMPTZ | 创建时间 |
| updated_at | TIMESTAMPTZ | 更新时间 |

约束：

- 一个 Session 映射必须关联一个 Execution。
- 同一个 OpenMA Session 不得重复建立映射。
- Session 的实际运行状态以 OpenMA 为准。
- CFAP 只保存必要的业务关联信息。

## 3.5 models：模型配置表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| name | VARCHAR(128) | 模型名称 |
| provider | VARCHAR(64) | 模型提供商 |
| model_name | VARCHAR(128) | 实际模型标识 |
| endpoint | TEXT | API 地址 |
| credential_ref | VARCHAR(255) | 密钥引用 |
| input_price | NUMERIC(18,8) | 输入 Token 单价 |
| output_price | NUMERIC(18,8) | 输出 Token 单价 |
| currency | VARCHAR(8) | 价格币种 |
| context_limit | INTEGER | 上下文限制 |
| enabled | BOOLEAN | 是否启用 |
| config | JSONB | 模型扩展配置 |
| created_at | TIMESTAMPTZ | 创建时间 |
| updated_at | TIMESTAMPTZ | 更新时间 |

价格配置必须支持版本化或执行时快照，不能因为模型价格修改而导致历史任务成本发生变化。

## 3.6 executors：执行器配置表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| name | VARCHAR(128) | 执行器名称 |
| executor_type | VARCHAR(64) | 执行器类型 |
| runtime_type | VARCHAR(32) | 运行时类型 |
| config | JSONB | 配置 |
| enabled | BOOLEAN | 是否启用 |
| max_concurrency | INTEGER | 最大并发 |
| timeout_seconds | INTEGER | 默认超时 |
| created_at | TIMESTAMPTZ | 创建时间 |

首期执行器：

- openma_agent
- python
- shell
- stub

## 3.7 task_events：任务事件表

保存 Flow 业务状态变化。

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_id | UUID | 任务 ID |
| event_type | VARCHAR(64) | 事件类型 |
| from_status | VARCHAR(32) | 原状态 |
| to_status | VARCHAR(32) | 新状态 |
| event_data | JSONB | 事件数据 |
| actor | VARCHAR(128) | 操作者 |
| created_at | TIMESTAMPTZ | 创建时间 |

任务事件采用追加写入，不通过修改历史记录表达新的状态变化。

## 3.8 execution_events：执行事件表

保存 OpenMA 返回的执行事件。

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| execution_id | UUID | CFAP Execution ID |
| runtime_event_id | VARCHAR(255) | OpenMA 事件 ID |
| event_type | VARCHAR(64) | 事件类型 |
| sequence_no | BIGINT | 顺序号，可为空 |
| event_cursor | TEXT | 事件游标 |
| payload | JSONB | 原始事件数据 |
| processed | BOOLEAN | 是否处理 |
| received_at | TIMESTAMPTZ | 接收时间 |
| processed_at | TIMESTAMPTZ | 处理时间 |

唯一约束：

`(execution_id, runtime_event_id)` 唯一。

如果上游不提供稳定事件 ID，应由 Adapter 根据上游事件标识和稳定内容生成去重键，并保留原始事件以供审计。

## 3.9 task_leases：任务租约表

用于 Dispatcher 多实例安全认领。

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_id | UUID | 任务 ID |
| owner_id | VARCHAR(128) | Dispatcher 实例 |
| lease_token | UUID | 租约令牌 |
| lease_status | VARCHAR(32) | 租约状态 |
| acquired_at | TIMESTAMPTZ | 获取时间 |
| expires_at | TIMESTAMPTZ | 过期时间 |
| heartbeat_at | TIMESTAMPTZ | 最后心跳 |
| released_at | TIMESTAMPTZ | 释放时间 |

约束：

- 同一个 Task 同一时刻只能存在一个有效租约。
- 租约过期后可以重新认领。
- 每次认领生成新的 Lease Token。
- 更新任务状态时必须验证 Lease Token。
- 旧 Dispatcher 不得使用已经失效的租约更新任务。

## 3.10 model_usages：模型用量表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| execution_id | UUID | 执行 ID |
| model_id | UUID | 模型 ID |
| provider | VARCHAR(64) | 提供商 |
| provider_request_id | VARCHAR(255) | 原始调用 ID |
| input_tokens | BIGINT | 输入 Token |
| output_tokens | BIGINT | 输出 Token |
| cached_input_tokens | BIGINT | 缓存输入 Token |
| usage_source | VARCHAR(32) | 用量来源 |
| raw_usage | JSONB | 原始用量 |
| occurred_at | TIMESTAMPTZ | 调用时间 |
| created_at | TIMESTAMPTZ | 记录时间 |

`usage_source`：

- provider_reported
- runtime_reported
- estimated
- unknown

实际用量必须优先采用模型提供商返回的数据。

## 3.11 cost_ledger：成本账本

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_id | UUID | 任务 ID |
| execution_id | UUID | 执行 ID |
| usage_id | UUID | 用量记录 |
| cost_type | VARCHAR(32) | 成本类型 |
| quantity | NUMERIC(24,8) | 计费数量 |
| unit_price | NUMERIC(24,12) | 单价 |
| amount | NUMERIC(24,12) | 成本金额 |
| currency | VARCHAR(8) | 原始币种 |
| exchange_rate | NUMERIC(18,8) | 汇率 |
| amount_base | NUMERIC(24,12) | 基准币种金额 |
| pricing_version | VARCHAR(64) | 定价版本 |
| idempotency_key | VARCHAR(128) | 防重复落账 |
| created_at | TIMESTAMPTZ | 创建时间 |

成本账本采用追加写入。

不允许直接删除历史成本记录。

成本纠错采用冲正记录，不直接修改已经确认的历史账目。

## 3.12 approvals：审批记录表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_id | UUID | 任务 ID |
| execution_id | UUID | 执行 ID，可为空 |
| approval_type | VARCHAR(32) | 审批类型 |
| status | VARCHAR(32) | 审批状态 |
| requested_by | VARCHAR(128) | 发起方 |
| reviewed_by | VARCHAR(128) | 审核方 |
| decision | VARCHAR(32) | 审核决定 |
| reason | TEXT | 审核说明 |
| created_at | TIMESTAMPTZ | 创建时间 |
| reviewed_at | TIMESTAMPTZ | 审核时间 |

审批记录必须保留历史，不允许覆盖已经完成的审批决定。

## 3.13 artifacts：执行产物表

| 字段 | 类型 | 说明 |
|---|---|---|
| id | UUID | 主键 |
| task_id | UUID | 任务 ID |
| execution_id | UUID | 执行 ID |
| artifact_type | VARCHAR(32) | 产物类型 |
| name | VARCHAR(255) | 文件名称 |
| storage_uri | TEXT | 存储地址 |
| checksum | VARCHAR(128) | 文件校验值 |
| size_bytes | BIGINT | 文件大小 |
| metadata | JSONB | 扩展信息 |
| created_at | TIMESTAMPTZ | 创建时间 |

产物文件应独立持久化，数据库只保存元数据和存储位置。

---

# 第四章 任务状态机设计

## 4.1 Task 状态定义

| 状态 | 含义 |
|---|---|
| draft | 草稿 |
| pending_review | 等待执行前审核 |
| queued | 等待调度 |
| dispatching | 正在分发 |
| running | 正在执行 |
| awaiting_approval | 等待人工审核 |
| retry_waiting | 等待重试 |
| completed | 执行完成，等待最终处理 |
| accepted | 已验收 |
| rejected | 已拒绝 |
| failed | 执行失败 |
| cancelled | 已取消 |

## 4.2 状态流转

```text
draft
  |
  v
pending_review
  |
  v
queued
  |
  v
dispatching
  |
  v
running
  |
  +----------------------+
  |          |           |
  v          v           v
completed  failed     cancelled
  |          |
  v          v
awaiting_  retry_waiting
approval      |
  |           v
  v          queued
accepted
  |
  v
归档
```

说明：

- 如果不需要执行前审核，draft 可以直接进入 queued。
- 如果不需要执行后审核，completed 可以根据策略直接进入 accepted。
- awaiting_approval 也可以发生在执行中，但必须有明确的暂停或等待机制。
- rejected 表示业务审核拒绝，不等同于技术执行失败。
- cancelled 表示主动取消，不等同于失败。
- failed 表示执行未成功且不再自动重试。

## 4.3 状态转换规则

| 当前状态 | 目标状态 | 触发条件 |
|---|---|---|
| draft | pending_review | 提交审核 |
| draft | queued | 直接提交执行 |
| pending_review | queued | 审核通过 |
| pending_review | rejected | 审核拒绝 |
| queued | dispatching | Dispatcher 成功认领 |
| dispatching | running | OpenMA 确认执行启动 |
| dispatching | retry_waiting | 分发暂时失败 |
| dispatching | failed | 不可恢复的分发错误 |
| running | completed | 执行成功 |
| running | failed | 执行失败且不再重试 |
| running | retry_waiting | 允许重试的错误 |
| running | cancelled | 取消操作成功 |
| running | awaiting_approval | 执行路径支持暂停并等待审核 |
| completed | accepted | 验收通过 |
| completed | awaiting_approval | 需要人工验收 |
| awaiting_approval | accepted | 审核通过 |
| awaiting_approval | rejected | 审核拒绝 |
| awaiting_approval | retry_waiting | 要求重新执行 |
| retry_waiting | queued | 达到重试时间 |
| queued | cancelled | 用户取消 |

所有不在规则表中的状态转换一律拒绝。

## 4.4 Execution 状态机

Execution 记录每一次实际执行。

状态：

- created
- submitted
- running
- waiting
- completed
- failed
- cancelling
- cancelled
- interrupted
- recovery_pending

状态转换：

```text
created
   |
   v
submitted
   |
   v
running
   |
   +----> waiting
   |         |
   |         v
   |       running
   |
   +----> completed
   |
   +----> failed
   |
   +----> cancelling
   |          |
   |          v
   |       cancelled
   |
   +----> interrupted
              |
              v
        recovery_pending
              |
        +-----+-----+
        |           |
        v           v
     running      failed
```

注意：

Execution 的恢复必须以 OpenMA 实际能力为依据。

如果某种执行路径不能恢复原运行状态，应创建新的 Execution，而不是伪造恢复成功。

## 4.5 状态更新要求

所有状态更新必须通过统一状态机服务完成。

禁止业务代码直接修改数据库状态字段。

状态更新必须同时完成：

1. 校验当前状态。
2. 校验目标状态是否合法。
3. 校验操作权限。
4. 校验租约或执行关联。
5. 更新状态。
6. 写入 TaskEvent 或 ExecutionEvent。
7. 更新必要时间字段。

状态更新和事件写入必须处于同一数据库事务中。

---

# 第五章 Dispatcher 租约与任务认领

## 5.1 租约机制

Dispatcher 使用数据库租约认领任务。

不依赖进程内锁。

核心参数：

| 参数 | 初始建议值 |
|---|---|
| Lease TTL | 60 秒 |
| Heartbeat Interval | 15 秒 |
| Lease Renewal | 每次心跳续期 |
| 最大认领数量 | 受全局并发配置限制 |
| 过期处理 | 自动允许重新认领 |

以上为初始配置，后续根据执行环境测试调整。

## 5.2 认领流程

```text
查询 queued 任务
       |
       v
数据库事务
       |
       v
锁定候选任务
       |
       v
创建 Lease Token
       |
       v
写入 Lease
       |
       v
更新 Task 状态
       |
       v
提交事务
       |
       v
执行后续分发
```

必须使用 PostgreSQL 事务及行锁实现安全认领。

可以采用 `SELECT ... FOR UPDATE SKIP LOCKED`。

## 5.3 过期租约处理

Dispatcher 重新启动后：

1. 查询过期租约。
2. 查询对应 Task。
3. 查询对应 Execution。
4. 查询 OpenMA 实际执行状态。
5. 判断是否已经成功提交。
6. 判断原 Execution 是否仍在运行。
7. 确认后执行恢复、等待或重新分发。

严禁仅凭 Lease 过期就立即创建新的 Agent 执行。

---

# 第六章 幂等与事件一致性

## 6.1 幂等机制

系统必须区分三类幂等：

任务创建幂等：

同一个外部请求重复提交，不产生重复 Task。

执行提交幂等：

同一个 Task 的同一次执行请求，不产生重复 Execution。

成本落账幂等：

同一个 Model Usage 不允许重复计入成本。

## 6.2 幂等键

建议规则：

| 操作 | 幂等键 |
|---|---|
| 任务创建 | request_id |
| Execution 创建 | task_id + execution_no |
| OpenMA 提交 | execution_id + operation |
| 事件处理 | execution_id + runtime_event_id |
| 成本落账 | usage_id + cost_type + pricing_version |

幂等键必须具有数据库唯一约束。

## 6.3 事件处理

Event Worker 采用持久化后处理机制。

不能先确认事件接收成功，再将事件只保存在内存中。

事件处理采用：

```text
接收事件
   |
   v
写入 execution_events
   |
   v
事务提交
   |
   v
标记可处理
   |
   v
消费事件
   |
   v
更新业务状态
   |
   v
记录处理结果
```

对于处理失败的事件：

- 保留原始数据。
- 记录错误。
- 设置重试次数。
- 支持人工重新处理。
- 不删除原始事件。

---

# 第七章 模型用量与成本数据设计

## 7.1 成本计算原则

成本计算以实际模型调用记录为基础。

基本计算：

输入成本：

输入 Token 数量 × 输入 Token 单价。

输出成本：

输出 Token 数量 × 输出 Token 单价。

总成本：

输入成本 + 输出成本 + 其他明确计价项目。

如果存在缓存 Token、推理 Token 或其他特殊计费项目，应根据供应商实际价格规则单独计价，避免重复计算。

## 7.2 汇率处理

沿用原有 pricing.yaml。

支持：

- 模型输入价格。
- 模型输出价格。
- 缓存 Token 价格。
- 货币类型。
- 汇率。
- 生效时间。
- 定价版本。

每条 Cost Ledger 必须记录当时采用的单价、汇率和定价版本。

历史成本不得因当前汇率或当前价格变化而重新计算。

## 7.3 成本对账

需要支持三个层级：

1. Model Usage 与 Cost Ledger 对账。
2. Execution 成本与 Task 累计成本对账。
3. Task 累计成本与周期周报对账。

允许存在明确标记的待核算成本，但不能无记录丢弃调用费用。

---

# 第八章 数据库索引与约束

## 8.1 核心索引

| 表 | 索引 |
|---|---|
| tasks | status、priority、created_at |
| executions | task_id、status、created_at |
| agent_sessions | execution_id、runtime_session_id |
| task_events | task_id、created_at |
| execution_events | execution_id、processed、created_at |
| task_leases | task_id、expires_at |
| model_usages | execution_id、model_id、occurred_at |
| cost_ledger | task_id、execution_id、created_at |
| approvals | task_id、status、created_at |
| artifacts | task_id、execution_id |

## 8.2 数据完整性

必须建立：

- 外键约束。
- 唯一约束。
- 非空约束。
- 合理的 CHECK 约束。
- 事务一致性。
- 时间字段统一使用 UTC。

## 8.3 数据保留

建议初始策略：

| 数据 | 保留策略 |
|---|---|
| Task | 长期保留 |
| Execution | 长期保留 |
| TaskEvent | 长期保留 |
| ExecutionEvent | 根据容量制定归档策略 |
| CostLedger | 长期保留 |
| ModelUsage | 长期保留 |
| Approval | 长期保留 |
| 临时工作区 | 按任务策略清理 |
| Artifact | 按用户保留策略管理 |
| 普通运行日志 | 可配置周期归档 |

禁止自动清理尚未完成任务关联的文件和事件。

---

# 第九章 数据库迁移与版本管理

## 9.1 迁移方式

采用 Alembic。

所有数据库结构变化必须通过迁移脚本完成。

禁止在生产环境直接手动修改表结构。

## 9.2 迁移要求

- 支持版本升级。
- 支持结构检查。
- 保留迁移记录。
- 重要变更必须备份。
- 迁移失败必须有回滚方案。
- 历史业务数据不得因迁移丢失。

## 9.3 原有数据迁移

需要保留：

- 原 `.flow/` 台账。
- 已完成任务记录。
- 已验收 workitem。
- 成本历史记录。
- 原模型配置。
- pricing.yaml。
- 旧执行记录。

迁移时必须区分历史任务和新平台任务。

历史记录只导入，不自动重新执行。

---

# 第十章 数据模型验收标准

## 10.1 基础数据模型

- [ ] 所有核心实体均有对应数据表。
- [ ] Task 与 Execution 关系正确。
- [ ] Execution 与 Session 关系正确。
- [ ] Agent、Model、Executor 可以关联任务。
- [ ] 外键和唯一约束生效。
- [ ] 所有时间字段使用统一时区标准。

## 10.2 状态机

- [ ] Task 状态定义完整。
- [ ] Execution 状态定义完整。
- [ ] 非法状态转换会被拒绝。
- [ ] 状态变化与事件记录同事务提交。
- [ ] 失败重试创建新 Execution。
- [ ] 历史 Execution 不被覆盖。

## 10.3 租约机制

- [ ] 支持 Dispatcher 安全认领。
- [ ] 支持租约续期。
- [ ] 支持租约过期。
- [ ] 支持多实例并发认领。
- [ ] 旧 Lease Token 不能修改任务。
- [ ] 租约过期不会直接导致重复执行。

## 10.4 事件机制

- [ ] 执行事件能够持久化。
- [ ] 重复事件能够去重。
- [ ] 事件能够重新处理。
- [ ] 事件处理失败能够追踪。
- [ ] 事件与 Execution 正确关联。

## 10.5 成本机制

- [ ] 模型用量能够关联 Execution。
- [ ] 成本能够关联 Task。
- [ ] 成本落账具有幂等保护。
- [ ] 历史价格和汇率可以追溯。
- [ ] 重复用量不会重复计费。
- [ ] Task 成本与 Cost Ledger 一致。

## 10.6 数据恢复

- [ ] 数据库重启后任务状态不丢失。
- [ ] 服务重启后执行记录不丢失。
- [ ] 事件未处理时能够继续处理。
- [ ] 过期租约可以恢复。
- [ ] 历史数据可以正常查询。
- [ ] 数据库备份可以恢复。

---

# 第十一章 与后续文档的关系

本文件确定 CFAP 的核心数据结构、任务状态、执行状态、租约机制、事件机制和成本账本。

下一份文档：

**CFAP-03 核心模块与接口集成设计 V1.0**

将进一步定义：

- FastAPI 路由。
- Task API。
- Execution API。
- OpenMA Adapter 接口。
- Dispatcher 内部接口。
- Event Worker 接口。
- Model Router。
- Budget Guard。
- Cost Ledger 服务。
- 审批接口。
- 错误码和异常处理。
- 模块级测试要求。

具体数据库 DDL、Pydantic Schema、SQLAlchemy Model 和接口 JSON 示例将在下一份文档中根据本文件的模型定义展开。

---

**文档结束**

**CFAP-02 V1.0：建立以 Task 为业务核心、以 Execution 为执行单元、以 Event 为状态依据、以 Cost Ledger 为财务记录的统一数据模型。**
