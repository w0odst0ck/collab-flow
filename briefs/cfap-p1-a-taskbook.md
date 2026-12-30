# CFAP P1 任务书（A 段）：PostgreSQL 数据层 + 状态机 + Task/Execution Manager

> 你是实现者。项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`。
> 先读三份上游文档（必读，不要跳过）：
> - `plan/cfap/CFAP-02-数据模型与任务状态机设计-V1.0.md`（表结构、状态机、租约、幂等、成本）
> - `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md`（模块划分、目录结构、类接口）
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §4.3 §4.4 §4.5 §4.6（P1 清单与验收）
> 以及 `plan/cfap/P1-资产盘点-现有系统复用与改造清单.md`（缺口 G1-G9）。

## 一、背景

collab-flow 现有 Flow 系统（`scripts/flow-core.py` 3962 行 + `scripts/flow-task-core.py` 3937 行）是
单文件 Python + JSONL 存储。CFAP（CollabFlow Agent Platform）要把 Flow 变成**控制平面**：
任务/执行/租约/事件/成本落 PostgreSQL，调度改为**常驻 Dispatcher**（不再靠 cron pump）。
执行运行时是 OpenMA（P0 已通过，见 `plan/cfap/P0-技术验证记录.md`），Runtime Adapter 属 **P2，本段不做**。

**本段只做 P1 的数据层与两个 Manager + 状态机 + 租约仓储（Dispatcher 进程本体是 B 段，本段不做）。**

## 二、环境

- PostgreSQL 18.7（Docker 容器 `cfap-postgres`，**已运行**）
  DSN：`postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
  **必须从环境变量 `CFAP_DATABASE_URL` 读取**，代码里不许硬编码密码；测试里用环境变量或 fallback 到该 DSN。
- Python：`/home/l/venvs/cfap/bin/python`（3.12，已装 `psycopg 3.3.11`，psycopg3 同步 API）
  测试也用 venv 跑：`~/venvs/cfap/bin/python -m unittest discover tests -q`
- 现有测试基线（在未改动的 HEAD 8bc648a 上就有 3-4 个失败，**不是你的锅**，不要为了“全绿”去改这些既有测试）：
  `test_S4_dedup_reject`、`test_HB4_stop_after_terminal`、`test_rescue_no_git_diff`、`test_snapshot_non_git_workdir`
  —— 你新增的测试必须全过；现有测试不得出现**新的**失败。

## 三、要建的东西（按依赖顺序）

### 3.1 包结构（CFAP-03 §1.3，简化：只需这些）

```
cfap/
  __init__.py
  db.py                 # 连接（读 CFAP_DATABASE_URL）+ 事务辅助
  models.py             # 行结构（dataclass 即可）
  repo/                 # 仓储层（sql 语句集中在此）
    tasks.py executions.py leases.py events.py cost.py
  state_machine.py      # Task / Execution 状态机（纯函数 + 校验）
  task_manager.py       # TaskManager
  execution_manager.py  # ExecutionManager
  lease_manager.py      # 租约（认领/续期/过期/校验 token）
  migrations/
    001_init.sql        # DDL（幂等：IF NOT EXISTS / 可重复执行）
  migrate.py            # 执行迁移（psql 或 psycopg）
tests/
  test_cfap_schema.py
  test_cfap_state_machine.py
  test_cfap_task_manager.py
  test_cfap_execution_manager.py
  test_cfap_lease.py
  test_cfap_idempotency.py
  run_cfap_smoke.sh     # 起 postgres（已起则跳过）→ migrate → 跑测试
```
测试文件命名遵守现有约定：`test_*.py` 下划线命名（unittest discover 才能发现）。

### 3.2 DDL（CFAP-02 §3 全部核心表）

表名严格按 CFAP-02：
`tasks` `executions` `agents` `agent_sessions` `models` `executors` `task_events`
`execution_events` `task_leases` `model_usages` `cost_ledger` `approvals` `artifacts`

字段按 CFAP-02 §3.1-3.13 逐列建。必须有：
- 主键、外键、唯一约束、非空、CHECK（status 枚举、budget_limit>=0、retry_count<=max_retries 等）
- 唯一约束：`tasks.task_code`、`(tasks.task_id, executions.execution_no)` 见 §3.2 写作 `(task_id, execution_no)`、
  `executions.idempotency_key`、`execution_events (execution_id, runtime_event_id)`、
  `cost_ledger.idempotency_key`、`(executions.task_id, execution_no)`
- **task_leases「同一 Task 同一时刻只能有一个有效租约」**：用**部分唯一索引**
  `CREATE UNIQUE INDEX ... ON task_leases(task_id) WHERE lease_status='active'`（或等价方案）
- 索引按 CFAP-02 §8.1
- 时间字段一律 `TIMESTAMPTZ`（UTC）
- 金额用 `NUMERIC`
- 状态字段用 VARCHAR + CHECK（不要用 PG enum 类型，方便迁移）

### 3.3 状态机（CFAP-02 §4）

- `TASK_STATUSES` = draft, pending_review, queued, dispatching, running, awaiting_approval,
  retry_waiting, completed, accepted, rejected, failed, cancelled
- 合法转换表严格按 CFAP-02 §4.3（表里没有的一律拒绝 → 抛 `InvalidTransition`）
- `EXECUTION_STATUSES` = created, submitted, running, waiting, completed, failed, cancelling,
  cancelled, interrupted, recovery_pending + 转换表按 §4.4
- 状态更新必须：校验当前态→校验目标态→更新→**同一事务写 TaskEvent/ExecutionEvent**
- **禁止业务代码直接 UPDATE status**：只有 state_machine/manager 暴露的入口能改
- 非法转换必须拒绝并抛异常（测试要覆盖）

### 3.4 TaskManager（CFAP-03 §2）

```python
class TaskManager:
    def __init__(self, conn): ...
    def create_task(self, request) -> Task   # 校验 agent/model/executor 存在；生成 task_code；写 task_events(created)
    def get_task(self, task_id) -> Task
    def list_tasks(self, filters) -> list[Task]
    def submit_task(self, task_id) -> Task   # draft→(pending_review|queued) 按 approval_policy
    def cancel_task(self, task_id) -> Task
    def update_task(self, task_id, changes) -> Task  # 执行中任务不许改 execution_config
```
创建与提交是**两个**操作（CFAP-03 §2.3）。创建时校验 agent/model/executor 外键。

### 3.5 ExecutionManager（CFAP-03 §3）

```python
class ExecutionManager:
    def create_execution(self, task_id) -> Execution  # execution_no 递增；写 input_snapshot（task 当前快照）；
                                                       # 写 idempotency_key（幂等，见 3.6）；状态 created
    def get_execution(self, execution_id) -> Execution
    def list_executions(self, task_id) -> list[Execution]
    def update_execution_status(self, execution_id, status, ...) 
    def record_execution_result(self, execution_id, output)
    def record_execution_error(self, execution_id, error_code, error_message)
    def cancel_execution(self, execution_id)
    def recover_execution(self, execution_id)
```
- 一个 Task 多个 Execution；**重试必须新建 Execution**（`retry_of` 指向原 execution）；
  已完成 Execution 不得覆盖
- `create_execution` 记 execution_no 唯一

### 3.6 租约（CFAP-02 §5）

- `LeaseManager`：`acquire(task_id, owner_id, ttl_ms)` → 返回 lease_token；`renew(task_id, token, ttl_ms)`；
  `release(task_id, token)`；`expire_stale(now)`；`verify(token)` 
- **默认 TTL 60s、心跳 15s**（CFAP-02 §5.1 建议值，做成可传参）
- 同一 task 只能有一个 active 租约（DB 唯一索引兜底）
- **旧 token 不得更新任务**（更新时校验 lease_token，失败抛 `LeaseLost`）
- 租约过期**不直接导致重复执行**：只允许重新认领（CFAP-02 §5.3）

### 3.7 幂等（CFAP-02 §6.2）

幂等键规则：
| 操作 | 幂等键 |
|---|---|
| 任务创建 | request_id（存 tasks.metadata 或单独列，去重） |
| Execution 创建 | task_id + execution_no 或显式 idempotency_key 唯一 |
| 事件处理 | execution_id + runtime_event_id 唯一 |
| 成本落账 | usage_id + cost_type + pricing_version 唯一 |

测试要覆盖：**重复创建不产生重复记录**（唯一约束冲突要转成幂等返回或明确异常，不能静默重复插入）。

### 3.8 事件（CFAP-02 §3.7-3.8 + §6.3）

- `task_events` 追加写入（不 UPDATE 历史）
- `execution_events` 追加写入 + `(execution_id, runtime_event_id)` 唯一去重 + `processed` 标记
- 提供 `append_task_event(conn, ...)` / `append_execution_event(conn, ...)`（同事务与状态更新一起写）

### 3.9 成本账本（CFAP-02 §3.10-3.11）

- `model_usages`（usage_source 枚举：provider_reported/runtime_reported/estimated/unknown）
- `cost_ledger` 追加写入 + 幂等键唯一；**不做 UPDATE/DELETE**；纠错用冲正（可留方法名，不强求实现）
- 本段不做周报/预算逻辑（现有 flow-task-core 的保留不动）

### 3.10 迁移

- `cfap/migrations/001_init.sql` 幂等（可重复执行不报错）
- `cfap/migrate.py`：从 `CFAP_DATABASE_URL` 连库、按序执行 migrations、打印结果
- 可选：`cfap/init_db.py` seed（agents/models/executors 可空——测试自建）

## 四、红线

1. **不改** `scripts/flow-core.py`、`scripts/flow-task-core.py`、`scripts/flow`、`scripts/window.py` 的行为
   （本段只**新增**文件；如要改必须说明理由且必须在报告里列出）
2. **不改** 现有 `tests/` 下的既有测试文件
3. 不引入新第三方依赖（除已装 psycopg）；不装包
4. 不硬编码密码/DSN —— 必须 `os.environ["CFAP_DATABASE_URL"]`
5. 不 DROP 数据库/表；迁移只做 CREATE/index/ALTER 加列
6. 不碰 git（不 commit、不 push）
7. 不启动靠 cron 的进程；本段不写 Dispatcher 常驻循环
8. 不联网

## 五、验收（你必须自测通过并写进报告）

跑 `~/venvs/cfap/bin/python -m unittest discover tests -q`（或至少新增的 6 个测试文件），确保：

- [ ] DDL 建表成功（13 张表 + 索引 + 约束），迁移幂等（跑两次不报错）
- [ ] Task 状态机：合法转换通过；非法转换被拒绝（有测试）
- [ ] Execution 状态机：同上
- [ ] `create_task` 校验 agent/model/executor；写 task_events
- [ ] `submit_task` 按 approval_policy 走 pending_review 或 queued
- [ ] 一个 Task 可多次 `create_execution`（execution_no 1,2,3），重试建新（retry_of）
- [ ] Execution 记录 input_snapshot / 时间 / 错误
- [ ] Lease：acquire 成功 → 第二个 acquire 被拒（唯一索引）→ renew → release → 过期可重认领
- [ ] 旧 lease token 不能更新任务（抛 LeaseLost）
- [ ] 幂等：重复创建不产生重复（唯一约束）
- [ ] 事件去重：同一 (execution_id, runtime_event_id) 重复插入被去重
- [ ] 状态更新与事件写入**同事务**（失败回滚测试）
- [ ] 既有测试无新增失败

## 六、交付物（报告里列清单）

- 新增文件列表（路径 + 行数）
- 测试结果摘要（跑了几条、通过/失败）
- 与 CFAP-02 的任意偏差（有则列出，无则写"无"）
- 不确定点/隐患

## 七、执行方式

- 直接在当前项目目录改文件
- 用 `~/venvs/cfap/bin/python -m unittest discover tests -q` 自测
- 完成后在回复里给出「完成报告」（按 §六）
- 若中途发现设计冲突（如 CFAP-02 与 CFAP-03 打架），**停下来写进报告**，不要自行大改设计
