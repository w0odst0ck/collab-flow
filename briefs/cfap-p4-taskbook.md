# CFAP P4 任务书：可靠性与治理（BudgetGuard + CostManager + ApprovalManager）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 必读：
> - `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md` §8（Budget Guard）、§9（Cost Manager）、§10（Approval Manager）
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §7（P4 清单：7.2 预算 / 7.3 成本 / 7.4 审批 / 7.5 可靠性测试 / 7.6 验收）
> - `plan/cfap/CFAP-02-数据模型与任务状态机设计-V1.0.md` §3.10-3.13（cost_ledger / approvals / artifacts / model_usages 表）
> - 现有：`cfap/repo/cost.py`（insert_model_usage / record_cost_entry / list_* / reverse_cost_entry / derive_idempotency_key）、
>   `cfap/event_worker.py`（_record_usage 已落 model_usages）、`cfap/task_manager.py`、`cfap/execution_manager.py`、
>   `cfap/state_machine.py`（awaiting_approval 已有）、`cfap/models.py`（Approval/Artifact 已定义）
> 环境：`~/venvs/cfap/bin/python`（无 requests）；PostgreSQL `cfap-postgres` 127.0.0.1:55440（**已运行**）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **待确认，见下**）
> ⚠️ **本段不改 schema**（001_init.sql 不动）——预算/审批的持久化用已有表或 `execution_config`/`metadata` JSONB。

## 一、背景

P1 控制平面 + P2 Runtime + P3 模型/执行器（如已完成）之后，**P4 = 治理能力**：
预算门禁（任务/全局/模型/预留/释放/并发/超限阻断）、成本治理（用量→成本→台账→查询→统计→对账→告警）、
人工审批（执行前/最终验收/高风险工具/审批记录/超时/拒绝）、可靠性测试（7.5 的 11 项）。

## 二、要建的东西

### 2.1 `cfap/budget_guard.py` —— `BudgetGuard`（CFAP-03 §8.2 接口名照用）

```python
class BudgetGuard:
    def __init__(self, conn, *, config=None): ...
    def check_task_budget(self, task) -> dict          # 允许/拒绝 + 原因
    def check_global_budget(self) -> dict
    def check_model_budget(self, model_id) -> dict
    def estimate_execution_budget(self, task, model) -> Decimal
    def reserve_budget(self, execution_id, amount) -> dict
    def release_reservation(self, execution_id) -> dict
```

**语义（按 CFAP-05 §7.2 9 项）**：
- **任务预算**：`task.budget_limit`（可 NULL=不限）；与 `task.actual_cost` 比 → 超限阻断
- **全局预算**：全局上限（来自 config 参数 / env `CFAP_GLOBAL_BUDGET` / 或 `tasks.metadata` 汇总？选一个写清）
- **模型预算**：`models.config.get("budget_limit")` 或按 `model.input_price/output_price` 估
- **执行前检查**：所有维度 check 通过才允许 → 否则抛 `BudgetExceeded`（新增错误类）或返回 dict（报告说清）
- **预算预留 + 释放**：执行前 reserve（占位），执行后 release 未用部分。**没新表** →
  用 `executions.input_snapshot` 或 `executions` 的 `estimated_cost`/`actual_cost` 列（已有）；
  预留态可放 `execution_config["budget_reservation"]`？—— execution_config 是 task 的、不可改。
  **方案自选**（报告说明）：比如用 `executions.estimated_cost` 当预留额 + 一个内存/JSON 账本，或查 `cost_ledger` 汇总
  （no schema 变更前提下，**能持久化就持久化**）
- **并发预算控制**：两个任务同时通过检查后超额 → **用 DB 锁**（`SELECT ... FOR UPDATE` on task row / 或 advisory lock）串行化 check+reserve
- **超预算阻断**：`Dispatcher` 在 `_claim_queued` 认领前调 `check_task_budget`，超限 → 不认领（task 留 queued 或转 failed？按文档给明确行为）
- **预算使用记录**：`cost_ledger` 已有；预留/释放也记（**用 task_events 的还是 log？**写清）

### 2.2 `cfap/cost_manager.py` —— `CostManager`（CFAP-03 §9.2 接口名照用）

```python
class CostManager:
    def __init__(self, conn, *, pricing=None): ...
    def record_usage(self, usage) -> ModelUsage
    def calculate_cost(self, usage) -> dict          # 按 models 的 input_price/output_price 算
    def write_ledger(self, cost, *, task_id, execution_id=None, usage_id=None) -> CostLedgerEntry
    def reconcile_execution_cost(self, execution_id) -> dict
    def get_task_cost(self, task_id) -> dict
    def generate_cost_report(self, filters) -> dict  # 单任务/单执行/单模型/单Agent/日/周/月
```

- **计算规则**：`cost = input_tokens/1e6 * input_price + output_tokens/1e6 * output_price`（价格取 `models.input_price/output_price`；NULL 则不算/记 unknown）
- **落账**：`record_cost_entry(..., idempotency_key=derive_idempotency_key(usage_id, "llm_usage", pricing_version))`——按 §3.11 幂等
- **对账**：`reconcile_execution_cost(execution_id)` → 该 execution 的 usage 汇总 → 与 `cost_ledger` 汇总比对，返回差异
- **任务成本**：`tasks.actual_cost` 更新（已有列）→ `get_task_cost`
- **统计报表**：按维度聚合（SQL group by）；**继续复用 `scripts/cost-report.py` 的 pricing 逻辑** 或 `config/pricing.yaml`
  （文档说「原有周报 CLI 继续使用」→ 别删；新 CostManager 读 `cost_ledger`，与 pricing.yaml 对齐即可）
- **成本异常告警**：如单次 execution 成本 > 阈值 / 任务超预算 → 返回告警 dict 或 log（不启外部推送）

### 2.3 `cfap/approval_manager.py` —— `ApprovalManager`（CFAP-03 §10.3 接口名照用）

```python
class ApprovalManager:
    def create_approval(self, task_id, approval_type, *, execution_id=None, requested_by=None) -> Approval
    def approve(self, approval_id, reviewer, *, reason=None) -> Approval
    def reject(self, approval_id, reviewer, *, reason=None) -> Approval
    def get_approval(self, approval_id) -> Approval
    def list_pending_approvals(self, *, task_id=None) -> list[Approval]
```

- 表 `approvals` 已有（approval_type CHECK: pre_execution/tool_permission/execution_checkpoint/final_acceptance；status: pending/approved/rejected/cancelled）
- **执行前审批**：`approval_policy={"pre_execution": true}` 时 `submit_task` → pending_review（**P1 已有**）；
  `ApprovalManager.create_approval(task_id,"pre_execution")` + `approve` → task 从 pending_review → queued
  （用 `TaskManager.transition_task`，不许直接 UPDATE）
- **最终验收**：`approval_policy={"final_acceptance": true}` → task completed 后 **awaiting_approval**；
  `approve` → accepted；`reject` → rejected / retry_waiting（按 policy）
  **检查 P1 的 `_needs_post_execution_approval` 是否已处理**（dispatcher/execution_manager 里有相似逻辑）——接上
- **高风险工具审批**：`tool_permission` 类型——OpenMA 有 `user.tool_confirmation` 事件（allow/deny）；
  **本段不做真·执行中暂停**（CFAP-05 §7.4 说「执行中审批必须建立在 Runtime 实际支持暂停的基础上」）；写清「不支持 → 标 unavailable」
- **审批超时策略**：`approvals` 表没有 timeout 列 → 用 `created_at` + 配置的 timeout 判过期（批 `list_pending` 时返回 `expired` 标记 / 或自动 cancel）
- **拒绝后任务处理**：reject → 按类型决定 task 去向（pre_execution reject → rejected；final reject → retry_waiting 或 rejected）
- **审批人/理由记录**：`reviewed_by`/`reason` 已存在

### 2.4 `Dispatcher` 接 BudgetGuard（可选但推荐）

认领前 `check_task_budget`：超限不认领（或标 failed，**按 CFAP-03 §8.3：执行前先检查预算**）。
**改这里必须保证既有测试全过**。

### 2.5 可靠性测试（CFAP-05 §7.5 的 11 项）

新增 `tests/test_cfap_reliability.py`（或并入）——**全 fake，不联网**：
- Dispatcher 崩溃恢复 / Event Worker 崩溃恢复 / **PostgreSQL 重启恢复**（可模拟"连接断了重连"？或者真重启容器——
  **别真重启**，用「新连接 + 既有状态」模拟）/ OpenMA 重启恢复（fake adapter 报错→恢复）
- Ollama 重启恢复（模型健康检查失败→降级/重试）/ 主机重启恢复（进程重启 + DB 状态在）
- 任务状态对账 / Session 状态对账 / 成本数据对账
- 事件重复消费测试 / 事件丢失补偿测试（reconcile_events）
（**能模拟就模拟，别真重启服务**）

### 2.6 测试（新增）

`tests/test_cfap_budget_guard.py`、`tests/test_cfap_cost_manager.py`、`tests/test_cfap_approval_manager.py`、
`tests/test_cfap_reliability.py` — 每个类覆盖上面语义；不联网。

## 三、红线

1. 只改 `cfap/`（新增 budget_guard.py / cost_manager.py / approval_manager.py 等）+ 新增测试
2. **不改** `scripts/`、`001_init.sql`（**schema 不动**）、既有非 cfap 测试
3. 不引入新依赖；测试不联网；不启 cron / 常驻进程
4. 不 commit/push；不碰 git
5. 原有 cfap 测试**不得出现新的失败**；新增测试必须全过
6. 所有状态更新走 TaskManager/ExecutionManager（不许直接 UPDATE status）

## 四、交付报告

1. 新增/改动文件清单（路径 + 行数）
2. 测试结果（多少条、过/败）
3. CFAP-05 §7.2 / §7.3 / §7.4 逐项对照（9 + 10 + 8 项）
4. §7.5 11 项可靠性测试逐项（做了没 / 怎么模拟）
5. 关键设计选择（预留怎么做不建表 / 全局预算配置从哪来 / 审批超时怎么判 / 执行中审批标 unavailable 的理由）
6. 已知限制
