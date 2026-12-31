# CFAP P2-B 任务书：Event Worker 事件处理 + §5.5 幂等与故障测试

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 必读：
> - `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md` §6（Event Worker：6.1-6.4 接口/映射/顺序）
> - `plan/cfap/CFAP-02-数据模型与任务状态机设计-V1.0.md` §3.7-3.8（事件表）、§6（幂等）
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §5.4（事件同步清单）、§5.5（幂等与故障测试清单）
> - 现有：`cfap/repo/events.py`（append_execution_event 去重 / mark_execution_event_processed / list_unprocessed_execution_events）、
>   `cfap/repo/cost.py`（insert_model_usage）、`cfap/execution_manager.py`、`cfap/dispatcher.py`、`cfap/openma_adapter.py`
> 环境：`~/venvs/cfap/bin/python`（无 requests，用 stdlib）；PostgreSQL 容器 `cfap-postgres` 127.0.0.1:55440（**已运行**）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **320 全过**，**不联网**）

## 一、背景

P2-A 已交付 `OpenMAAdapter` + 真 OpenMA 端到端（3 个 p2-drill 任务 completed）。
**P2-B 补两块**：① Event Worker（事件接收→持久化→映射→状态同步，CFAP-03 §6）；
② §5.5 幂等与故障测试（8 个故障场景 + 「OpenMA 已接受但 CFAP 没收到响应」特别验收）。

## 二、要建的东西

### 2.1 `cfap/event_worker.py` —— `EventWorker`（CFAP-03 §6.2 接口名照用）

```python
class EventWorker:
    def __init__(self, conn, *, adapter=None, actor="event_worker"): ...
    def receive_event(self, execution_id, event, *, processed=False) -> ExecutionEvent | None
    def validate_event(self, event) -> None                       # 非法抛 ValidationError
    def persist_event(self, execution_id, event) -> ExecutionEvent | None
    def process_event(self, event_id) -> dict                     # 处理单条（幂等）
    def process_pending(self, *, limit=100) -> dict               # 消费未处理（list_unprocessed_execution_events）
    def retry_failed_event(self, event_id) -> dict
    def reconcile_events(self, execution_id) -> dict              # 调 adapter.list_events 拉全量、落库、驱动状态
```

**事件映射（CFAP-03 §6.3，OpenMA 事件名见 P0/`openma_adapter.py`）**：

| OpenMA 事件 `type` | 落库/处理 |
|---|---|
| `user.message` | 记录（不驱动状态） |
| `session.status_running` | execution_events 记；不直接改状态（Dispatcher 已有 `running` 路径） |
| `agent.tool_use` | 记（tool called） |
| `user.tool_result` / `agent.tool_result` | 记（tool completed） |
| `span.model_request_start` | 记（model called） |
| `span.model_request_end` | 记 + **model_usages 落一条**（`input_tokens`/`output_tokens` 取 `model_usage` 字段；`usage_source="runtime_reported"`；无 usage 字段则 `unknown`） |
| `agent.message` | 记（可算最终 output，但不单独改状态） |
| `session.usage` | 记 + 同上的 usage 行（**避免与 model_request_end 重复落两条 → 选一个来源**，报告里说明你选了哪个、去重键是啥） |
| `session.status_idle` | **终态事件**：`stop_reason.type=="end_turn"` → execution completed（output 取该 turn 最后 `agent.message` 文本）；`budget_reached`/其它 → failed；有 `user.interrupt` 晚于 agent.message → cancelled |
| `session.error` | `retry_status.type=="exhausted"` → execution failed（error_code `OPENMA_SESSION_ERROR`）；`retrying` → 只记事件不改状态 |
| `user.interrupt` | 记；配合 idle 判 cancelled |
| 未知类型 | 记（`event_type` 原文），不改状态，不报错 |

**必须遵守（CFAP-03 §6.4）**：
1. **重复事件**：靠 `(execution_id, runtime_event_id)` 唯一约束去重（`append_execution_event` 返回 None）。
   runtime_event_id 取 OpenMA 事件的 `id`；没有 `id` 时用「type + sequence/processed_at」稳定生成（报告里写清）
2. **乱序/迟到**：**不得仅凭迟到事件覆盖已更新的最终状态** —— 已终态（completed/failed/cancelled）的 execution
   不得被更早的事件改回去；判定「更早/更新」要有依据（事件 `processed_at` / 数组下标 / 已落库的最后事件）
3. **处理失败重试**：`process_event` 失败要留原始数据、可重试（`processed` 保持 FALSE，或单独记失败计数——
   schema 不动，就用 `processed=FALSE` + 不抛崩溃）；`retry_failed_event` 就是再处理一次
4. **`process_event` 幂等**：同一 event_id 处理两次不重复落 usage / 不重复改状态（用 `processed` 标记 + `transaction`/savepoint）
5. **状态更新必须经 ExecutionManager**（`update_execution_status` / `record_execution_result` / `record_execution_error` / `cancel_execution`），不许直接 UPDATE executions.status
6. **不得依赖 cron**；`process_pending` 是函数，可被调度器/Dispatcher 循环调用（**并在 Dispatcher 的 `dispatch_once` 里可选接一个 `process_pending` 步骤？—— 不要改 Dispatcher 主流程；独立模块即可**）

**可选但推荐**：`EventWorker.poll(execution_id)` 或 `sync_execution(execution_id)` 用 adapter 拿 session 事件（`adapter.list_events`）。

### 2.2 §5.5 幂等与故障测试（CFAP-05 §5.5 八个场景）

新增 `tests/test_cfap_faults.py`（或并入现有，报告说明）。**全部用内存 fake adapter，不联网，不真打 OpenMA**：

1. **同一任务重复提交**：同一 task 两次 submit（或两个 Dispatcher 同时认领）→ 不产生第二个 Execution / 不重复执行
2. **Adapter 请求超时**：`adapter.start_execution` 抛超时类异常 → execution failed 且 task 走 retry_waiting（或按重试次数）；
   **不得**留下半个 execution 卡死
3. **OpenMA 返回错误**：`start_execution` 返回 500 / `{"error":...}` → 同 2，error_code 可读
4. **OpenMA 已接受请求但响应丢失（★特别验收）**：
   - `start_execution` 内部**已创建了 runtime execution**（fake 记下），但**抛异常/超时**给 Dispatcher →
   - 结果：Dispatcher 必须进入**可对账状态**（Execution 不是 failed 直接重试，而应能通过对账认出来），
   - **不得盲目创建第二次执行**：下一轮 dispatch / reconcile 时，要么发现 runtime 已有该 execution（按 idempotency_key / metadata），
     要么根据 `agent_sessions` 映射/幂等键复用 → **最终只有 1 个 runtime execution**
   - 这是最关键的测试，**必须有明确断言**（看 fake 里 `start_execution` 被调用次数 / runtime 侧对象数 = 1）
5. **Dispatcher 在提交后崩溃**：模拟（先建 Execution → 调 adapter 成功 → 不落库/直接丢弃 Dispatcher 实例）→
   新 Dispatcher 重新 `dispatch_once` → 认出来（不重复提交），能对账收尾
6. **Event Worker 在处理事件时崩溃**：`process_event` 中途抛错 → 事件仍在、`processed` 仍 FALSE（或重试可行）→ 重跑不丢
7. **OpenMA 执行过程中重启**：adapter 报错一次（连接失败）→ `_query_runtime` 返回 `_RUNTIME_UNAVAILABLE` → 状态保留、下一轮对账恢复
   （用 StubRuntimeAdapter / fake 模拟一次异常，之后恢复正常 → 最终 completed）
8. **Flow 和 OpenMA 状态不一致**：Execution 在 CFAP 里是 `running` 但 fake runtime 说 completed（或反之）→
   reconcile 后以 runtime 为准纠正、不崩、不重复

**断言口径**（性能/网络相关不写死）：用 fake adapter 的内存表计数（`start_execution` 调用次数、runtime 对象数）。

### 2.3 可选：`cfap/event_worker.py` 的 CLI/入口（若方便）

`python -m cfap.event_worker --execution-id <id> --reconcile` 之类——不做也行（报告说没做）。**不启 cron，不启常驻进程**。

## 三、红线

1. 只改 `cfap/`（新增 `cfap/event_worker.py`，需要时小改 `repo/events.py` / `errors.py`）+ 新增 `tests/test_cfap_event_worker.py` / `tests/test_cfap_faults.py`（或并入现有测试文件）
2. **不改** `scripts/`、`001_init.sql`（**schema 不动**）、既有非 cfap 测试
3. 不引入新依赖（无 requests）
4. 不 commit/push；不碰 git
5. 不启 cron / 常驻进程 / systemd
6. 测试**不联网**（全 fake）
7. 原有 320 个 cfap 测试**不得出现新的失败**；新增测试必须全过

## 四、交付报告

1. 新增/改动文件清单（路径 + 行数）
2. 测试结果（多少条、过/败；新增多少）
3. CFAP-05 §5.4（11 项）逐项对照：哪项做了 / 没做 / 为什么
4. CFAP-05 §5.5（8 个场景）逐项对照：每个场景写了什么断言、通过没
5. 关键选择说明：usage 去重键 / 乱序判定依据 / runtime_event_id 生成规则 / 「已接受但响应丢失」怎么让它不重复
