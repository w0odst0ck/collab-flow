# CFAP P2-B ocr 修复任务书（high 1 + medium 11 = 12 条必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已交付 P2-B（`cfap/event_worker.py` 46KB + `tests/test_cfap_event_worker.py` / `tests/test_cfap_faults.py` +
> 改了 `dispatcher.py` / `openma_adapter.py` / `runtime_adapter.py` / `repo/events.py`；363 cfap 测试全过）。
> OCR 审出 17 条：**high 1 + medium 11 + low 5**。**本任务只修 high/medium 共 12 条**（low 已存档，不动）。
> 完整 findings：`memory/ocr-cfap-p2b-high-medium.md`（先读它，每条带 file:line 与证据）。
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL `cfap-postgres`（127.0.0.1:55440）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **363 全过**，**不联网**）

## 要修的 12 条（编号对应 findings 的 [n]）

### H-16（HIGH）`openma_adapter.find_execution` 只看最新 50 条事件 → 误判「没提交」
`_fetch_events_desc(session_id)` 只取最新 50 条（order=desc 不分页），而 `user.message` 是 session 最老的事件。
session 事件 > 50 条时 `has_turn=False` → `find_execution` 返回 "确认不存在" → Dispatcher 再 `start_execution`
（每轮多一次 POST；Idempotency-Key 窗口过了还会开第二个 turn）。
**修法**：分页取到最旧页（或提高 limit），和/或把「session 已有事件 / status 是 running|rescheduling|idle」
当作「turn 已提交」的证据；真确认不了就 **raise**（让 Dispatcher 保持可对账）而不是返回 None。

### M-11 `find_execution` 的 `return None` 含义不严谨（同源）
`_sessions_by_execution` 是进程内缓存（Dispatcher 重启后必空）；`_find_session_by_execution` 只看一页
（GIF /v1/sessions?limit=100&order=desc），第 101 个 session 起被当「不存在」。
**修法**：分页直到翻完（或服务端按 metadata 过滤）让 None 真的=「找过了没有」；翻到页限还扫不完就 raise。

### M-5 `_lookup_runtime_execution` 的 Mapping 缺 runtime id 时返回 None（应为不可确认）
docstring 说「非法结构 → `_RUNTIME_UNAVAILABLE`」，但代码对「有字段但缺 runtime_execution_id」返回 None
→ 调用方会再提交（正是不想发生的重复）。
**修法**：只有**空 mapping** 才算「不存在」；非空但没 runtime id → `_RUNTIME_UNAVAILABLE`。

### M-6 runtime 不可达时 `created` 永远卡住（+ 占并发槽）
`found is _RUNTIME_UNAVAILABLE` 分支调 `_maybe_timeout` 是空的（`created` 没有 `started_at`）。
→ Execution 永远 created，Task 卡在 dispatching/running，一直占全局/per-agent/per-model 并发槽。
**修法**：给明确界限（任务级 deadline：`task.created_at`/`started_at` + timeout，或重试计数走
`RUNTIME_ID_MISSING`/`START_FAILED` 路径），别再靠 execution 超时。

### M-7 `event_worker` 用数组下标 `position` 当 runtime_event_id → 不稳定
`list_events` 原始 data 列表下标会随新事件漂移：两轮里不同事件撞同一 id（丢事件），
同一事件下一轮换新 id（重复落 model_usages → 计费双算）。
**修法**：用内容摘要（canonical digest）做键，或把 digest 折进 key（如 `gen:<type>:idx:<pos>:sha:<digest>`）。

### M-8 `list_execution_events` 返回最老的 n 条（应是最新端）
`_turn_interrupt_and_message` 与 `_is_stale_terminal_event` 都要最新的事件；>1000 事件时
当前 turn 的 message / interrupt / idle 被截掉 → completing 时 output=None 或误判 cancelled。
**修法**：加 repo helper 取最新 n 条（ORDER BY received_at DESC, id DESC LIMIT n，Python 里反转），
或缩小查询（最新 user.message 边界 / 最新 processed terminal 事件）。

### M-9 `model_usages` 去重查全表（10000 行）线性扫
**修法**：加 `cost_repo.get_model_usage_by_provider_request_id(conn, execution_id=..., provider_request_id=...)`
（`SELECT ... WHERE execution_id=%s AND provider_request_id=%s LIMIT 1`）；有唯一索引更好（不改 schema 的话就只加查询）。

### M-10 `process_pending` 整批一个 transaction（长锁链）
每行锁（`for_update=True`）+ ExecutionManager/TaskManager 的 `get_for_update` 要等整批 commit。
**修法**：先用短事务取 id 列表，然后**逐 event** `process_event(event.id)`（各自事务）。

### M-12 `reconcile_events` 只调一次 `list_events`（不翻页、不用 cursor）
`OpenMAAdapter.list_events` 单页 100 条且不带 order；>100 事件时最新的 idle/error 永远拿不到，
却仍报 `"status": "ok" fetched=100`。
**修法**：循环翻页直到 cursor 耗尽（或取 desc 覆盖待处理事件）；页上限命中时在 summary 里标 truncated/partial。

### M-13 `except NotFoundError: raise` 误把 `_apply_event` 里的 NotFoundError 也抛出
docstring 承诺「失败返回 dict 不崩」，但 `_apply_event` 内部的 NotFoundError（用 Execution 行没了）
也会被 re-raise → 整批 abort。
**修法**：区分「事件行不存在」（top）和「内部 NotFoundError」——用标志位或提前取行，别只按异常类型匹配。

### M-14 失败事件 `processed=FALSE` 永被重选（无退避无死信）
poison 事件（如 input_tokens="abc" 每次 ValidationError）永远排在队头 → 达到 limit 后**新事件饿死**。
- 注意：DDL 只允许 `processed`/`processed_at` 两个列更新，**不能改 schema**。
**修法**：既然不能加列，就用**可行的形式**——比如把 poison 事件标 `processed=TRUE`（标注 failed，并在 payload 里加
`"event_worker_failure": {...}`？—— **但 payload 列不是允许更新的列**，见 DDL 触发器）。
选一个真正可行的方案并说清：① `processed=True` 让队头通过 + 返回 dict 里标 failed（信息记在哪要说清）；
② `list_unprocessed` 改成别的排序（但这会动别人的行为，小心）；
③ 用 `execution_events.processed_at` 语义做退避（比如设成未来时间，选查询时过滤 `processed_at > now()` 的跳过？——需改查询条件）。
**在报告里写清你选了哪个、为什么可行（触发器只许改 processed/processed_at）**。

### M-15 `cancelling` 状态收到终态事件被静默跳过
`_ensure_running` 没有 `cancelling` 映射（状态机只有 `cancelling -> cancelled`），
`completed`/`failed` 转换被静默跳过，却仍 `mark_execution_event_processed` → execution 永久卡 cancelling、
Task 卡 running、事件再也不能重放。
**修法**：显式处理——`cancelling` 收到终态时，要么确认取消（`cancel_execution(confirmed=True)`），
要么让事件保持可重试 / 在结果里 surface，别返回 `status="processed"` 了事。

## 红线

1. 只改 `cfap/`（event_worker.py / dispatcher.py / openma_adapter.py / runtime_adapter.py / repo/*.py）
   + 相关 `tests/test_cfap_*.py`
2. **不改** `scripts/`、`001_init.sql`（**schema 不动，DDL 触发器限制照旧**）、既有非 cfap 测试
3. 不引入新依赖；测试不联网
4. 不 commit/push；不碰 git
5. 修完必须重跑：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q` → **363+ 全过**，无新增失败
6. 为这 12 条补的测试要写

## 交付报告

1. 逐条对账表：12 条 → 已修/未修 + 怎么修（编号 H-16 M-5 M-6 M-7 M-8 M-9 M-10 M-11 M-12 M-13 M-14 M-15）
2. 测试结果（多少条、过/败）
3. 有取舍的地方（尤其 M-14 选了哪个可行机制）
