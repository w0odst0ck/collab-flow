# CFAP P2-A ocr 修复任务书（high 1 + medium 2 = 3 条必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已交付 P2-A（`cfap/openma_adapter.py`、`cfap/repo/agent_sessions.py`、`cfap/dispatcher.py` 的 `--adapter openma`）。
> OCR 审出 7 条：**high 1 + medium 2 + low 4**。**本任务只修 high/medium 共 3 条**（low 已存档，不动）。
> 完整 findings：`memory/ocr-cfap-p2a-high-medium.md`（先读它，每条带 file:line 与证据）。
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL 容器 `cfap-postgres`（127.0.0.1:55440）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 312 全过，**不联网**）

## 要修的 3 条

### H-6（HIGH）`_record_agent_session` 吞异常会让整轮事务进 aborted 状态
`cfap/dispatcher.py` 的 `_record_agent_session` 在**当前隐式事务**里 INSERT；如果 DB 抛错
（FK 违反、`session_status`/`session_type` 超 VARCHAR(32)、死锁等），PG 事务变成 **aborted**，
`except Exception: pass` 吞掉后，下一句 `self.tasks.transition_task(...)` 就会抛
`psycopg.errors.InFailedSqlTransaction`（不在 `except (LeaseLost, InvalidTransition)` 里）→ 整轮 abort，
`submitted -> running` 的 runtime_execution_id 落盘被回滚。
**修法**：把映射写入包进 savepoint（`cfap.db.transaction(self.conn)` 是现成的 SAVEPOINT 助手），
失败只回滚该语句；并让失败**可观察**（logger / 打印 / 记事件），别再静默 `pass`。

### M-4 `get_usage()` 对 404 session 抛异常
`get_session()` 把 404 映射成 `{"status": "not_found"}`（无 `usage` 键）→ 落入 `else` →
`_fetch_events_desc()` 调 `_request()` → 404 时 `RuntimeRequestFailed` 被重新抛出，
违反基类 `RuntimeAdapter.get_usage` 的约定（应返回零/unknown dict）。
**修法**：对 `not_found` 的 session（或 `_fetch_events_desc` 的 404）guard → 返回
`{"runtime_execution_id": ..., "input_tokens": 0, "output_tokens": 0, "cached_input_tokens": 0, "usage_source": "unknown"}`。

### M-5 `_derive_result` 的 completed 判定没校验 idle 事件比本 turn 的 user.message 新
`session_status == "idle"` + 最新 `session.status_idle` 是 `end_turn` → 判 completed，
但没检查这个 idle 事件**比启动本 turn 的 `user.message` 新**（文件里对 `user.interrupt` 已有 `_event_index` 比较）。
复用 session 时（已有上一 turn 的 idle 与 agent.message）会在 POST 200 后、OpenMA 还没翻 running 的窗口
读到旧 idle → 立即 completed 且 output 是上一 turn 的文本。
**修法**：要求 `last_idle` 比最新 `user.message` 新（否则按 running 处理）；
`message_event` 只从比该 `user.message` 新的事件里取。

## 红线

1. 只改 `cfap/openma_adapter.py`、`cfap/dispatcher.py`、相关 `tests/test_cfap_*.py`
2. 不改 `scripts/`、`001_init.sql`、既有非 cfap 测试
3. 不引入新依赖（无 requests）；测试不联网
4. 不 commit/push
5. 修完必须重跑：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`
   → **312+ 全过**（不得有新的失败；为这 3 条补的测试要写）

## 交付报告

1. 逐条对账表：3 条 → 是否已修 / 怎么修（编号 H-6 M-4 M-5）
2. 测试结果（多少条、过/败）
3. 有取舍的地方
