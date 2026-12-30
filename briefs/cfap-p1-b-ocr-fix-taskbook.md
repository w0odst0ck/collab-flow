# CFAP P1-B ocr 修复任务书（high 2 + medium 5 必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已交付 P1-B（`cfap/dispatcher.py`、`cfap/runtime_adapter.py`、`tests/test_cfap_dispatcher.py`、
> `tests/test_cfap_runtime_adapter.py`，231 个 cfap 测试全过）。OCR 审出 18 条：**high 2 + medium 5 + low 11**。
> **本任务只修 high/medium 共 7 条**（low 11 已存档）。
> 完整 findings 原文：`memory/ocr-cfap-p1b-high-medium.md`（先读它，每条带 file:line 与证据）。
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL 容器 `cfap-postgres`（127.0.0.1:55440，已运行）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`
> （不设 CFAP_DATABASE_URL 时测试有 fallback，见 tests/cfap_test_helpers.py）

## 要修的 7 条

### H-16（HIGH）`runtime_execution_id` 为空字符串时崩溃
`_reconcile_single_execution` 用 `if execution.runtime_execution_id is None:`，但 `_query_runtime` 用
`if not execution.runtime_execution_id: return None`。当 `runtime_execution_id == ""`（
`update_execution_status` 只校验 `isinstance(str)`/长度，接受 `""`）：
`is None` 分支被跳过 → `_query_runtime` 返回 `None` → `_apply_runtime_result` 里 `runtime.get("status")`
抛 `AttributeError: 'NoneType' object has no attribute 'get'` → 整个 `dispatch_once` 每轮必崩。
**修法**：统一判定（把空字符串归到「未提交」路径）。两个条件保持同一语义。

### H-17（HIGH）`LeaseLost` 回退重复提交
`_start_execution` 的 `except LeaseLost:` 无条件重新做 `created -> submitted`，
但 `LeaseLost` 也可能来自第二次调用（`submitted -> running`）。那时第一次已落库（各 manager 调用
各自 savepoint），行已是 `submitted`，再请求 `submitted` → `validate_execution_transition("submitted",
"submitted")` 抛 `InvalidTransition`（`EXECUTION_TRANSITIONS["submitted"] == {"running"}`）——
该异常没被捕获 → 中止 `dispatch_once` → `_unit_of_work` 回滚整轮 → 刚记的 `runtime_execution_id`
被丢掉 → 下一轮看到 `created` 无 runtime id → 再调一次 `adapter.start_execution` = **重复提交**
（正是 CFAP-03 §4.5 禁止的）。
**修法**：
- 回退分支改为**状态感知**：先重新读 execution，只从 `created` 推进；若已是 `submitted` 只补
  `submitted -> running`（或直接跳过已完成的步骤），不重复请求非法转换。
- 并考虑把 `runtime_execution_id` 放在**独立提交单元**里先落库（在整轮可能回滚之前）。
- 补测试：模拟第二次调用 LeaseLost → 不得重复 `start_execution`、不得抛 `InvalidTransition`。

### M-11 `tests/run_cfap_smoke.sh` 第 4 步没覆盖新东西
`--health-check` 已在 `test_cli_health_check` 里 in-process 测过，且不碰 DB。真正没覆盖的是
真实进程入口 / CLI 参数 → `_build_config()` / `db.connect()` 对新迁移 schema。
**修法**：第 4 步改成 `"$PY" -m cfap.dispatcher --once`（可加 `--dry-run` 避免留 Execution 行），
保持「Dispatcher CLI 冒烟」名副其实。

### M-12 N+1 查询（热循环）
`_effective_model_id()` 在 `task.model_id IS NULL` 时每条任务都 `SELECT * FROM agents`；
`_scan_timeouts` 里每条非终态 execution 又 `tasks_repo.get()` + `_timeout_seconds_for()`
（查 executors），`_maybe_timeout` 还重算同一 task 的 `_timeout_seconds_for()`。
`poll_interval_s=1.0` → 每秒数千往返。
**修法**：每轮做 memo（dict 按 agent_id / executor_id / task_id 缓存），同一轮内每个实体最多查一次。

### M-13 env 解析异常类型不一致
`DispatcherConfig.from_env` 里 float/int 的 cast 在 `try` 外面 → 非法值（如
`CFAP_DISPATCHER_POLL_INTERVAL_S=abc`、`MAX_CONCURRENCY=1.5`）抛裸 `ValueError/TypeError`，
不是文档说的 `ValidationError`。
**修法**：把转换包进 `try: ... except (TypeError, ValueError) as exc: raise ValidationError(...) from exc`。

### M-14 `lease_token` 写进 `task_events`（可被重放的授权凭证）
`event_data={"owner_id": ..., "lease_token": str(token)}` 写入了 append-only 的 task_events
（触发器禁止 UPDATE/DELETE，永远无法擦除）；读 task_events 的人就能拿到有效 token 驱动状态转换。
**修法**：事件里只写非授权来源信息（`owner_id`，至多写 `task_leases` 行 id）。

### M-15 超时扫描每轮全量
`_scan_timeouts` 每轮拉最多 1000 条非终态 execution 再逐条补查——绝大多数根本不可能超时
（`started_at IS NULL` 或 deadline 未到）。
**修法**：把过滤推到 SQL（`WHERE status IN (...) AND started_at IS NOT NULL`，或直接与 effective
timeout 比较），只返回真正候选；同时保留 per-round memo（见 M-12）。

## 红线

1. 只改 `cfap/dispatcher.py`、`cfap/runtime_adapter.py`、`tests/test_cfap_dispatcher.py`、
   `tests/test_cfap_runtime_adapter.py`、`tests/run_cfap_smoke.sh`、`cfap/repo/*.py`（如需加查询）
2. **不改** `scripts/`、`plan/cfap/CFAP-0*.md`、既有非 cfap 测试
3. 不引入新依赖；不碰 git（不 commit/push）；不改 schema（001_init.sql 不动）
4. 修完必须重跑 `~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q` 全过
5. 原有 231 个 cfap 测试**不得出现新的失败**；为修 bug 补的新测试要写

## 交付报告

1. 逐条对账表：7 条 → 是否已修 / 怎么修（编号对应 H-16 H-17 M-11 M-12 M-13 M-14 M-15）
2. 测试结果（多少条、通过/失败）
3. `python -m cfap.dispatcher --once` 输出
4. 有争议/取舍的地方
