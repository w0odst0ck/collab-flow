# CFAP P1-A ocr 修复任务书（high 1 + medium 17 必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已产出 `cfap/` 包 + `tests/test_cfap_*.py`（154 测试全过）。
> 现在跑 ocr review 得到 33 findings，**本任务只修 high/medium 共 18 条**（low 15 条另存，不修）。
> 完整 findings 原文：`memory/ocr-cfap-p1a-high-medium.md`（先读它，每条带 file:line 与证据）。
> 环境：PostgreSQL 18.7 容器 `cfap-postgres`，DSN `postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`
> （环境变量 `CFAP_DATABASE_URL` 可不设，测试有 fallback）

## 要修的 18 条（按编号，逐条对应 ocr findings）

### M-32（HIGH）migration 可重放性
`001_init.sql` 头注释说可重复执行，但 `CREATE TABLE IF NOT EXISTS` 只对首次定义生效：
后来改 schema（加 status 枚举值/加 CHECK/加列）在已迁移库上是静默 no-op。两条路选一：
- **推荐**：改 `cfap/migrate.py` —— 已记录的迁移**默认跳过**（`recorded` 真正用来 skip），
  并加 `--force` 重跑开关 + 记录文件内容校验和（content hash）用于审计；
  `001_init.sql` 保持"首次建库"语义即可，头注释改为「首次建库用；后续变更走新编号迁移文件」。
- 注释同时写清：**新 schema 变更 = 新建 002_xxx.sql**，不要改已记录的 001。

### M-18 migrate.py recorded 未用
跟 M-32 一起解决（recorded 跳过 + force 开关 + checksum）。

### M-16 索引锁
跟 M-32 一起：跳过已应用文件后，`CREATE INDEX` 不再每次部署拿 ACCESS EXCLUSIVE 锁。

### M-17 未限定 schema 的静默 no-op
目标库里若已有同名表（tasks/models/agents/approvals），`CREATE TABLE IF NOT EXISTS` 静默跳过，
后面 repo 就会读写外来表。修法选一：
- 迁移结束后**校验**必需表/列/约束确实存在（`information_schema`/`pg_constraint` 查询，
  缺了抛明确错误），或
- 用专用 schema（`CREATE SCHEMA cfap` + `SET search_path`）+ 启动时校验。
推荐校验式（改动小、不破坏现有 public 用法），并在 migrate 输出里打印校验结果。

### M-15 execution_events 触发器未单向约束
注释/`repo/events.py` 说「processed / processed_at 只允许 FALSE→TRUE」，
但触发器只拦了其它列（`processed`/`processed_at` 本身可被改回 FALSE，导致重投→重复副作用）。
修触发器：若 `OLD.processed AND NOT NEW.processed` 或 `OLD.processed_at IS NOT NULL AND NEW.processed_at IS NULL`
→ `RAISE EXCEPTION`。

### M-19 cost.py `reason` 是死参数
`reverse_cost_entry` 的 `reason` 不入库也不进 key，只影响一个错位的 `_check_len(key,...)`。
修法：去掉那个错位 len 检查；`reason` 要么真正持久化（写一条 audit/task_event），要么删掉该参数
（调用方/测试同步改）。你选一个并在报告里说明。

### M-20 repo/executions.py JSONB 未走 jsonable
`executions` 的 JSONB 列只 `jsonb()` 没 `jsonable()`（events.py 有）。统一在 repo 层
`jsonb(jsonable(value))`（`_prepare_fields` 里对 `_JSONB_COLUMNS` 做）。

### M-21 ExecutionClosed 没有继承 ConflictError
`class ExecutionClosed(CfapError)` 但 code=10003 与 ConflictError 同族。改成继承 `ConflictError`
（并去掉手抄 code，避免漂移）。

### M-22 execution_manager.py cancel 分支死代码
`cancel_execution` 末尾 `return self._transition(...)` 不可达。换成显式错误/删除，
理由写注释：只有 running 能转 cancelling。

### M-23 record_execution_result 忽略 append_execution_event 返回值
顺序不对：先 update_fields 覆盖 output，再 append 事件撞唯一键 → 静默改了输出但事件只有旧的。
修：先 append 事件（`ON CONFLICT DO NOTHING` 返回 None 即重复 → 原样返回、不 update），
再 update_fields。同样修 `record_execution_error`。`payload={"status":"success"}` 误导改掉。

### M-24 update_execution_status 的 output 未 jsonable
走 `record_execution_result` 有 `jsonable`，`update_execution_status` 直传 `output`（含 Decimal/UUID 会 TypeError）。统一 `jsonable(output)`。

### M-25 cost_ledger.idempotency_key VARCHAR(128) 太窄
`derive_idempotency_key` 最大 36 + 32 + 1 + 64 + 1 = 134 > 128 → 合法三元组会溢出。
修：`001_init.sql` 改 `VARCHAR(255)`（**这是尚未 commit 的新表，直接改 001 即可**）；
改完要**重置 dev 测试库**（只动 55440 的 cfap 库，别碰其它）：
`DROP SCHEMA public CASCADE; CREATE SCHEMA public;` → 再跑迁移脚本建表。

### M-26 tasks 队列复合索引
`list_tasks` 是 `WHERE status=%s ORDER BY priority DESC, created_at DESC, id DESC LIMIT/OFFSET`，
单列索引不够。加复合索引 `(status, priority DESC, created_at DESC, id DESC)`。

### M-27 cost.py `_decimal` 接受 inf/nan
`Decimal(str(float('inf')))` 成功 → 入库炸或 PG `numeric NaN` 静默落盘毒害聚合。
加 `if not d.is_finite(): raise ValidationError(...)`。

### M-28 cost 幂等命中不校验归属
`idempotency_key` 全局唯一，命中时直接返回已有行，不核对 `task_id`/`cost_type`/`amount`。
参考 `execution_manager.create_execution` 的做法：命中且归属不一致 → 抛 `IdempotencyConflict`。

### M-29 smoke 脚本打印含密码的 DSN
`tests/run_cfap_smoke.sh:78` 把 `CFAP_DATABASE_URL` 整个打进 stderr（含 password）。
改成只打印变量名/主机，别打展开后的 DSN。

### M-30 execution _transition 的 actor 没落盘
`_transition` 收 `actor` 但没写进任何地方。修：把 actor 写进 execution_event 的 payload
（`"actor": actor`），或补一条 task_event。你选并说明。

### M-31 update_task 终端态可改关键字段
`update_task` 只挡 `execution_config`；`budget_limit/max_retries/approval_policy/metadata`
在终态（accepted/rejected/failed/cancelled/completed）仍可改。收紧：终态任务**拒绝编辑**（抛明确异常），
并补测试。若某些字段（如 metadata）要允许，需在报告里说明理由。

## 红线

1. 只改 `cfap/` 和 `tests/test_cfap_*.py`/`tests/cfap_test_helpers.py`/`tests/run_cfap_smoke.sh`
   （**不要动** `scripts/`、其它既有测试）
2. 不改 CFAP 设计文档（`plan/cfap/CFAP-0*.md`）
3. 不引入新第三方依赖
4. 不 commit、不 push
5. 不碰 git 历史
6. 不删/不重装测试库之外的任何东西；重置 dev 库只针对 `127.0.0.1:55440` 的 `cfap` 库
7. 修完**必须**重跑 `~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`
   且全过；并跑一次 `~/venvs/cfap/bin/python -m cfap.migrate` 验证迁移正常（含残留幂等）

## 交付报告（必须写）

1. 逐条对账表：18 条 finding → 是否已修 / 怎么修的（一行一条，编号对应 M-xx）
2. 测试结果（多少条、过/败）
3. 迁移验证结果（migrate 输出）
4. 有争议/取舍的地方（比如 M-19 的 reason、M-30 的 actor、M-31 的 metadata）
5. 新增/改动的文件清单
