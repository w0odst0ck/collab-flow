# CFAP P4 ocr 修复任务书（high 1 + medium 18 = 19 条必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已交付 P4（budget_guard / cost_manager / approval_manager + repo/{budget,cost_reports,approvals} +
> tests 4 个文件；557 cfap 测试全过）。
> OCR 审出 29 条：**high 1 + medium 18 + low 10**。**本任务只修 high/medium 共 19 条**（low 已存档，不动）。
> 完整 findings：`memory/ocr-cfap-p4-high-medium.md`（先读它，每条带 file:line 与证据）。
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL `cfap-postgres`（127.0.0.1:55440）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **557 全过**，不联网）

## 要修的 19 条（编号对应 findings 的 [n]）

### H-28（HIGH）`reserve_budget` 的幂等重放没看「已释放」
`reserve → release → reserve` 时，重放分支只查 `budget_reserved` 事件，返回 allowed/reserved/idempotent=True
但 `sum_active_reservations` 已排除它（`NOT EXISTS budget_released`）→ 账面与实际不一致（重复预留/额度漂移）。
**修法**：幂等重放要判断「该 execution 的预留是否已 release」；已释放则重新预留。

### M-10 cost_reports 跨币种直接求和
`amount` 不分 `currency` 求和；schema 有 per-row currency + amount_base。混币种报表数字无意义。
**修法**：按币种分组或统一用 `amount_base` 汇总；混币种要有明确标记（报告说明）。

### M-11 cost_reports 行循环里 `ValidationError` 未捕获 → 单条坏数据炸整个报表
**修法**：单行失败隔离（记录/跳过），别让整报表崩。

### M-12 `dispatcher` 预算检查把 `ValidationError` 吞了 → 模型预算 fail-open
`_effective_model_id` 抛 `ValidationError`（`execution_config["model_id"]` 非 UUID）被 except 吞掉 →
effective_model=None → model 预算没检查，`check_all` 仍报 allowed=True。
**修法**：别吞；或显式标「无法确定 model → 拒绝/记 check failed」。

### M-13 `dispatcher` 另一处（同源，见原文 line 1123-1125）——照 findings 修。

### M-14 `approval_manager` 锁顺序反转（`_decide` 先锁 approval 后锁 task；`create_approval` 先 task 后 approval）
→ 并发可死锁。
**修法**：统一锁顺序（如都先 task 再 approval）。

### M-15 `approval_manager.expire_pending_approvals` 里单个 task policy 的 `ValidationError` 冒泡 → 整扫描中止
（`list_pending_approvals` 也受影响）
**修法**：单条隔离。

### M-16 `cost_reports` 另一处（line 131-132，同 M-11 源）——照原文修。

### M-17 `budget_guard` line 415-418 ——照 findings 修。

### M-18 `cost_manager` line 468-474 ——照 findings 修。

### M-19 `repo/budget.py` line 17 ——照 findings 修。

### M-20 `budget_guard` line 305-308 `check_model_budget` ——照 findings 修。

### M-21 `budget_guard` line 300-303 同一处 ——照 findings 修。

### M-22 `cost_manager` line 168-172 ——照 findings 修。

### M-23 `cost_manager` line 667-669 ——照 findings 修。

### M-24 `repo/budget.py` line 48-51 ——照 findings 修。

### M-25 `repo/budget.py` line 26-27 ——照 findings 修。

### M-26 `approval_manager` line 165-167 `_timeout_seconds_for` 只读扁平键（不读嵌套 policy）
（而同文件别处/Dispatcher 把 `approval_policy["final_acceptance"]` 当 mapping 读）
**修法**：两种形态都支持。

### M-27 `approval_manager` line 512-514（锁顺序，同 M-14 源）——照原文修。

> ⚠️ M-12 之后的编号只有标题-level 摘要，**原文在 `memory/ocr-cfap-p4-high-medium.md`**——每条都带完整描述与代码，必须逐条读。

## 红线

1. 只改 `cfap/` + 相关 `tests/test_cfap_*.py`
2. 不改 `scripts/`、`001_init.sql`（**schema 不动**）、既有非 cfap 测试
3. 不引入新依赖；测试不联网
4. 不 commit/push；不碰 git
5. 修完重跑：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q` → **557+ 全过**，无新增失败
6. 为这 19 条补测试

## 交付报告

1. 逐条对账表：19 条 → 已修/未修 + 怎么修（编号 H-28 M-10..M-27）
2. 测试结果
3. 取舍（尤其 M-10 混币种方案、M-14/M-27 锁顺序、M-26 嵌套 policy 支持）
