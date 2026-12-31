# CFAP P3 ocr 修复任务书（high 1 + medium 12 = 13 条必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已交付 P3（`cfap/model_router.py`、`cfap/repo/models.py`、`cfap/repo/executors.py`、dispatcher 接入路由；
> `tests/test_cfap_model_router.py`、`tests/test_cfap_executors.py`；418 cfap 测试全过）。
> OCR 审出 26 条：**high 1 + medium 12 + low 13**。**本任务只修 high/medium 共 13 条**（low 已存档，不动）。
> 完整 findings：`memory/ocr-cfap-p3-high-medium.md`（先读它，每条带 file:line 与证据）。
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL `cfap-postgres`（127.0.0.1:55440）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **418 全过**，不联网）

## 要修的 13 条（编号对应 findings 的 [n]）

### H-25（HIGH）`register_executor` 的 `runtime_type` 默认值在查已有行之前就填了
→ 省略 runtime_type 重注册已有 executor 时，会被当成「显式改动」覆盖已有值（如 ollama-v2 被重置成 ollama）、
bump config 版本、写审计。
**修法**：默认值只在 insert 路径用，或跟踪「调用方是否显式传了」；merge 路径别把这默认值当变更。

### M-13 `_merge_existing_executor` 没滤保留键 → 调用方传 `{"audit_log": []}` 可清空审计
同行（上面 init 那处）会跳过 `version/history/audit_log`；这里 `cfg.update(cfg_patch)` 全量进。
**修法**：这里也过滤保留键。

### M-14 `_validate_name` 只校验 `name.strip()` 但存的是原值
`"worker-a"` 与 `" worker-a"` 算不同名 → "按 name 幂等" 会造近似重复行（DDL 无 UNIQUE）。
**修法**：`return name.strip()`，并考虑（不改 schema 时不能加 UNIQUE）名字规范化。

### M-15 models `capabilities` 的 `setdefault` 在「有值但非 list」时是 no-op
`config={"capabilities": "coding"}` 存字符串，下游 `_capabilities` 期望 list。
**修法**：显式 normalize（非 list → `[]` 或按字符串包成 list，报告说明）。

### M-16 models 里的 `if ...: pass` 死块（+ `applied_config` 未读）
**修法**：删掉无操作块和 `applied_config`，或实现注释说的语义。

### M-17 models 按 name upsert 的 check-then-act（无唯一索引，并发可重复插）
**修法**：`get_model_by_name` 加 `ORDER BY`（确定性）+ 写入用 advisory lock（建议）或 `FOR UPDATE`；
**不改 schema**（不加唯一索引）——用事务级 advisory lock 序列化同名校验+插入。

### M-18 `ModelRouter.select_model`：`execution_config["model_id"]` 为空串/空白时不会回退 `task.model_id`
（`explicit_raw = ""` 不是 None → 跳过 task.model_id → 走自动路由 → 可能覆盖用户显式设的 task.model_id 并写 model_switched）
**修法**：空白串视同 None，回退到 `task.model_id`。

### M-19 Dispatcher：per-model 并发计数用的是「路由前」的 model
（routing 后实际跑在 `routed_model_id`，但 `per_model[routed_model_id]` 没加 → 降级到同一模型时多个任务可超 per-model 上限）
**修法**：路由后更新计数器（`per_model[old] -= 1; per_model[routed] += 1`）。

### M-20 executors：`changed_fields` 只含列名，不含 config 变更的键
→ 只改 config 时 history/audit 写 `changed_fields: []` 却 bump 了 version。
**修法**：把 applied config 键加入 changed_fields。

### M-21 executors 按 name upsert 同 M-17（无唯一约束 + 无锁；update_config/set_enabled 读改写也丢审计）
**修法**：同 M-17（advisory lock / FOR UPDATE 后再 merge）。

### M-22 models `set_model_health` 整 config 覆盖（读-改-写无锁）
并发 health 写会丢 `health_history` / 覆盖别的键。
**修法**：`SELECT ... FOR UPDATE` 后再 merge，或原子 `jsonb_set` 更新。

### M-23 Dispatcher `_effective_model_id` 两处：① 优先级和 ModelRouter 相反（应 `execution_config["model_id"]` 先于 `task.model_id`）；
② 非法 UUID 早 `return None` 而不是回退 agent 默认（导致 per-model 计数缺失）
**修法**：与 router 同序；非法值时 continue 到 agent fallback。

### M-24 `pricing_unit` 只认 `per_token`/`token`，别的（`per_1m_tokens` 等）落 1000 分支 → 成本差 1000× 且影响排序
**修法**：显式归一化（支持 per_token/token/per_1m_tokens/per_1000k_tokens 等），未知值要么 raise 要么走文档默认。

## 红线

1. 只改 `cfap/` + 相关 `tests/test_cfap_*.py`
2. 不改 `scripts/`、`001_init.sql`（**schema 不动**）、既有非 cfap 测试
3. 不引入新依赖；测试不联网
4. 不 commit/push；不碰 git
5. 修完重跑：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q` → **418+ 全过**，无新增失败
6. 为这 13 条补测试

## 交付报告

1. 逐条对账表：13 条 → 已修/未修 + 怎么修（编号 H-25 M-13..M-24）
2. 测试结果
3. 取舍（尤其 M-17/M-21 的锁方案、M-15 的 normalize 选择、M-24 单位集合）
