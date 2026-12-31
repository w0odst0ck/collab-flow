# CFAP P3 ocr review findings（high/medium，commit 前必须修）

session_id: 14b51e52-56f0-4e4e-bc43-ac70695a3fd0  |  files_reviewed: 6  |  comments: 26

## [13] MEDIUM — `cfap/repo/executors.py` line 379-380

`_merge_existing_executor` deliberately skips the reserved keys (`if key in {"version", "history", "audit_log"}: continue`), but here every non-column patch key is merged verbatim. A caller passing `{"audit_log": []}` or `{"history": []}` therefore replaces the persisted audit trail, and the subsequent `_append_audit` / `_append_history` calls append to the attacker/caller-supplied list, so the original entries are permanently lost. Given this module's stated purpose is change auditing, filter the reserved keys here as well.

```
    cfg = dict(old_config)
    cfg.update(cfg_patch)
```

---

## [14] MEDIUM — `cfap/repo/executors.py` line 62-67

Validation checks `name.strip()` and `len(name)`, but the un-stripped value is stored. Consequently `"worker-a"`, `" worker-a"` and `"worker-a "` all pass validation yet are treated as different executors by `get_executor_by_name`, so the "按 name 幂等" upsert creates near-duplicate rows. The DDL confirms this is not caught downstream either: `executors.name` has only a `CHECK (length(name) > 0)` constraint and no UNIQUE index. Normalize here (`return name.strip()`) and consider a unique index on `name`.

```
def _validate_name(name) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValidationError("执行器 name 必须是非空字符串")
    if len(name) > 128:
        raise ValidationError("执行器 name 长度不能超过 128")
    return name
```

---

## [15] MEDIUM — `cfap/repo/models.py` line 226-227

`cfg.setdefault("capabilities", [])` is a no-op in exactly the branch that guards it: `setdefault` only assigns when the key is absent, so an explicitly passed non-list value (e.g. `config={"capabilities": "coding"}`) is stored as-is and the declared normalization never happens. Normalize the value instead of relying on `setdefault` (this is what `ModelRouter._capabilities` does downstream).

```
    if not isinstance(cfg.get("capabilities"), list):
        cfg.setdefault("capabilities", [])
```

---

## [16] MEDIUM — `cfap/repo/models.py` line 280-290

Dead code / unimplemented intent: this `if` body is only `pass`, so it has no effect. Worse, the comment states that an explicit patch with unchanged values should still be treated as a declaration, but the function already returned `existing` above when nothing changed, so the described behaviour is not implemented anywhere. The `applied_config` dict two loops up is also written but never read. Please remove the no-op block (and `applied_config`), or implement the documented semantics.

```
    for key, value in config_patch.items():
        if key in {"version", "history"}:
            # 版本与历史由仓储维护，调用方传入值不直接覆盖
            continue
        if old_config.get(key) != value:
            cfg[key] = value
            applied_config[key] = value
            config_changed = True
    if config_patch and any(k not in {"version", "history"} for k in config_patch):
        # 即使值与旧值相同，也把 patch 视作一次显式声明（不改变版本）
        pass
```

---

## [17] MEDIUM — `cfap/repo/models.py` line 211-212

Check-then-act on a table without a uniqueness guarantee: `models.name` is only `VARCHAR(128) NOT NULL` (no UNIQUE index/constraint in 001_init.sql), and this `SELECT` + later `INSERT` are not protected by a lock or `ON CONFLICT`. Two concurrent registrations of the same name can both miss `existing` and insert two rows; afterwards `get_model_by_name` (`LIMIT 1` without `ORDER BY`) resolves an arbitrary row, so versioning/history diverge between the duplicates. Add `ORDER BY id` for determinism and serialise the upsert (advisory lock on a hash of the name, or `SELECT ... FOR UPDATE`, or a new migration creating `CREATE UNIQUE INDEX ... ON models (name)` plus `INSERT ... ON CONFLICT`).

```
    existing = get_model_by_name(conn, name)
    if existing is not None:
```

---

## [18] MEDIUM — `cfap/model_router.py` line 518-520

Priority violation: when `execution_config["model_id"]` is an empty/blank string, `explicit_raw` stays `""` (not `None`), so `task.model_id` is never adopted as the user-specified model. Execution then falls into the auto-selection path (rule 2/3), which ignores `task.model_id` completely and can pick a different model — and because `from_event` is the task's own model, a `model_switched` event is written that silently overrides the model the user explicitly set on the Task. The Dispatcher avoids this only because it calls `select_model` solely when `task.model_id is None`; any standalone caller of the public API (as required by the taskbook) hits it. Same for values that are whitespace-only.

```
        explicit_raw = exec_cfg.get("model_id")
        if explicit_raw is None:
            explicit_raw = _task_get(task, "model_id")
```

---

## [19] MEDIUM — `cfap/dispatcher.py` line 1127-1128

The per-model concurrency guard is bypassed for routed models. `per_model[model_id] += 1` above (line 1107) counts the **pre-routing** model returned by `_effective_model_id(task)` (agent default), but the Execution actually runs on `routed_model_id`, which is never added to `per_model`. When the router degrades (unhealthy/disabled default), several tasks in the same round can all be routed onto the same single healthy model while `per_model[that_model]` stays at 0, exceeding `max_concurrency_per_model` — precisely the stampede scenario the guard exists for. Only the next round self-corrects, because the routed id gets persisted onto the Task. Consider updating the counter after routing (e.g. `per_model[model_id] -= 1; per_model[routed_model_id] += 1`).

```
                    routing_result = self.model_router.select_model(dispatched)
                    routed_model_id = as_uuid(routing_result["model_id"], "model_id")
```

---

## [20] MEDIUM — `cfap/repo/executors.py` line 297-300

`applied` collects the config keys that actually changed, but it is only used for the `config_changed` boolean — `changed_fields` still contains column names only. So for the common upsert case where the caller only passes new `config` values (no column change), both the `history` entry and the `audit_log` entry are written with `"changed_fields": []` while `version` is bumped. The audit trail therefore claims "nothing changed" for a change that did happen, which contradicts the module doc ("每条记录包含 ... 与变更摘要") and misleads any consumer that filters/diffuses on `changed_fields`. Add the applied config keys to `changed_fields` before building the entries.

```
        if old_config.get(key) != value:
            cfg[key] = value
            applied[key] = value
    config_changed = bool(applied)
```

---

## [21] MEDIUM — `cfap/repo/executors.py` line 233-234

"按 name 幂等" is implemented as a plain `SELECT`-then-`INSERT`, but `executors.name` has no UNIQUE constraint (`cfap/migrations/001_init.sql:53-67` only defines a non-empty CHECK). Two concurrent registrations of the same name therefore both see `existing is None` and both INSERT, producing duplicate rows; afterwards `get_executor_by_name` uses `LIMIT 1` without `ORDER BY`, so subsequent upserts/reads resolve an arbitrary row and config/audit writes silently land on the "other" executor. The same read-modify-write pattern in `update_executor_config` / `set_executor_enabled` / `set_executor_health` (read row → merge JSONB → UPDATE) also loses audit entries under concurrency (last writer wins). Consider serialising the name lookup+insert with a transaction-scoped advisory lock, and re-reading with `FOR UPDATE` before merging config.

```
    existing = get_executor_by_name(conn, name)
    if existing is not None:
```

---

## [22] MEDIUM — `cfap/repo/models.py` line 462-465

Whole-`config` read-modify-write: the row is fetched with a plain `SELECT` (no `FOR UPDATE`) and then the entire JSONB is overwritten. Two concurrent `set_model_health` calls (or a health write racing `update_model_config`/`register_model`, which also overwrites `config` wholesale in `_merge_existing`) make the last writer win — the earlier probe's entry disappears from `health_history` and unrelated config keys edited in between are silently reverted. Since health writes are the degradation signal `ModelRouter._model_health` reads, losing one can keep routing to an unhealthy model. Consider an atomic in-SQL update (`jsonb_set` + `||` with `health_history` truncated server-side) or `SELECT ... FOR UPDATE` on the row.

```
    row = conn.execute(
        "UPDATE models SET config = %s, updated_at = %s WHERE id = %s RETURNING *",
        (jsonb(cfg), now, model.id),
    ).fetchone()
```

---

## [23] MEDIUM — `cfap/dispatcher.py` line 519-524

Two precedence/robustness problems in the new `_effective_model_id` branches, both relative to the newly added `ModelRouter` contract:

1. **Priority inversion.** `ModelRouter.select_model` (and its module docstring, rule 1, plus CFAP-03 §7.2) resolves the user-specified model as `execution_config["model_id"]` **first**, then `task.model_id`. This function does the opposite: it returns `task.model_id` whenever it is set, so `execution_config["model_id"]` is never consulted. Since `_claim_queued` only routes when `dispatched.model_id is None`, a task carrying both (different) values ends up running `task.model_id` while the per-model concurrency counter is also keyed on `task.model_id` — i.e. the user's explicit `execution_config` override is silently ignored in the dispatch path.

2. **Early `return None` swallows the agent default.** When `execution_config["model_id"]` is a malformed UUID, the function returns `None` instead of falling through to the agent-default lookup. `_effective_model_id` is the only input to `per_model` (lines 1056/1067), so such a task is counted against *no* model and `max_concurrency_per_model` is bypassed for it, even though the router will later happily pick a concrete model for it.

Suggest mirroring the router's order and continuing to the agent fallback on an invalid value.

```
        exec_cfg = task.execution_config or {}
        if isinstance(exec_cfg, Mapping) and exec_cfg.get("model_id"):
            try:
                return as_uuid(exec_cfg["model_id"], "model_id")
            except ValidationError:
                return None
```

---

## [24] MEDIUM — `cfap/model_router.py` line 276-276

`pricing_unit` is read from config and echoed back in the result, but only two literals are honoured: anything that is not `per_token`/`token` — including the equally common `per_1m_tokens` / `per_1000k_tokens` — silently falls into the `Decimal(1000)` branch, so `estimated_cost` (and therefore `routing_result["estimated_cost"]`, which is persisted into `execution.input_snapshot["model_router"]`) can be off by 1000×. Given the same value is also used to sort candidates in `_sort_key` (cheapest wins), a mis-parsed unit can skew model selection too. Recommend normalising the unit explicitly and raising/deferring to a documented default for unknown values.

```
        divisor = Decimal(1) if unit in {"per_token", "token"} else Decimal(1000)
```

---

## [25] HIGH — `cfap/repo/executors.py` line 218-219

Contract violation with the docstring: an omitted `runtime_type` is filled with `_DEFAULT_RUNTIME_TYPES[...]` **before** the existing row is looked up, so it enters `columns` and `_merge_existing_executor` treats it as an explicit change. Re-registering an existing executor without passing `runtime_type` (e.g. `register_executor(conn, "ollama-a", "ollama_local")` when the row currently has `runtime_type="ollama-v2"`) silently resets the column to the default `"ollama"`, bumps the config version and writes an audit entry. Fix: apply the default only on the insert path, or track whether the caller passed it explicitly, e.g. keep `runtime_type is None` out of `raw_columns` for the merge path and use the default only in `insert_fields`.

```
    if runtime_type is None:
        runtime_type = _DEFAULT_RUNTIME_TYPES.get(normalized_type)
```

---

