# CFAP P1-A ocr review findings（high/medium，commit 前必须修）

session_id: 22499c9d-1a55-4586-88c2-11f74f217bea  |  files_reviewed: 19  |  comments: 33

## [15] MEDIUM — `cfap/migrations/001_init.sql` line 385-388

The guard does not enforce the one-way transition this file (and `cfap/repo/events.py`) documents: "只允许把 processed / processed_at 从 FALSE 标记为 TRUE". Since `processed` / `processed_at` are the only columns left unchecked, an UPDATE may flip `processed` back TRUE -> FALSE (or clear `processed_at`). `mark_execution_event_processed(..., processed=False)` in the repo layer makes that reachable, and the sweep in `list_unprocessed_execution_events()` would then re-deliver an already-handled event, causing duplicate side effects (e.g. duplicate `model_usages` / `cost_ledger` entries for the same runtime event).

```
       OR NEW.received_at IS DISTINCT FROM OLD.received_at THEN
        RAISE EXCEPTION 'execution_events only allows updating processed / processed_at';
    END IF;
    RETURN NEW;
```

---

## [16] MEDIUM — `cfap/migrations/001_init.sql` line 322-322

This file is designed to be replayed on every deploy (`cfap/migrate.py` executes *all* migration files in one transaction each run and only logs "re-applied"; `recorded` never causes a skip). On the first apply the tables are empty, but once populated, the ~30 unqualified `CREATE INDEX` statements below each request an ACCESS EXCLUSIVE lock on the live table before the `IF NOT EXISTS` short-circuit, and `CREATE OR REPLACE FUNCTION` on the two trigger functions does the same for every statement touching them. Because everything runs in a single transaction, those locks are held until commit, so a routine `python -m cfap.migrate` can stall the whole CFAP workload (tasks / execution_events / cost_ledger are the highest-churn tables).

```
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status);
```

---

## [17] MEDIUM — `cfap/migrations/001_init.sql` line 13-15

`models`, `tasks`, `agents`, `executions`, `approvals`, `artifacts` are created unqualified (no `CREATE SCHEMA cfap` / `SET search_path`) under `IF NOT EXISTS`. If the target database/schema already contains any table with one of these generic names — very likely for `tasks`, `models`, `agents`, `approvals` — the statement is a silent no-op: the CFAP constraints, CHECKs and indexes are never created, `cfap/migrate.py` still records `001_init.sql` in `schema_migrations` and prints "applied", and the repo layer will then read/write the pre-existing foreign table (overlapping columns such as `id`, `status`, `title`, `metadata`, `created_at` mean the mismatch is not always an obvious "column does not exist" error). Consider a dedicated schema, or asserting after creation that each required column/constraint exists.

```
CREATE TABLE IF NOT EXISTS models (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name            VARCHAR(128) NOT NULL,
```

---

## [18] MEDIUM — `cfap/migrate.py` line 63-66

`recorded` is computed but never used to skip execution: every run re-executes the full SQL of already-applied files. That makes `schema_migrations` purely decorative and turns the whole system into a hard dependency on *every* current and future migration file being idempotent — a single non-idempotent file added later (plain `INSERT` seed data, `ALTER TABLE ... ADD COLUMN` without `IF NOT EXISTS`, a backfill, `CREATE INDEX CONCURRENTLY`) will break every subsequent migration run, and the failure appears only at deploy time rather than when the file is added. Also a modified-but-already-recorded file is silently re-run with no detection. Suggest skipping recorded files by default (with an explicit `force`/`rerun` flag and an optional checksum of the file content for audit).

```
                    recorded = conn.execute(
                        "SELECT 1 AS hit FROM schema_migrations WHERE filename = %s", (path.name,)
                    ).fetchone() is not None
                    conn.execute(sql)
```

---

## [19] MEDIUM — `cfap/repo/cost.py` line 233-235

`reason` is a dead parameter here: it is never persisted (cost_ledger has no comment column) and never contributes to `key`, so the only observable effect of passing it is the conditional `_check_len(key, 128, ...)`. That check is also logically misplaced — the length of `key` does not depend on `reason` at all (and `record_cost_entry` already validates `idempotency_key` length unconditionally further down). As a result callers who pass a reversal reason (e.g. "pricing correction v1 -> v2") silently lose the audit trail, and validation behaves differently depending on an unrelated argument. Either drop the parameter, or make it meaningful (e.g. append a sanitized/hashed suffix to the key, or record the reason in the event log).

```
    key = idempotency_key or f"reversal:{original.id}"
    if reason:
        _check_len(key, 128, "idempotency_key")
```

---

## [20] MEDIUM — `cfap/repo/executions.py` line 40-41

JSONB columns here are wrapped with `jsonb()` but never normalized with `models.jsonable()`, unlike `cfap/repo/events.py` which does `jsonb(jsonable(...))` for `event_data`/`payload`. `Execution.output` is declared as `Any` and `ExecutionManager.update_execution_status()` forwards the caller's raw `output` object straight into `update_status()`/`update_fields()` (only `record_execution_result()` applies `jsonable()`), so a Decimal/UUID/datetime anywhere inside `output` reaches psycopg's default `json.dumps` and raises a bare `TypeError` from inside `conn.execute` instead of a `ValidationError` — the same gap applies to `input_snapshot` when a caller bypasses the manager. Normalizing in the repo layer (which owns the JSONB contract) closes both paths; it also gives a deep copy so later mutation of the caller's dict cannot alter already-built parameters.

```
        if key in _JSONB_COLUMNS:
            prepared[key] = jsonb(value)
```

---

## [21] MEDIUM — `cfap/errors.py` line 63-66

`ExecutionClosed` is a conflict-type failure (it carries `ConflictError`'s code 10003) but inherits `CfapError` directly, unlike its siblings `IdempotencyConflict` and `LeaseHeld` which subclass `ConflictError`. Any handler that maps conflicts by `except ConflictError` (e.g. to return HTTP 409 per CFAP-03 §13) will miss `ExecutionClosed` and surface it as an unexpected 500, even though the numeric code says 10003. Inheriting `ConflictError` also removes the hand-copied `code`, so the two cannot drift apart.

```
class ExecutionClosed(CfapError):
    """已进入终态（completed/failed/cancelled）的 Execution 不得被覆盖。"""

    code = 10003
```

---

## [22] MEDIUM — `cfap/execution_manager.py` line 553-555

Dead code: the last `return self._transition(...)` is unreachable. Per `EXECUTION_TRANSITIONS` in state_machine.py, `running` is the **only** status whose target set contains `cancelling`, and that case is already handled by the `if execution.status == "running"` branch above (as are `cancelled` / `cancelling`). So `validate_execution_transition(execution.status, "cancelling")` always raises `InvalidTransition` here and the following line can never execute.

It is also a latent trap: if the transition table ever gains another source state for `cancelling`, this fallback path would silently drop `runtime_event_id` / `event_payload`, losing the dedupe guarantee that every other transition path relies on.

Suggest replacing the two lines with an explicit error so the intent is unambiguous and no stale path is left behind.

```
            # 其它状态：交给状态机判定（created / submitted 等不可取消）
            validate_execution_transition(execution.status, "cancelling")
            return self._transition(execution, "cancelling", actor=actor)
```

---

## [23] MEDIUM — `cfap/execution_manager.py` line 432-441

The return value of `append_execution_event` is ignored here, which breaks the idempotency contract this class otherwise implements. `events_repo.append_execution_event` uses `ON CONFLICT (execution_id, runtime_event_id) DO NOTHING` and returns `None` when the event already exists; `_transition()` treats that as "duplicate event → return unchanged". In this branch, however, `update_fields` has **already** overwritten `output` before the dedupe is attempted, so replaying the same `runtime_event_id` with a different payload silently changes the recorded result while `execution_events` keeps only the original event — the audit trail and the row diverge. The same pattern exists in `record_execution_error`.

Additionally `payload={"status": "success"}` is misleading: no status transition happens on this path, so the event claims a status the execution may not have (e.g. still `running`).

```
            updated = executions_repo.update_fields(self.conn, execution.id, {"output": normalized_output})
            events_repo.append_execution_event(
                self.conn,
                execution.id,
                "result_recorded",
                runtime_event_id or _internal_runtime_event_id("result_recorded"),
                payload={"status": "success"},
                processed=True,
            )
            return updated
```

---

## [24] MEDIUM — `cfap/execution_manager.py` line 375-376

`output` is written to the JSONB column without going through `jsonable()`, unlike every other JSONB write in this file (`_snapshot_from_task`, `create_execution`'s `input_snapshot`, `_transition`'s payload, and `record_execution_result`, which does `normalized_output = jsonable(output)` for the same column).

`repo/executions._prepare_fields` wraps the value in `Jsonb(...)`, and psycopg serialises it with plain `json.dumps`, so a `Decimal`, `UUID`, `date`/`datetime` or `set` anywhere inside `output` raises a TypeError at execute time and aborts the whole transaction (including the state transition and event write). Passing e.g. an LLM usage dict with `Decimal("0.0021")` through this method would fail, while the equivalent `record_execution_result` call succeeds.

```
            if output is not None:
                extra["output"] = output
```

---

## [25] MEDIUM — `cfap/migrations/001_init.sql` line 267-268

`idempotency_key` is narrower than the key the application derives for it. `cfap/repo/cost.py::derive_idempotency_key` builds `f"{usage_id}:{cost_type}:{pricing_version or 'unspecified'}"`, and this schema allows the components to be 36 (UUID text) + 32 (`cost_type VARCHAR(32)`, width-checked in `record_cost_entry`) + 1 + 64 (`pricing_version VARCHAR(64)`, also width-checked) + 1 = 134 characters. Any legitimate (usage_id, cost_type, pricing_version) triple near the declared limits therefore overflows this column: the insert aborts with `value too long for type character varying(128)`, and because cost booking runs inside the execution/event transaction this loses the ledger entry for a usage that was actually incurred. Same risk applies to caller-supplied keys (`reverse_cost_entry` builds `reversal:{uuid}` = 45, so only the derived form overflows). Please widen the column (e.g. `VARCHAR(160)`/`VARCHAR(255)`) or bound `pricing_version`/`cost_type` so that 36 + len(cost_type) + len(pricing_version) + 2 always fits.

```
    pricing_version  VARCHAR(64),
    idempotency_key  VARCHAR(128) NOT NULL UNIQUE,
```

---

## [26] MEDIUM — `cfap/migrations/001_init.sql` line 323-325

These three single-column indexes cannot serve the access pattern the repository actually uses. `cfap/repo/tasks.py::list_tasks` issues `WHERE status = %s ... ORDER BY priority DESC, created_at DESC, id DESC LIMIT %s OFFSET %s` (the queue/console listing the §8.1 index list was written for), and with only `idx_tasks_status`, `idx_tasks_priority`, `idx_tasks_created_at` PostgreSQL must fetch every queued row through one index and then perform an explicit sort — cost grows linearly with the queue backlog and repeats on every poll/deep `OFFSET`. Please add a covering composite index matching the predicate + ordering, and keep the single-column ones only if other queries need them.

```
CREATE INDEX IF NOT EXISTS idx_tasks_priority ON tasks (priority);
CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_agent_id ON tasks (agent_id);
```

---

## [27] MEDIUM — `cfap/repo/cost.py` line 26-29

`_decimal` accepts non-finite values: `Decimal(str(float('inf')))` → `Decimal('Infinity')` and `Decimal(str('nan'))` → `Decimal('NaN')` both succeed, so `amount` / `quantity` / `unit_price` / `exchange_rate` / `amount_base` can reach the INSERT in a non-finite state. PostgreSQL `numeric` has no Infinity, so those inputs surface as a raw `psycopg.errors.InvalidTextRepresentation`/`NumericValueOutOfRange` instead of a `ValidationError`; worse, `NaN` **is** accepted by `numeric` and is silently stored, which then poisons every downstream aggregation (`SUM(amount)`, budget vs. `tasks.actual_cost` comparisons — `NaN` sorts greater than all numbers in PG) and can bypass the budget guard. `TaskManager._validate_budget` already rejects this with `if not value.is_finite()`, so the cost ledger is the only money-touching path missing the check.

```
    try:
        return Decimal(str(value))
    except Exception as exc:  # noqa: BLE001 - 统一转 ValidationError
        raise ValidationError(f"{field_name} 不是合法数值: {value!r}") from exc
```

---

## [28] MEDIUM — `cfap/repo/cost.py` line 186-189

On an `idempotency_key` hit the existing row is returned unconditionally, without checking it corresponds to the requested `task_id` (or `cost_type` / `amount`). `cost_ledger.idempotency_key` is a globally unique column, and callers may pass it explicitly (`reverse_cost_entry` does, and `tests/test_cfap_idempotency.py:339` passes a caller-built key). So a key collision across tasks silently drops the second cost entry and hands the caller *another task's* ledger row reported as `created=False` — the cost is lost with no signal, and task-level aggregation of `cost_ledger` becomes wrong. Note the inconsistency with the sibling path in `ExecutionManager.create_execution` (execution_manager.py:214), which explicitly raises `IdempotencyConflict` when a reused idempotency key belongs to a different task; the cost repo should apply the same contract.

```
    existing = get_cost_entry_by_key(conn, idempotency_key)
    if existing is None:  # 理论上不可达
        raise ValidationError(f"成本落账幂等冲突但未找到已有条目: {idempotency_key}")
    return existing, False
```

---

## [29] MEDIUM — `tests/run_cfap_smoke.sh` line 78-78

The connection-failure message dumps the whole `CFAP_DATABASE_URL`, which is a libpq DSN containing the user **and password**. This script is the documented entry point for CI as well as local runs: as soon as a real `CFAP_DATABASE_URL` is injected in a pipeline, any connectivity failure writes production credentials into the build log. Print the variable name / host only, never the expanded DSN.

```
    echo "[cfap-smoke] 无法连接 PostgreSQL（CFAP_DATABASE_URL=${CFAP_DATABASE_URL}）" >&2
```

---

## [30] MEDIUM — `cfap/execution_manager.py` line 282-286

`_transition()` accepts `actor` but never reads it: the body only writes `execution_events` (whose table has no `actor` column) and no `task_events` row, so the caller-supplied actor is validated in every public method (`update_execution_status` / `record_execution_result` / `record_execution_error` / `cancel_execution` / `recover_execution`) and then silently discarded. Execution status changes therefore have no audit trail of *who* triggered them, unlike Task transitions (`_apply_transition` writes `actor` into `task_events`). Either persist the actor (e.g. inside the event payload, or via a companion task event) or drop the parameter so callers do not believe it is recorded.

```
        payload = {
            "from_status": execution.status,
            "to_status": to_status,
            **jsonable(dict(event_payload or {})),
        }
```

---

## [31] MEDIUM — `cfap/task_manager.py` line 431-432

`update_task` only guards `execution_config` by status; every other field (including `budget_limit`, `max_retries`, `approval_policy`, `metadata`) can be rewritten after the Task reached a terminal status (`accepted` / `rejected` / `failed` / `cancelled`, and `completed`). Lowering `budget_limit` or changing `approval_policy` post-facto can rewrite history used by cost/approval reporting while the status machine refuses any further transition. `submit_task`/`cancel_task` are strictly status-guarded, so this asymmetry looks like an oversight — reject edits on terminal tasks (or explicitly document them as "amendment").

```
            if "budget_limit" in changes:
                validated["budget_limit"] = self._validate_budget(changes["budget_limit"])
```

---

## [32] HIGH — `cfap/migrations/001_init.sql` line 4-4

The header declares this file is replayable ("本文件可重复执行"), and `cfap/migrate.py` really does re-execute it inside one transaction on every deploy. But `CREATE TABLE IF NOT EXISTS` only applies the *first* definition: none of the ~25 inline `CHECK` / `UNIQUE` constraints declared here are re-verified or re-added afterwards (unlike the indexes and triggers, which have their own `IF NOT EXISTS` / `pg_trigger` guards). So once a database has been created from this file, any later edit — adding a status to `tasks_status_check`, a non-negative CHECK, a new column — is silently a no-op on already-migrated environments while `migrate.py` still prints "re-applied (idempotent)". Production then runs with a weaker schema than the file describes (and than `cfap/state_machine.py` / `cfap/models.py` expect), i.e. constraint-less rows get written without any error. Either add per-constraint guards, e.g. `DO $$ IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='tasks'::regclass AND conname='tasks_status_check') THEN ALTER TABLE tasks ADD CONSTRAINT ... ; END IF; $$;`, or freeze 001 and express every subsequent change as a new numbered file with its own ALTER/DO block (which is what `schema_migrations` is for).

```
-- 幂等要求：本文件可重复执行（IF NOT EXISTS / OR REPLACE / DO 块条件建触发器）。
```

---

