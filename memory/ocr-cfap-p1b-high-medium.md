# CFAP P1-B ocr review findings（high/medium，commit 前必须修）

session_id: aaa9ed0b-628b-4ecf-b906-5742858f1212  |  files_reviewed: 8  |  comments: 18

## [11] MEDIUM — `tests/run_cfap_smoke.sh` line 93-94

Step 4 does not add coverage that step 3 does not already provide: `tests/test_cfap_dispatcher.py::test_cli_health_check` (line 893) calls `main(["--health-check"])` in-process and is included in the `test_cfap_*.py` discovery pattern used in step 3. So this step is both redundant with the unit suite and, as noted, off the DB code path. What is actually untested end-to-end is the real process entrypoint (`python -m ...`), the CLI arg → `_build_config()` path, and `db.connect()` against the freshly migrated schema — precisely the parts the `--health-check` branch skips. Suggest driving `--once` instead (optionally with `--dry-run` so no execution rows are left behind), which keeps the "Dispatcher CLI 冒烟" label honest.

```
echo "[cfap-smoke] 4/4 Dispatcher CLI 冒烟（health-check）"
"$PY" -m cfap.dispatcher --health-check
```

---

## [12] MEDIUM — `cfap/dispatcher.py` line 940-942

N+1 queries on the hot polling loop. `_effective_model_id()` issues a `SELECT * FROM agents ...` whenever `task.model_id` is NULL, and it is called once per active task here (up to the `list_by_statuses` default of 1000) plus once per queued candidate in the loop below (`max(100, max_concurrency * 10)`). `_scan_timeouts` has the same shape: `tasks_repo.get()` per non-terminal execution plus `_timeout_seconds_for()` (an `executors` query) per execution, and `_maybe_timeout()` recomputes `_timeout_seconds_for()` again for the same task. With `poll_interval_s=1.0` this is thousands of round-trips per second for the same, rarely changing, agent/model/executor rows.

Cache the resolved values per round (e.g. a `dict` keyed by `agent_id` / `executor_id` passed down, or a small per-`dispatch_once` memo) so each distinct agent/executor is looked up at most once.

```
        per_model: Counter = Counter()
        for t in active_tasks:
            model_id = self._effective_model_id(t)
```

---

## [13] MEDIUM — `cfap/dispatcher.py` line 151-154

The env conversion happens outside the `try` block below, so a malformed value (`CFAP_DISPATCHER_POLL_INTERVAL_S=abc`, or `MAX_CONCURRENCY=1.5` for the `int` caster) escapes as a raw `ValueError`/`TypeError` instead of the documented `ValidationError`. Either move the loops inside the existing `try`, or wrap each cast:

```python
try:
    overrides[name] = caster(raw)
except (TypeError, ValueError) as exc:
    raise ValidationError(f"环境变量 {suffix} 无效: {exc}") from exc
```

```
        for suffix, (name, caster) in float_vars.items():
            raw = source.get(f"{ENV_PREFIX}{suffix}")
            if raw not in (None, ""):
                overrides[name] = caster(raw)
```

---

## [14] MEDIUM — `cfap/dispatcher.py` line 983-983

`lease_token` is an authorization credential: `TaskManager._verify_lease` / `ExecutionManager._verify_lease` accept a request as lease-owned purely by matching this UUID. Writing it into `task_events.event_data` persists it in an append-only audit table (`trg_task_events_append_only` forbids UPDATE/DELETE, so it can never be scrubbed or rotated out of history), and that same table is read back through `TaskManager.get_task_events` for the task timeline. Anyone with read access to task events therefore obtains a live token that lets them drive task/execution state transitions as the dispatcher. Record only non-authorizing provenance (`owner_id`, and at most the `task_leases` row id) in the event payload.

```
                    event_data={"owner_id": self.owner_id, "lease_token": str(token)},
```

---

## [15] MEDIUM — `cfap/dispatcher.py` line 1173-1175

This step runs on every poll (default `poll_interval_s = 1.0`) and pulls up to `list_by_statuses`' default 1000 non-terminal executions, then issues 2-3 extra round-trips per row — `tasks_repo.get()` in the loop plus `get_executor()` inside `_timeout_seconds_for()` — even though the vast majority of rows can never be timed out (`started_at IS NULL`, or the deadline not yet reached). Since `executions.started_at` and `tasks.timeout_seconds` are both in SQL, push the filter into the query (e.g. `WHERE status IN (...) AND started_at IS NOT NULL`, ideally joined against the effective timeout) so one statement returns only real candidates instead of re-scanning the whole non-terminal set each second.

```
        for execution in executions_repo.list_by_statuses(
            self.conn, NON_TERMINAL_EXECUTION_STATUSES
        ):
```

---

## [16] HIGH — `cfap/dispatcher.py` line 715-716

Guard mismatch causes a crash on empty-string `runtime_execution_id`.

`_reconcile_single_execution` treats only `None` as "not submitted yet" (`is None`), but `_query_runtime` uses a falsy test (`if not execution.runtime_execution_id: return None`). For an execution whose `runtime_execution_id` is `""` (the manager's validation in `update_execution_status` only checks `isinstance(str)`/length, so `""` is accepted, and the column has no default), the `is None` branch is skipped, `_query_runtime` returns `None`, and the value is handed to `_apply_runtime_result`, where `runtime.get("status")` raises `AttributeError: 'NoneType' object has no attribute 'get'`. Because `dispatch_once` runs the whole round in one transaction, that aborts the entire scheduling round (and, in the standalone case, rolls back everything done so far) on every poll, permanently.

Align the two tests so the empty string follows the `RUNTIME_ID_MISSING` path.

```
        if execution.runtime_execution_id is None:
            if execution.status == "created":
```

---

## [17] HIGH — `cfap/dispatcher.py` line 1111-1119

The `LeaseLost` fallback re-applies the `created -> submitted` transition unconditionally, but `LeaseLost` can also come from the *second* call (`submitted -> running`). In that case the first transition already persisted (each manager call runs in its own savepoint, so it survives), the row is now `submitted`, and re-requesting `submitted` hits `validate_execution_transition("submitted", "submitted")` — `EXECUTION_TRANSITIONS["submitted"] == {"running"}` — so `update_execution_status` raises `InvalidTransition` instead of `LeaseLost`. That exception is not caught here (or in `_claim_queued` / `_reconcile_single_execution`), so it aborts `dispatch_once`; `_unit_of_work` then rolls back the whole round, discarding the `runtime_execution_id` that was just recorded even though the runtime already started the execution. The next round sees `created` with no runtime id and calls `adapter.start_execution` again — exactly the duplicate-submission the module docstring / CFAP-03 §4.5 forbids. Make the fallback status-aware (re-read the execution and only advance from `created`), and consider persisting `runtime_execution_id` in its own committed unit before the outer round can be rolled back.

```
        except LeaseLost:
            # runtime 已启动但租约失效：仍要记录 runtime_execution_id，避免重复提交
            submitted = self.executions.update_execution_status(
                execution.id,
                "submitted",
                runtime_execution_id=runtime_execution_id,
                lease_token=None,
                actor=self.owner_id,
            )
```

---

