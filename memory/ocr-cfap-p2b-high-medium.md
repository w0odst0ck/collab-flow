# CFAP P2-B ocr review findings（high/medium，commit 前必须修）

session_id: 1d28729d-422e-4812-b5c3-b02159e7ed8c  |  files_reviewed: 6  |  comments: 17

## [5] MEDIUM — `cfap/dispatcher.py` line 1271-1275

Contract/docstring mismatch with real consequences: the docstring states that an invalid response structure must yield `_RUNTIME_UNAVAILABLE`, but here any `Mapping` that lacks a usable `runtime_execution_id` / `runtime_session_id` is returned as `None`, i.e. "runtime 确认不存在". Callers (`_reconcile_single_execution` created branch and `_start_execution`) then proceed to submit again — exactly the duplicate submission this reconciliation step exists to prevent. Only an *empty* mapping should be interpreted as "absent"; a non-empty response without a runtime id should be treated as unconfirmable.

```
        runtime_execution_id = response.get("runtime_execution_id")
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id:
            runtime_execution_id = response.get("runtime_session_id")
        if not isinstance(runtime_execution_id, str) or not runtime_execution_id:
            return None
```

---

## [6] MEDIUM — `cfap/dispatcher.py` line 812-815

This `_maybe_timeout` call is a guaranteed no-op: `executions.started_at` is stamped only on the transition into `running` (`execution_manager.py:312`, and `EXECUTION_TRANSITIONS` has no path back to `created`), so for a `created` execution `_maybe_timeout` returns at `if execution.started_at is None`. Combined with the new early return, an execution whose runtime is unreachable now stays `created` forever — whereas before this change a failed `start_execution` always moved it to `failed` and into the retry path. The Task therefore stays in `dispatching`/`running` (`_CONCURRENCY_TASK_STATUSES`) and permanently occupies a global/per-agent/per-model concurrency slot. Bound the state explicitly (e.g. task-level deadline from `task.created_at`/`task.started_at` + timeout, or retry accounting → `RUNTIME_ID_MISSING`/`START_FAILED` path) instead of relying on the execution timeout check here.

```
                if found is _RUNTIME_UNAVAILABLE:
                    # runtime 不可达：保留 created 等待下一轮对账，不盲目失败重试
                    self._maybe_timeout(task, execution, result)
                    return self.executions.get_execution(execution.id)
```

---

## [7] MEDIUM — `cfap/event_worker.py` line 232-233

`position` (the array index in the raw `list_events` response) is **not** a stable event identity across reconcile rounds. `OpenMAAdapter.list_events` returns the runtime's raw `data` list, and elsewhere in this codebase the event feed is read descending (`_fetch_events_desc`), so as new events arrive the index of an existing event shifts. Two consequences:

1. Two *different* events of the same type can land on the same index in different rounds → the second one collides on `uk(execution_id, runtime_event_id)`, is counted as `duplicates` and is never persisted/processed (silent event loss).
2. The *same* event gets a *new* key in a later round → it is persisted and processed again; since `_record_usage` falls back to `provider_request_id = event.runtime_event_id` when `model_request_id` is missing, the duplicate pre-check misses and a second `model_usages` row is inserted → double-counted usage/cost.

Prefer the content digest (step 5) here, or fold a payload digest into the key so it stays stable, e.g. `gen:<type>:idx:<position>:sha:<canonical_digest>`.

```
    if position is not None:
        return _clamp_runtime_event_id(f"gen:{raw_type}:idx:{position}")
```

---

## [8] MEDIUM — `cfap/event_worker.py` line 852-855

`list_execution_events` orders by `received_at ASC, id ASC LIMIT n`, i.e. it returns the **oldest** `n` rows. Both helpers here need the opposite end of history:

- `_turn_interrupt_and_message`: for an execution with >1000 events the current turn (the newest `agent.message` / `user.interrupt`, and the idle event itself) is truncated away, so `_handle_idle` records `completed` with `output=None` and loses the agent's final message (and may miss a pending interrupt, cancelling the wrong way).
- `_is_stale_terminal_event`: already-processed terminal events are typically the recent ones, so the stale/late-event guard silently stops working past 1000 events (only the `EXECUTION_FINAL_STATUSES` re-check in `_apply_terminal` saves the state).

Either add a repo helper that selects the newest rows (`ORDER BY received_at DESC, id DESC LIMIT n`, reversed in Python), or narrow the query (latest `user.message` boundary, latest processed terminal event) instead of scanning the whole prefix. The same applies to the `limit=1000` fetch in `_is_stale_terminal_event`, which additionally re-runs `_event_order_key` (ISO parsing) per event on every terminal event.

```
        with db.transaction(self.conn):
            events = events_repo.list_execution_events(
                self.conn, idle_event.execution_id, limit=1000
            )
```

---

## [9] MEDIUM — `cfap/event_worker.py` line 635-641

The duplicate check loads up to 10000 fully-materialised `model_usages` rows (`SELECT *`, including the `raw_usage` JSONB) for the execution on **every** `span.model_request_end` event, then linear-scans them in Python. Cost per execution grows O(events × usages) and memory with each extra model call — this is the hot path of `process_pending`/`reconcile_events`. A targeted lookup is both cheaper and race-safer, e.g. add `cost_repo.get_model_usage_by_provider_request_id(conn, execution_id=..., provider_request_id=...)` (`SELECT ... WHERE execution_id = %s AND provider_request_id = %s LIMIT 1`), ideally backed by a unique index on `(execution_id, provider_request_id)` so concurrent workers cannot insert two rows for the same request.

```
        existing = [
            usage
            for usage in cost_repo.list_model_usages(
                self.conn, execution_id=event.execution_id, limit=10000
            )
            if usage.provider_request_id == provider_request_id
        ]
```

---

## [10] MEDIUM — `cfap/event_worker.py` line 432-434

Wrapping the whole batch in one `db.transaction` means every row lock taken by `process_event` (`get_execution_event(..., for_update=True)`, plus `get_for_update` on `executions` / `tasks` inside ExecutionManager/TaskManager) is held until the **entire batch** commits — PostgreSQL does not release locks on `ROLLBACK TO SAVEPOINT`. With `limit=1000` that is a long lock chain across many executions, which (a) blocks the Dispatcher and any second worker, and (b) makes the batch vulnerable to deadlock/lock-detected aborts, rolling back work already done for unrelated executions. Since `process_event` is already self-contained transactionally and reports failures as dicts, prefer selecting the ids in a short transaction and then committing per event:

```python
with db.transaction(self.conn):
    events = events_repo.list_unprocessed_execution_events(self.conn, limit=limit)
events = sorted(events, key=_event_order_key)
for event in events:
    res = self.process_event(event.id)  # own transaction/savepoint
```

This also keeps the already-existing `retry_failed_event` semantics usable from another process.

```
        with db.transaction(self.conn):
            events = events_repo.list_unprocessed_execution_events(self.conn, limit=limit)
            events = sorted(events, key=_event_order_key)
```

---

## [11] MEDIUM — `cfap/openma_adapter.py` line 431-435

`return None` here means "runtime 确认不存在该执行" — the Dispatcher (`_lookup_runtime_execution` → `_reconcile_single_execution` created-branch) reacts by calling `start_execution` again, which will create a **second** OpenMA session and deliver the turn twice. That is precisely the duplicate the reconciliation is meant to prevent.

The lookup is inconclusive, not negative, in two routine cases:
- `_sessions_by_execution` is an in-process cache, so after a Dispatcher crash/restart (the primary scenario this method targets — 「提交后崩溃对账」) it is always empty;
- the fallback `_find_session_by_execution` reads only one page (`GET /v1/sessions?limit=100&order=desc`), so any session older than the newest 100 is silently treated as missing.

Per the base contract in `runtime_adapter.find_execution`, an *unconfirmed* result must raise so the caller keeps the Execution in a reconcilable state; only a truly exhaustive search should return None. Suggest either paginating until `has_more`/an empty page (or filtering server-side by metadata) so None really means "not found", or raising `RuntimeUnavailable`/returning a sentinel when the scan hit the page limit while the target execution is still within the scanned window.

```
        session_id = self._recall_session(execution_id)
        if session_id is None:
            existing = self._find_session_by_execution(str(execution_id))
            if not isinstance(existing, Mapping) or not existing.get("id"):
                return None
```

---

## [12] MEDIUM — `cfap/event_worker.py` line 496-496

`reconcile_events` calls `list_events` **once** and never uses the `cursor` argument of the adapter interface (`RuntimeAdapter.list_events(runtime_execution_id, cursor=None)`), yet the docstring promises "拉取运行时全量事件". `OpenMAAdapter.list_events` is hard-capped at one page (`_DEFAULT_EVENT_PAGE_SIZE * 2` = 100 events, `cfap/openma_adapter.py:736-754`) and — unlike `_fetch_events_desc`, which explicitly asks for `order=desc` — sends no `order`, so it returns the runtime's default (oldest-first) page. Consequence: for any session with more than 100 events, exactly the events this function exists to recover (`session.status_idle`, `session.error`, trailing `span.model_request_end`) are the ones never fetched, and the summary still reports `"status": "ok"` with `fetched=100`, so the caller has no signal that reconciliation is incomplete. Please loop over pages until the cursor is exhausted (or fetch desc and stop once all pending events are covered), and surface "truncated/partial" in the summary when the page cap is hit.

```
            raw_events = self.adapter.list_events(runtime_execution_id)
```

---

## [13] MEDIUM — `cfap/event_worker.py` line 405-407

`except NotFoundError: raise` is meant for the "event row is missing" case at the top of the block, but it also re-raises every `NotFoundError` produced **inside** `_apply_event` (`_record_usage`/`_handle_idle`/`_handle_session_error` re-raise when the Execution row is gone, `_apply_terminal` → `ExecutionManager.get_execution` does the same). That breaks the contract stated in this function's docstring and in the module header ("处理失败…返回失败 dict，不抛崩溃"), and the blast radius is a whole batch: `reconcile_events` calls `self.process_event(...)` with no `try`, and `process_pending` runs the loop inside one outer transaction, so a single such event aborts the sweep and rolls back every event already applied in it. Distinguish the two cases instead of matching on the exception type alone.

```
        except NotFoundError:
            raise
        except Exception as exc:  # noqa: BLE001 - 处理失败不崩溃，保留可重试状态
```

---

## [14] MEDIUM — `cfap/event_worker.py` line 442-443

Failed events keep `processed = FALSE` and are re-selected forever: `list_unprocessed_execution_events` orders by `received_at ASC, id ASC`, so the oldest (i.e. permanently failing) events sit at the head of every sweep. There is no attempt counter, no backoff and no dead-letter state, and `cfap_execution_events_guard` only allows `processed`/`processed_at` to be updated, so nothing can record "this event failed N times". Two consequences: (1) a deterministic failure (e.g. `model_usage.input_tokens="abc"` → `ValidationError`, which `_as_nonneg_int` raises on every retry) is retried on every scheduler tick forever; (2) once the number of poison events reaches `limit`, **no newer event is ever processed again** — the queue is permanently head-of-line blocked, with `failed` just growing in the returned counters.

```
                elif status == "failed":
                    failed += 1
```

---

## [15] MEDIUM — `cfap/event_worker.py` line 940-943

When the execution is in `cancelling`, `_ensure_running` has no mapping for it (state_machine: `cancelling → cancelled` only), so `current.status != "running"` and the `completed`/`failed` transition is silently skipped: no status change, no `_sync_task_for_execution`, and yet `process_event` still calls `mark_execution_event_processed`, so the terminal event can never be re-applied. The result is a permanently stranded execution (`cancelling`) with a Task stuck in `running` — and since `cancel_execution(confirmed=True)` is nowhere else in production code (only here at line 934), nothing will ever move it out. Make the case explicit: either confirm the cancellation when a terminal outcome arrives for a `cancelling` execution, or leave the event retryable / surface it in the result instead of returning `status="processed"`.

```
            elif target_status == "completed":
                if current.status != "running":
                    current = self._ensure_running(current, actions)
                if current.status == "running":
```

---

## [16] HIGH — `cfap/openma_adapter.py` line 444-447

`_fetch_events_desc(session_id)` only returns the **newest** `_DEFAULT_EVENT_PAGE_SIZE = 50` events (`order=desc`, no pagination), while `user.message` is the *oldest* event of the session. So for any session whose turn produced more than 50 events (routine: agent messages, spans, tool calls — see `_derive_result` which itself expects long event chains), `has_turn` is False and `find_execution` answers "confirmed not submitted" for an execution that is actually running. The Dispatcher then re-enters `_start_execution` on the same session (extra POST per round, and a second turn if the runtime's `Idempotency-Key` window has expired), or — when `_find_session_by_execution` also misses because it scans only one page of 100 sessions — creates a brand-new session. Same for the pre-submit lookup in `_reconcile_single_execution`. Either paginate to the oldest page (or raise the limit) and/or treat a non-fresh session (existing events / `running`/`rescheduling`/`idle` status) as evidence the turn was submitted; when the situation genuinely cannot be confirmed, raise instead of returning `None` so the Dispatcher keeps the reconcilable state.

```
        has_turn = any(
            isinstance(event, Mapping) and event.get("type") == "user.message"
            for event in events
        )
```

---

