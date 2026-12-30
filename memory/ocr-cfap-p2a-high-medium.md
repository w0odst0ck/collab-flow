# CFAP P2-A ocr review findings（high/medium，commit 前必须修）

session_id: 407299fb-dedd-4caf-ad57-d92c44cb0ee7  |  files_reviewed: 5  |  comments: 7

## [4] MEDIUM — `cfap/openma_adapter.py` line 726-727

`get_usage()` breaks its own degradation contract here. `get_session()` maps a 404 to `{"status": "not_found"}` (no `usage` key), so control falls into this `else` branch, and `_fetch_events_desc()` calls `_request()`, which re-raises `RuntimeRequestFailed` on 404. Result: querying usage for a purged/archived session raises instead of returning the documented zero/`unknown` dict that the base class (`RuntimeAdapter.get_usage`) guarantees, and any future caller (Event/usage worker) will see an unexpected exception for a merely-missing session. Add a guard for the `not_found` session (or catch `RuntimeRequestFailed` with `status_code == 404` from `_fetch_events_desc`) and return the zero-usage dict.

```
            events = self._fetch_events_desc(session_id)
            usage_event = _first_event(events, "session.usage")
```

---

## [5] MEDIUM — `cfap/openma_adapter.py` line 548-549

`_derive_result` decides "completed" purely from "session is idle + the newest `session.status_idle` has stop_reason=end_turn", without checking that this idle event is **newer than the `user.message` that started the current turn**. That correlation is missing even though the same file already applies it for `user.interrupt` (via `_event_index` comparison against `message_event`).

Consequence on the documented reuse path (`start_execution` reuses `request.runtime_session_id` / `runtime_execution_id` instead of creating a session): the session already contains a previous turn's `session.status_idle{end_turn}` and `agent.message`. In the window between the POST returning 200 and OpenMA flipping `session.status` to `running`, a poll sees `status == "idle"` with the *stale* idle event and immediately reports `completed`, and `output` is the *previous* turn's `agent.message` — the Dispatcher then completes the Execution/Task with wrong data (and `user.interrupt` recency cannot save it, since the interrupt comparison only runs inside the end_turn branch and both stale message and stale idle are older than nothing). A second turn whose `user.message` is queued/rejected likewise reads as instant success.

Suggest requiring `last_idle` to be newer than the newest `user.message` (fall back to `running` otherwise), and picking `message_event` only among events newer than that `user.message`.

```
        # events 为倒序（最新在前）
        last_idle = _first_event(events, "session.status_idle")
```

---

## [6] HIGH — `cfap/dispatcher.py` line 1129-1140

`_record_agent_session` runs inside the round's implicit transaction (`db.connect()` uses `autocommit=False`, and only `_persist_runtime_submission` commits). If the INSERT fails at the **DB** level (FK violation, value too long for `session_status`/`session_type VARCHAR(32)`, connection/deadlock error), PostgreSQL puts the transaction in the aborted state; swallowing the exception with `pass` means the very next statement — `self.tasks.transition_task(...)` at line 1283 — raises `psycopg.errors.InFailedSqlTransaction`, which is *not* caught by the `except (LeaseLost, InvalidTransition)` below. So a "harmless" mapping failure actually aborts the whole round and rolls back the `submitted -> running` transition (losing `runtime_execution_id` persistence in the non-standalone/test path). The comment/claim "映射失败不影响调度主链路" therefore does not hold. Wrap the write in a savepoint (`cfap.db.transaction`, which is exactly the SAVEPOINT helper the codebase already provides) so only the mapping statement is rolled back, and make the failure observable instead of silently discarded.

```
        try:
            agent_sessions_repo.insert_agent_session(
                self.conn,
                task_id=task.id,
                execution_id=execution.id,
                agent_id=execution.agent_id,
                runtime_session_id=runtime_execution_id,
                session_status="active",
                session_type=execution.runtime_type,
            )
        except Exception:  # noqa: BLE001, S110 - 映射失败不影响调度主链路
            pass
```

---

