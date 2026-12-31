# CFAP P4 ocr review findings（high/medium，commit 前必须修）

session_id: 7b2e25a8-ed60-444e-a226-fde498c4d85e  |  files_reviewed: 9  |  comments: 29

## [10] MEDIUM — `cfap/repo/cost_reports.py` line 100-101

`amount` is summed across all rows regardless of `cl.currency`, but the schema keeps a per-row `currency` (nullable) plus a normalized `amount_base`, and `CostManager` resolves currency per model/pricing config (`cost_manager.py:248-259`), so a single report can mix e.g. USD and CNY entries. In that case both `amount` here and `totals()` below return a meaningless mixed-currency figure, while `generate_cost_report` only appends the distinct currency list (`cost_manager.py:946-971`) without flagging or correcting the sum. Suggest aggregating the base-currency amount (falling back to `amount` when `amount_base` is unset), or splitting/validating by currency before summing.

```
        "COALESCE(SUM(cl.amount), 0) AS amount, "
        "COALESCE(SUM(cl.quantity), 0) AS quantity "
```

---

## [11] MEDIUM — `cfap/repo/cost_reports.py` line 131-131

Same mixed-currency issue as in `aggregate_costs`: the un-grouped total sums `cl.amount` over rows that may carry different `currency` values, so `totals["amount"]` in the report can add apples and oranges. Aggregate `amount_base` (with `amount` as fallback) or reject/segment multi-currency filters here too.

```
        f"SELECT COUNT(*) AS entry_count, COALESCE(SUM(cl.amount), 0) AS amount, "
```

---

## [12] MEDIUM — `cfap/dispatcher.py` line 1168-1169

`_check_budget` is called once per queued task inside the claim loop, but `BudgetGuard.check_all` always evaluates the **global** dimension (`check_global_budget`), which runs two unfiltered aggregate queries (`sum_ledger_amount` = full `cost_ledger` SUM with joins, `sum_active_reservations` = full `executions` scan with two correlated `EXISTS` subqueries). Those values are invariant across the loop, so with `limit = max(100, max_concurrency * 10)` the dispatcher can issue ~200 full-table aggregates per round on the hot scheduling path, and the cost grows with the ledger size rather than with the number of claimable tasks. The global check (and per-model checks, which only depend on `model_id`) should be computed once per round and reused — the class already has `self._round_memo` for exactly this kind of per-round caching.

```
            budget_check = self._check_budget(task)
            if not budget_check.get("allowed"):
```

---

## [13] MEDIUM — `cfap/dispatcher.py` line 1123-1125

The intent (see the comment in `_claim_queued`) is a one-time `budget_blocked` event, but the dedup only inspects the *most recent* event of any type. As soon as any other component appends an event for the task between two dispatch rounds (lease expiry, retry/waiting bookkeeping, an approval event, etc.), the check misses and a duplicate `budget_blocked` row is written — and since this runs every round for every blocked task, the append-only `task_events` table can fill up with repeats, which also defeats any consumer that counts approvals/blocks by event type. `get_last_task_event` already supports filtering by type, so use it instead of comparing the unfiltered last event.

```
            last = events_repo.get_last_task_event(self.conn, task.id)
            if last is not None and last.event_type == "budget_blocked":
                return
```

---

## [14] MEDIUM — `cfap/approval_manager.py` line 552-560

This unconditionally writes an `approval_approved` / `approval_rejected` event, and immediately afterwards `_sync_task_on_approve` / `_sync_task_on_reject` call `TaskManager.transition_task(..., event_type="approval_approved"/"approval_rejected")`, whose `_apply_transition` writes a second event with the **same event_type and near-identical payload** (it additionally carries `from_status`/`to_status`). So the normal decision path produces two duplicate audit rows per decision, and anything aggregating `task_events` by type (counters, timelines, dedup logic such as `Dispatcher._record_budget_blocked`) double-counts. The standalone event is only needed for the no-op branches where `transition_task` is skipped (task already `queued`/`accepted`/`rejected`/target status); consider recording it there instead — or emitting it here only when the sync helper did not transition, e.g. by returning a flag from `_sync_task_on_*`.

```
            events_repo.append_task_event(
                self.conn,
                approval.task_id,
                "approval_approved" if decision == "approved" else "approval_rejected",
                from_status=None,
                to_status=None,
                event_data=self._transition_event_data(updated, reviewer, reason),
                actor=reviewer,
            )
```

---

## [15] MEDIUM — `cfap/approval_manager.py` line 232-234

`approval_policy` is persisted after only a `isinstance(..., Mapping)` check in `TaskManager._validate_mapping`, so a caller can store `approval_policy={"timeout_seconds": "abc"}` (or `True`, `NaN`, ...). `_timeout_seconds_for` → `_coerce_timeout` then raises `ValidationError` for that row, and because this loop is not guarded, the exception propagates out of `expire_pending_approvals` and aborts the whole scan — a single malformed task policy makes `list_pending_approvals()` (which wraps this call) fail for **all** tasks and permanently blocks the auto-cancel job, with the offending row never expiring. Same exposure in `_decide`/`create_approval`, where a bad policy turns a decision into a 10001 error. Recommend per-approval resilience here: catch `ValidationError`, log, and treat that approval as non-expiring (or fall back to the default timeout) so one bad record cannot poison the entire queue.

```
            for approval in pending:
                task = tasks_repo.get(self.conn, approval.task_id)
                timeout = self._timeout_seconds_for(approval, task=task)
```

---

## [16] MEDIUM — `cfap/repo/cost_reports.py` line 131-132

`quantity` is summed here (and in `totals`) across all `cost_type`s, but the ledger stores unit-heterogeneous quantities: `_write_ledger_raw` (cfap/cost_manager.py:447-453) defaults `quantity` to `input_tokens + output_tokens` for `llm_usage` rows, while any caller-supplied `cost_type` (the schema only enforces `length(cost_type) > 0`) can carry a quantity in a different unit (calls, images, GB-hours, …). So an unfiltered `totals["quantity"]` — surfaced directly in `generate_cost_report`'s `totals` block — adds tokens and call counts together, which is not an interpretable number. Consider grouping/segmenting quantity by `cost_type` (or by pricing unit), or omitting the aggregate when the filter set spans multiple cost types.

```
        f"SELECT COUNT(*) AS entry_count, COALESCE(SUM(cl.amount), 0) AS amount, "
        f"COALESCE(SUM(cl.quantity), 0) AS quantity "
```

---

## [17] MEDIUM — `cfap/budget_guard.py` line 415-418

`estimate_execution_budget` returns `Decimal(0)` by design when the model is missing/unpriced, so `reserve_budget` happily persists `estimated_cost = 0` and returns `reserved: True`. Two downstream consequences: (1) `repo.budget.sum_active_reservations` filters `e.estimated_cost > 0`, so no budget is actually held — the reservation is a silent no-op that only enforces the weak `committed < limit` check; (2) in `release_reservation`, `reserved = execution.estimated_cost` (=0, not None, so the payload fallback is skipped) and `unused = 0 - actual` turns the whole actual cost into `overrun`, producing misleading overrun reports/logs for executions that were never priced. Suggest explicitly handling the zero-estimate case — either report `reserved: False` with a `pricing_unknown` reason, or record the reservation as unlimited/skip it and treat it as `overrun = 0` on release.

```
            if requested is None:
                requested = self.estimate_execution_budget(task, model_id).quantize(
                    _ESTIMATE_QUANT, rounding=ROUND_HALF_UP
                )
```

---

## [18] MEDIUM — `cfap/cost_manager.py` line 468-474

`amount` is passed to `record_cost_entry` unquantized, while `cost_ledger.amount` is `NUMERIC(24,12)`. `_compute_cost` can produce up to 14 fractional digits (`input_tokens / 1_000_000` ≤ 6 dp times `models.input_price` `NUMERIC(18,8)` ≤ 8 dp), so Postgres silently rounds on insert. That breaks two contracts here: (a) `record_cost_entry`'s idempotency check compares `existing.amount != amount_d`, i.e. the rounded stored value vs. the freshly recomputed unrounded value, so a legitimate retry of the same usage (EventWorker → `process_usage`) can raise `IdempotencyConflict` instead of returning the existing entry; (b) `reconcile_execution_cost` uses `tolerance = _AMOUNT_QUANT` (1e-12) against an `expected_cost` that is not rounded, so a few entries already exceed it and report a false `mismatch`. Suggest quantizing `amount`/`amount_base` to `_AMOUNT_QUANT` before persisting and using the same quantized value when recomputing expected cost.

```
        entry, _created = cost_repo.record_cost_entry(
            self.conn,
            task_id=task_id,
            execution_id=execution_id,
            usage_id=usage_id,
            cost_type=cost_type,
            amount=amount,
```

---

## [19] MEDIUM — `cfap/repo/budget.py` line 17-17

`_FINAL_EXECUTION_STATUSES` is declared but never referenced — both queries below hardcode the literal list `('completed', 'failed', 'cancelled')` instead, and `cfap/budget_guard.py` uses `state_machine.EXECUTION_FINAL_STATUSES` for the same notion. Three copies of the terminal-status set will drift: if a status is added to `EXECUTION_FINAL_STATUSES`, `sum_active_reservations` keeps counting that execution's reservation as active (silently over-blocking budgets). Suggest deriving the SQL from the shared constant via bind parameters, e.g. `f"... NOT IN ({', '.join(['%s'] * len(_FINAL_EXECUTION_STATUSES))})"`, or import `EXECUTION_FINAL_STATUSES` directly.

```
_FINAL_EXECUTION_STATUSES = ("completed", "failed", "cancelled")
```

---

## [20] MEDIUM — `cfap/budget_guard.py` line 305-308

Swallowing `ValidationError` here turns the model dimension fail-open. `_effective_model_id` raises from `as_uuid(model_id, "model_id")` when `task.execution_config["model_id"]` (caller-supplied config) is not a valid UUID; the exception is discarded, `effective_model` becomes `None`, the `model` check is never added to `checks`, and `check_all` reports `allowed: True` with an empty `denied_dimensions` even though the model budget was never evaluated. `Dispatcher._check_budget` relies on `check_all` and only fail-closes on exceptions escaping it, so a malformed model id bypasses the model budget gate. Either let the error propagate or record an explicit denied check.

```
        try:
            effective_model = self._effective_model_id(task_obj, model_id)
        except ValidationError:
            effective_model = None
```

---

## [21] MEDIUM — `cfap/budget_guard.py` line 300-303

`check_all` recomputes the unfiltered aggregates for every invocation: `check_global_budget` runs `SUM(cl.amount)` over the whole `cost_ledger` plus a `sum_active_reservations` scan of all non-final executions (two `EXISTS` subqueries on `execution_events`), and `_resolve_task` re-reads the task that was just loaded. The dispatcher calls this once per candidate task inside its claim loop (`_check_budget(task)`), so the cost becomes O(candidate_tasks × ledger_rows) per cycle, all while holding the connection. The global figure is invariant across the loop — hoist it (compute the global/model snapshots once per dispatch cycle and pass them in, or memoize on the guard with a cycle token).

```
        checks: dict[str, dict] = {
            "task": self.check_task_budget(task_obj, requested=requested_d),
            "global": self.check_global_budget(requested=requested_d),
        }
```

---

## [22] MEDIUM — `cfap/cost_manager.py` line 168-172

Falling back to `per_1m_tokens` for an unrecognized `pricing_unit` is a fail-open on financial data: a typo such as `per_1M_token` or `per_million_token` (not in the alias table) prices a per-token rate as if it were per-million, understating cost by up to 10^6×. That understated amount is what lands in `cost_ledger`, what `tasks.actual_cost` is rebuilt from, and what the budget gate compares against, so the error propagates silently and only shows up as a `logger.warning`. Prefer raising `ValidationError` (consistent with the other invalid-config handling in this module), or at least return `known=False`/`reason="pricing_unit_unknown"` so the entry is not booked.

```
    if canonical is None:
        logger.warning(
            "未知 pricing_unit=%r，按默认 %s 计算成本", unit, DEFAULT_PRICING_UNIT
        )
        return DEFAULT_PRICING_UNIT, _PRICING_UNIT_DIVISORS[DEFAULT_PRICING_UNIT]
```

---

## [23] MEDIUM — `cfap/cost_manager.py` line 667-669

This loop calls `_compute_cost(usage)` per row, and every `_compute_cost` issues `models_repo.get_model(conn, model_id)` — that repo function has no cache, so reconciling an execution with N usages costs N round trips (the limit here is 100000). Since usages of one execution overwhelmingly share a single model, memoize the resolved pricing by `model_id` in a local dict (or preload via `models_repo.list_models`) before the loop. The same N+1 applies to the `_report_rows`/`get_execution_cost` paths that recompute costs per usage.

```
            usages = cost_repo.list_model_usages(
                self.conn, execution_id=execution.id, limit=100000
            )
```

---

## [24] MEDIUM — `cfap/repo/budget.py` line 48-51

The ledger net is summed over `cl.amount`, which is denominated in the *model's own* currency — `cost_ledger` deliberately carries `currency`, `exchange_rate` and `amount_base NUMERIC(24,12)`, and `_compute_cost` normalizes with `amount_base = amount * rate`. Summing `amount` therefore adds incompatible units whenever two models report different currencies, and the result feeds `check_global_budget` / `check_model_budget` and, through `_refresh_actual_costs`, `tasks.actual_cost` / `executions.actual_cost` (`NUMERIC(18,8)` columns with no currency column at all). Use `COALESCE(cl.amount_base, cl.amount)` (or restrict/validate a single base currency) and say which one is authoritative in the docstring.

```
    sql = (
        "SELECT COALESCE(SUM(cl.amount), 0) AS total "
        "FROM cost_ledger cl "
        "JOIN tasks t ON t.id = cl.task_id "
```

---

## [25] MEDIUM — `cfap/repo/budget.py` line 26-27

A reservation is held at its full estimate until `release_reservation` (or until the execution reaches a final status, which this filter also uses as the cut-off). While an execution is running, its spend is already booked in `cost_ledger` and surfaces as `committed` in `check_task_budget`/`check_global_budget` (`task.actual_cost` is rebuilt from the ledger), so the same money is counted twice: reserve 10, actually consume 6 → base = 6 + 10 = 16 against the limit. `release_reservation` is not invoked anywhere in the production path today (no callers outside `tests/test_cfap_budget_guard.py`), so every in-flight execution stays double counted for its whole lifetime and the gate denies work that still fits the budget. Net the reservation against that execution's own ledger total, e.g. `SUM(GREATEST(e.estimated_cost - COALESCE(l.total, 0), 0))` with a `LEFT JOIN LATERAL` over `cost_ledger`.

```
        "WHERE e.status NOT IN ('completed', 'failed', 'cancelled') "
        "AND e.estimated_cost IS NOT NULL AND e.estimated_cost > 0 "
```

---

## [26] MEDIUM — `cfap/approval_manager.py` line 165-167

`_timeout_seconds_for` only reads **flat** keys from `approval_policy`, but the nested mapping form of the policy is a supported shape everywhere else in this same feature: `_final_reject_target` below reads `policy["final_acceptance"]["reject_action"/"on_reject"/...]`, and `dispatcher._approval_flag` treats `policy["final_acceptance"]` as a mapping (`{"required": true}` / `{"enabled": true}`) when deciding to move a task into `awaiting_approval`. So a task submitted with `approval_policy={"final_acceptance": {"enabled": True, "timeout_seconds": 3600}}` does get a `final_acceptance` approval created, but its timeout silently falls back to `config` / env / `DEFAULT_TIMEOUT_SECONDS` (86400s).

The failure is worse than "wrong duration" when the nested value is meant to *disable* expiry (`{"timeout_seconds": 0}` or `None`): the sweep then cancels the approval after 24h, and since `cancel` leaves `status='cancelled'` (and `_decide` refuses non-pending rows), the reviewer's `approve`/`reject` raises `ApprovalExpired`/`ConflictError` while the task stays in `awaiting_approval` with no pending approval.

Please mirror the nested lookup used by `_final_reject_target` (flat keys first, then the per-type mapping):

```
        for key in ("approval_timeout_seconds", "timeout_seconds"):
            if key in policy:
                return _coerce_timeout(policy[key], key)
```

---

## [27] MEDIUM — `cfap/approval_manager.py` line 512-514

Lock-order inversion between the two write paths of this class: `_decide` takes the **approval** row lock here and only later the **task** row lock (inside `transition_task` → `tasks_repo.get_for_update`), whereas `create_approval` takes the **task** row lock first (`tasks_repo.get_for_update`) and then writes the approval row via `_cancel_expired` → `approvals_repo.cancel`. When a reviewer decides an approval at the same moment a worker's `create_approval` finds that same row expired, each transaction holds the lock the other needs and PostgreSQL deadlocks (one txn is aborted with `DatabaseError`; in the dispatcher/event_worker paths that abort also poisons the surrounding transaction, which the `except Exception` there then only logs).

Suggested fix: make both paths acquire in the same order (task → approval), e.g. read the approval unlocked to obtain `task_id`, lock the task row, then lock the approval row and re-check `status`, or move the expiry-cancel of the stale row out of the task-lock scope into `expire_pending_approvals` (which does not hold the task lock).

```
            approval = approvals_repo.get_for_update(self.conn, approval_id)
            if approval is None:
                raise NotFoundError(f"审批记录不存在: {approval_id}")
```

---

## [28] HIGH — `cfap/budget_guard.py` line 392-395

The idempotency replay here only checks for the `budget_reserved` event, ignoring the fact that the reservation may already have been released. Sequence: `reserve_budget(exec, 5)` → `release_reservation(exec)` (writes `budget_released`, zeroes `estimated_cost`) → `reserve_budget(exec, 5)` again. The replay branch returns `allowed/reserved/idempotent = True` with the stale payload amount, while `sum_active_reservations` excludes this execution (its `NOT EXISTS budget_released` predicate fails), so **no budget is actually held** yet the caller believes it is → over-commit. The same branch also silently discards a *larger* `amount` (test `test_reserve_is_idempotent` asserts 2 stays reserved when 9 is requested) without reserving the delta. At minimum, detect the released state and refuse/re-reserve instead of reporting a live reservation; if re-reserving is supported, the dedup key must be generation-scoped (e.g. `cfap:budget_reserved:<execution_id>:<seq>`) because `(execution_id, runtime_event_id)` is unique.

```
            existing = events_repo.get_execution_event_by_runtime_id(
                self.conn, execution.id, reserve_key
            )
            if existing is not None:
```

---

