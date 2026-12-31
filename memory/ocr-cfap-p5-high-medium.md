# CFAP P5 ocr review findings（high/medium，commit 前必须修）

session_id: 64afbc8f-1af6-4424-9f8d-0ca6dbc4945d  |  files_reviewed: 25  |  comments: 110

## [51] MEDIUM — `cfap/migrate.py` line 38-38

`migrate.py` is only invoked as a standalone CLI (`deploy/scripts/start.sh` line 70 runs `"$PY" -m cfap.migrate`), and nothing on that path configures logging — `main()` never calls `observability.configure_logging()`. With the default root logger (level WARNING, no handlers, only `logging.lastResort` which handles WARNING+), every `logger.info(...)` added here is dropped, so these new records are effectively dead code and migration progress will never reach `deploy/logs/`. Suggest initializing logging in `main()` (e.g. `observability.configure_logging()` after argument parsing) and, for consistency with the other cfap modules, using `observability.get_logger(__name__)` / `log_event` so the unified service/event fields and redaction apply.

```
logger = logging.getLogger(__name__)
```

---

## [52] MEDIUM — `cfap/observability.py` line 341-343

Bug: on the idempotent early-return path only the *logger* level is updated (`root.setLevel`), while the handler levels set at line 366 keep the value from the first configuration. Because a handler filters records after the logger does (`Handler.handle` drops `record.levelno < self.level`), a second call such as `configure_logging("DEBUG")` after an initial `INFO` silently produces no DEBUG output — the opposite of what this comment and the docstring ("重复调用只更新级别") promise. Same for a `CFAP_LOG_LEVEL` change picked up by a later call. Update the existing handlers' levels (and format if desired) before returning.

```
    if _configured and not force:
        # 已配置：仅更新级别（除非调用方显式要求重配）
        return root
```

---

## [53] MEDIUM — `cfap/monitoring.py` line 611-611

`recent_failure_total` is derived from the two sample lists, but both queries end with `LIMIT 10`. So `failures.recent_events_24h` can never exceed 20 no matter how many failures actually happened in the window, and the alert message ("最近 24h 出现 N 条失败事件/任务失败记录") reports a truncated sample count as if it were the real 24h volume. Since `recent_failures` is a threshold-based alert, a burst of 500 failures is indistinguishable from 20 — the metric is misleading for both triage and any future trend/aggregation.

Suggest issuing separate `SELECT COUNT(*)` aggregates over the same 24h window for the metric/alert value, and keep the `LIMIT 10` lists purely as a detail sample.

```
    recent_failure_total = len(recent_failed_events) + len(recent_failed_task_events)
```

---

## [54] MEDIUM — `cfap/monitoring.py` line 960-964

`health` is computed unconditionally before the command dispatch, which causes two problems:

1. For `metrics` the value is never used, so every `python -m cfap.monitoring metrics` run performs up to 3 blocking HTTP probes (openma/opensandbox/ollama) that are simply discarded. With the default 3s timeout and unreachable services this adds ~9s of dead latency to a metrics dump.
2. For `all` (the default command) `collect_all()` calls `collect_health()` again internally, so all probes run twice and every alert is logged twice (once per `check_alerts` invocation) — doubling wall-clock time and producing duplicated warning/error log lines that look like repeated incidents.

Suggest moving the `collect_health(...)` call into only the branches that need it (`health`, `alerts`), and letting `all` rely on the health collected inside `collect_all` (or add a `health=` pass-through parameter to `collect_all`).

```
    health = collect_health(
        openma_adapter=adapter,
        timeout_s=args.timeout,
        include_ollama=not args.no_ollama,
    )
```

---

## [55] MEDIUM — `cfap/monitoring.py` line 973-978

`db.connect()` is called without any error handling here (and identically in the `alerts` branch below). If `CFAP_DATABASE_URL` is unset, `db.database_url()` raises `RuntimeError`; if PostgreSQL is down/unreachable it raises `psycopg.OperationalError`. For a monitoring CLI this is exactly the failure case it exists to report, and the user gets an unhandled traceback instead of a readable message and a deterministic exit code. Note this also contradicts `collect_all()`, which deliberately guards connection failures and degrades to `{"error": "数据库不可用，无法采集指标"}`.

Suggest wrapping the connect (and `collect_metrics`) in try/except, printing a JSON error payload and returning a non-zero exit code, or simply reusing `collect_all()`/`check_postgres`-style degradation for these commands.

```
    if args.command == "metrics":
        conn = db.connect()
        try:
            metrics = collect_metrics(conn)
        finally:
            conn.close()
```

---

## [56] MEDIUM — `deploy/scripts/backup.sh` line 26-27

Two issues with how the arguments are assembled:
1. `--backup-dir "$BACKUP_DIR"` is always prepended and then `"$@"` is appended. When a caller passes `--backup-dir ...` (a documented usage), argparse applies last-occurrence-wins and silently discards the script-computed value — including the directory the script just created. Only supply the default when the caller did not specify one.
2. `common.sh` resolves the deploy-layer source of truth into `PG_CONTAINER` / `PG_USER` / `PG_DB` (common.sh:36-38), but they are never forwarded here. `cfap.backup` reads `CFAP_PG_*` / falls back to the hard-coded `cfap-postgres`/`cfap` defaults (backup.py:73-80, 185-187), so an environment where only `PG_CONTAINER` is overridden (e.g. staging/restore-drill containers) makes `backup.sh` dump the **wrong** database while still reporting `status=ok`. Forward the resolved values via the supported `--pg-container/--pg-user/--pg-db` flags.

```
args=( -m cfap.backup backup --backup-dir "$BACKUP_DIR" )
args+=( "$@" )
```

---

## [57] MEDIUM — `cfap/backup.py` line 490-493

`backup_artifacts` is the only component whose per-item work has no error handling: `mkdir`/`copy2`/`stat` can raise `OSError` (unreadable or permission-denied source file, file name collisions after `local_path.name` reuse, disk full, path too long). Because `run_backup` calls this component in the same loop without a guard, a single bad artifact row aborts the whole backup and — more importantly — the manifest is never written, so all previously collected results (postgres/openma/config, already on disk) are lost. This also breaks the module contract stated in the docstring (“所有函数返回 JSON 可序列化 dict；失败通过 status / error 字段体现”), which every other component honours via `try/except`. Note `local_path.name` is reused as the destination name, so two artifacts with the same basename under one id directory cannot collide (id subdir), but a copy failure still escapes.

```
        dest = out_dir / artifact_id / local_path.name
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(local_path, dest)
        copied.append(
```

---

## [58] MEDIUM — `cfap/backup.py` line 754-755

The documented `--force` production restore path can never work: with `target == DEFAULT_PG_DB` (`cfap`) the pre-check passes only because `force=True`, but `drop_database()` unconditionally raises `BackupError("拒绝删除 cfap 生产库")` for that name — so `restore_postgres(..., target_db="cfap", force=True)` aborts as soon as the prod DB has any table (i.e. always). This contradicts this function's own docstring (“默认拒绝… 需显式 force=True”), the CLI help for `--force` (“允许覆盖已存在表/生产库”), and `deploy/scripts/restore.sh` / `deploy/README.md` which advertise `--target-db cfap --execute --force` as the production recovery procedure. An operator following the runbook during an incident gets a confusing error thrown from a nested helper instead of either a restore or an actionable message. Please make the intent explicit (either keep prod protected and fix docs/help, or support it here).

```
        if table_count > 0 and force:
            dropped = drop_database(target, container=container, user=user, runner=runner)
```

---

## [59] MEDIUM — `deploy/.gitignore` line 3-4

The ignore list covers `logs/` and `run/`, but not the backup output produced by the tooling added in this same change, so full database dumps can end up trackable:

- `deploy/scripts/common.sh:47` → `BACKUP_DIR="${CFAP_BACKUP_DIR:-$ROOT/backups}"`
- `deploy/scripts/backup.sh:23` → `mkdir -p "$BACKUP_DIR"` (run with `cd "$ROOT"`)
- `cfap/backup.py:919` → `--backup-dir` default `backups/`
- `deploy/README.md:180-186` → documents `backups/postgres/*.sql`, `backups/openma/*.db`

Two consequences:
1. If an operator points `CFAP_BACKUP_DIR` inside `deploy/` (e.g. `deploy/backups`), the dumps are not ignored — `pg_dump` SQL and the OpenMA SQLite copies contain real task/execution data and any DSNs/config captured under `config/`, and `git add -A` would stage them.
2. With the default (`<repo>/backups/`), this file cannot help at all: `deploy/.gitignore` only applies under `deploy/`, and the root `.gitignore` (which lists only `__pycache__/`, `*.pyc`, `.env`, `*.env`, `*.pem`, `*.key`, `manifest.lock`, `.flow/`, `designs/`, caches, `.openclaw/`) does not ignore `backups/` either.

Please add `backups/` here and also add `backups/` to the repository-root `.gitignore` (or change the default `BACKUP_DIR` to a path covered by an ignore rule), so backup dumps are never committable regardless of where they are written.

```
logs/
run/
```

---

## [60] MEDIUM — `deploy/compose.yaml` line 47-49

With a fresh `cfap-deploy_pgdata` volume the PostgreSQL instance is empty: `service_healthy` only proves `pg_isready`, it does not create the CFAP schema. `python -m cfap.dispatcher` will therefore fail on the first query (missing `cfap_task` / `cfap_execution` / sequences) and, together with `restart: unless-stopped`, crash-loop forever. Add a bootstrap step (e.g. an init container or an entrypoint that runs `python -m cfap.migrate` before the dispatcher loop).

```
    depends_on:
      cfap-postgres:
        condition: service_healthy
```

---

## [61] MEDIUM — `deploy/compose.yaml` line 53-54

The default `http://host.docker.internal:8787` is correct for in-container use, but the header instructs users to `cp .env.example -> .env`, and `deploy/.env.example:37` sets `CFAP_OPENMA_URL=http://127.0.0.1:8787`. Compose interpolation prefers the env-file value, so both this variable and the `--openma-url` argument resolve to `127.0.0.1`, which inside the container is the container itself — every OpenMA call fails with connection refused. Keep a dedicated container-reachable value (e.g. `CFAP_OPENMA_CONTAINER_URL`) or override `CFAP_OPENMA_URL` for this service instead of reusing the host-oriented variable.

```
      CFAP_OPENMA_URL: ${CFAP_OPENMA_URL:-http://host.docker.internal:8787}
      CFAP_OPENMA_AGENT: ${CFAP_OPENMA_AGENT:-}
```

---

## [62] MEDIUM — `cfap/observability.py` line 345-347

Handlers removed on a `force=True` reconfiguration are detached but never closed. The previous `FileHandler` therefore keeps its OS file descriptor open (and keeps the log file locked on Windows), and because `_logged_handlers` is cleared immediately afterwards `reset_logging()` can no longer reach them either — the leak is unrecoverable except by GC. Each reconfigure (which the tests do per case, and which a long-running process may do on config reload) leaks one handler/FD.

```
    for handler in list(root.handlers):
        root.removeHandler(handler)
    _logged_handlers.clear()
```

---

## [63] MEDIUM — `cfap/observability.py` line 391-394

`logging.getLogger()` returns a process-wide singleton, so `service=` is not a per-call parameter: it permanently mutates shared state. If two call sites use the same logger name with different services (e.g. `get_logger("cfap.runtime_adapter", service=SERVICE_RUNTIME)` and later `get_logger("cfap.runtime_adapter", service=SERVICE_DISPATCHER)`), every record from that logger — including the module's own `logging.getLogger(__name__)` calls — reports the last service set. There is also no way to clear the override once set (falsy values are ignored). Prefer a `logging.LoggerAdapter` (or passing `service=` through `log_event`'s extra) so the override is scoped to the caller.

```
    logger = logging.getLogger(name)
    if isinstance(service, str) and service:
        logger.cfap_service = service  # type: ignore[attr-defined]
    return logger
```

---

## [64] MEDIUM — `cfap/observability.py` line 267-270

In text format (the default, and what `deploy/.env.example` / `compose.yaml` select) field values and the message are joined into one line without quoting or escaping. Values such as the reviewer-supplied `reason` logged by `log_security_event("approval_decision", ..., reason=reason)` are free text that `_decide` only type-checks, so an embedded `\n`/`\r` lets a reviewer inject additional forged `cfap-security` audit lines (log forging in exactly the audit channel this module is meant to harden). Sanitize values (and the message) to a single line before joining, e.g. replace `[\r\n\t]+` with `\\n`/`\\t` and quote values containing spaces.

```
            for key, value in fields.items():
                if key in _KNOWN_FIELDS or key == "event":
                    continue
                parts.append(f"{key}={value}")
```

---

## [65] MEDIUM — `cfap/observability.py` line 313-314

`configure_logging()` is never invoked by any shipped entry point — repo-wide it is referenced only from `tests/test_cfap_monitoring.py` (the dispatcher / monitoring / backup CLIs and `deploy/scripts/*.sh` only export `CFAP_LOG_*`). With no handler attached, records fall through to `logging.lastResort`, which is WARNING-level: so the `approval_requested` / `approval_decision` audit events that are INFO (`status="approved"`) are silently discarded in production, while rejections appear on stderr, and `CFAP_LOG_LEVEL` / `CFAP_LOG_FORMAT` / `CFAP_LOG_FILE` have no effect at all. Either call `configure_logging()` at each process entry point, or install a lazy fallback handler inside `get_logger`/`log_event` so audit events are never lost.

```
def configure_logging(
    level: str | int | None = None,
```

---

## [66] MEDIUM — `deploy/scripts/restore.sh` line 80-81

`cd "$ROOT"` runs *before* `backup_file` / `openma_target` are handed to Python, so any relative path the user typed is re-interpreted against the repo root instead of the caller's CWD. Documented usage happens to run from the repo root, so it passes; but `cd deploy && ./scripts/restore.sh ../backups/postgres/cfap_x.sql --target-db t --execute` resolves to `<parent-of-repo>/backups/...` and fails with the misleading "备份文件不存在". Worse, a relative `--openma-target /tmp/../oma_restore.db` style value would silently create the restored SQLite file under `$ROOT` rather than where the operator expects. Note `backup.sh` does not have this exposure because it passes the absolute `$BACKUP_DIR`. Absolutize the paths (or validate existence) before changing directory.

```
ensure_python
cd "$ROOT"
```

---

## [67] MEDIUM — `deploy/scripts/restore.sh` line 83-83

When both `--target-db` and `--openma-target` are supplied, the OpenMA branch wins and `--target-db` is silently discarded — the operator believes a PostgreSQL restore was planned/executed while a SQLite file copy happened instead. Given this script guards production restores, an ambiguous invocation should fail loudly rather than pick a default.

```
if [[ -n "$openma_target" ]]; then
```

---

## [68] MEDIUM — `cfap/backup.py` line 584-585

Only `"failed"` is aggregated into the manifest status, but `backup_artifacts` can legitimately return `"partial"` (some artifacts copied, some not). A partial component then (a) leaves `manifest["status"] == "ok"`, (b) appears in neither `failed_components` nor `skipped_components`, and (c) makes `main()` exit 0 — a cron/CI backup job reports success even though half the artifact set was never archived. The same blind spot exists for the no-op case: `--components ,` yields `selected == []`, so an empty "backup" is reported as `ok`/exit 0. Consider adding a `partial` list (and promoting it to a non-`ok` manifest status) plus rejecting an empty `selected`.

```
    failed = [name for name, status in statuses.items() if status == "failed"]
    skipped = [name for name, status in statuses.items() if status == "skipped"]
```

---

## [69] MEDIUM — `deploy/scripts/health.sh` line 66-66

The anomaly message is printed but the Python script still exits 0, so the shell's `if pg_out=$(...)` succeeds and the result is recorded as `✅ PostgreSQL` — a health check reporting "SELECT 1 返回异常" shows up green and the script exits 0. Make the mismatch a hard failure so the `record "❌"` branch is taken.

```
    print("SELECT 1 成功" if value == 1 else f"SELECT 1 返回异常: {row!r}")
```

---

## [70] MEDIUM — `deploy/scripts/health.sh` line 90-90

The header claims curl "会自动绕过本机回环地址代理", but that only holds when `no_proxy` happens to be exported; curl otherwise honours `http_proxy`/`HTTP_PROXY` for 127.0.0.1, so OpenMA/OpenSandbox checks can fail (or hit a remote host) on machines with a global proxy. `cfap/monitoring.py:75` and `cfap/openma_adapter.py:142` explicitly bypass the proxy for loopback — this script should do the same. The Ollama probe below needs the same flag.

```
    if ! out="$(curl -sS -m "$HEALTH_TIMEOUT" -w $'\n%{http_code}' "$url" 2>&1)"; then
```

---

## [71] MEDIUM — `deploy/scripts/health.sh` line 140-143

`--json` is documented as machine-consumable, but only double quotes are escaped. Backslashes and control characters (notably newlines) survive into the string: the PostgreSQL success path stores raw Python output — which merges stderr via `2>&1`, so psycopg warnings/deprecation output can make it multi-line — and `pg_isready` output can contain `:` paths with backslashes. The result is invalid JSON for consumers. Additionally, `cut -c1-200` truncates by bytes under the C locale and can split a UTF-8 sequence, yielding mojibake/invalid JSON. Sanitize details before emitting, e.g. pipe each value through `python -c 'import json,sys; print(json.dumps(sys.argv[1]))'` or at minimum `tr -d '\000-\037'` plus escaping `\`.

```
        mark="${row%%|*}"; rest="${row#*|}"; name="${rest%%|*}"; detail="${rest#*|}"
        [[ "$first" == 0 ]] && printf ','
        first=0
        printf '{"mark":"%s","name":"%s","detail":"%s"}' "$mark" "$name" "${detail//\"/\\\"}"
```

---

## [72] MEDIUM — `deploy/scripts/start.sh` line 45-46

The readiness probe checks the unix socket inside the container (`pg_isready` without `-h`), but every consumer (migrate, dispatcher, health.sh) connects over TCP to `127.0.0.1:$PG_PORT`. On the fresh-container branch this is a real race: postgres:18-alpine's entrypoint first runs `initdb` and then starts a *temporary* server that listens on unix sockets only; `pg_isready -U/-d` can already report "accepting connections" while `listen_addresses`/port publishing is not yet live, so the immediately following `python -m cfap.migrate` fails with "connection refused" even though the script printed "PostgreSQL 就绪". Probe the TCP path that is actually used, and give the first-time initdb a longer window.

```
for _ in $(seq 1 30); do
    if docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
```

---

## [73] MEDIUM — `deploy/scripts/start.sh` line 88-89

This failure detection is unreliable in two ways:
1. `nohup ... &` makes the dispatcher a child of this script's shell. If it dies within the 1 s window, the entry usually remains a **zombie** (not yet reaped), and `kill -0` on a zombie PID succeeds — so a process that crashed instantly (bad DSN, missing module, argparse error) is reported as "已启动".
2. 1 s is too short for a crash caused by the first DB/OpenMA connection attempt.

Poll a few seconds and treat zombie state as dead, and check the log (which already contains the real error) instead of giving up after a single sample.

```
    sleep 1
    if ! kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
```

---

## [74] MEDIUM — `deploy/scripts/status.sh` line 44-44

`/dev/tcp` 连接是阻塞式的 `connect()`，bash 本身没有超时参数。当对端是「静默丢包」的场景（安全组/防火墙 DROP、对端主机 hang 死、IPv6 黑洞路由）时，单次探测会一直等到内核默认 connect 超时（Linux 约 2 分钟），三个 URL 串起来 status.sh 可能卡住几分钟且无任何输出——而这是运维随手就会执行的交互命令。同目录的 `health.sh` 统一用了 `curl -m "$HEALTH_TIMEOUT"`，这里建议保持同样的超时约定（例如 `timeout "$HEALTH_TIMEOUT" bash -c 'exec 3<>"/dev/tcp/...'`，或直接复用带 `-m` 的 curl 探测）。

```
    if (echo >"/dev/tcp/$host/$port") 2>/dev/null; then
```

---

## [75] MEDIUM — `deploy/scripts/status.sh` line 40-43

URL 解析过于乐观，两类常见写法会被误判为「不可连接」：
1. `https://host` / `https://host:port`：`${url#http://}` 只能去掉 `http://` 前缀，遇到 `https://` 时 `hostport` 仍是 `https://host`，经过 `%%/*` 后 host 变成字面量 `https`、port 为空，探测必然失败并输出误导性的 ❌（`CFAP_OPENMA_URL` 等在 deploy/.env 里完全可能配成 https 或指向远程主机）。
2. 省略端口的 URL（如 `http://localhost`）：`${hostport##*:}` 会得到 host 本身，同样误报。

建议先按 `##*://` 去掉任意 scheme，再显式处理「无端口」的情况（按 scheme 默认 80/443），并顺带对 `CFAP_PG_PORT` 也做一次同样的探测——目前脚本只是把 `127.0.0.1:$PG_PORT` 打印出来，容器存在并不等于端口在监听（例如端口冲突导致 docker start 失败时这里仍显示 ✅）。

```
    hostport="${url#http://}"
    hostport="${hostport%%/*}"
    host="${hostport%%:*}"
    port="${hostport##*:}"
```

---

## [76] MEDIUM — `deploy/scripts/status.sh` line 17-17

`container_running` 内部是 `docker ps ... | grep -qx "$PG_CONTAINER"`，而 `grep` 在整行不匹配时返回 1。该函数在这里（以及 `elif container_exists` 分支）是在 `if` 条件位置调用的，所以 `set -e` 不会终止脚本，逻辑本身是对的；但真正的信息缺口是：容器 running 只代表进程活着，不代表 `$PG_PORT` 已在 127.0.0.1 监听、也不代表库已可连接。建议这里复用 `health.sh` 的做法（`docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB"`，或同样探测 `127.0.0.1:$PG_PORT`），把「✅ 容器运行中」与「数据库可用」区分开，否则 status 输出容易给人数据库已就绪的错觉。

```
        echo "✅ PostgreSQL 容器: $PG_CONTAINER（$state，started=$started，端口 127.0.0.1:$PG_PORT）"
```

---

## [77] MEDIUM — `deploy/scripts/backup.sh` line 17-17

本脚本的产物是整库 `pg_dump` 转储与 `oma.db` 副本（含业务数据、可能含凭据），但没有任何权限收紧：`cfap/backup.py` 用 `Path.mkdir()` / `write_text()` / `shutil.copy2` 创建目录与文件，权限完全继承调用进程的 umask（通常目录 0755、文件 0644），因此同机其他登录用户/低权限服务账号可直接读取备份。作为被外部调度器长期调用的入口，这里应当显式设定 umask（若 `BACKUP_DIR` 可能已由人工创建，还需补一次 `chmod 700`）。

```
set -euo pipefail
```

---

## [78] MEDIUM — `deploy/scripts/backup.sh` line 22-22

默认输出目录是 `$ROOT/backups`（common.sh:47），即位于源码工作树之内；但仓库里找不到忽略 `backups/` 的规则（`deploy/.gitignore` 只忽略 `.env`、`logs/`、`run/`），这与 `deploy/README.md:36`（“backups/ … gitignore，仅保留 backups/.gitignore”）和 `deploy/.env.example:86`（“默认 <repo>/backups，已 gitignore”）的描述不一致，change set 里也没有 `backups/.gitignore` 占位文件。后果：本脚本按日定时运行会在仓库内持续堆积整库转储，一次 `git add -A` 就可能把生产数据提交进版本库。请在根 `.gitignore` 中补 `backups/`（配 `!backups/.gitignore` 占位），或让脚本在写入前自检/创建该忽略文件，抑或把默认目录改到仓库之外。

```
ensure_python
```

---

## [79] MEDIUM — `deploy/scripts/backup.sh` line 29-29

脚本只透传 Python 的退出码，而 `cfap.backup.run_backup()` 判定成功的条件是“没有组件 status == failed”（backup.py:591）：`skipped`（openma 源文件不存在 → backup.py:273；未配置 `CFAP_DATABASE_URL` / 查询失败 → backup.py:422/443）与 `partial`（artifacts 仅部分复制成功 → backup.py:502）都会返回 manifest.status="ok"、main() 返回 0（backup.py:970）。于是「实际上什么都没备到」的运行，在外部调度器（README §7 的推荐用法）看来是成功的。建议接收 manifest 后再校验一次关键分量，并在失败时以非 0 退出；同时把 stdout 的 JSON 落盘/入日志（`tee` 到 `$LOG_DIR`），否则 cron 场景下清单会随 stdout 丢失。

```
"$PY" "${args[@]}"
```

---

## [80] MEDIUM — `deploy/scripts/common.sh` line 18-20

**`.env` parser silently mis-parses common dotenv syntax.**
1. `export FOO=bar` (very common when users copy from shell snippets): `key` becomes `"export FOO"` and after whitespace removal `exportFOO`, which *passes* the identifier regex → the file exports a useless `exportFOO` while real `FOO`/`CFAP_*` stays unset, so defaults (wrong port/URL/password) silently win. Strip an optional leading `export ` (`[[ "$key" == export\ * ]] && key="${key#export }"`) or reject the line loudly.
2. Values are never trimmed: `CFAP_PG_PORT = 55440` yields `val=" 55440"` → `docker run -p "127.0.0.1: 55440:5432"` / DSN built with a leading space, which fails in a confusing way. Add `val="${val"%"%" }"`-style trim (or `val="$(echo -n "$val" | xargs)"`-free parameter trimming) for leading/trailing whitespace.
3. Malformed/typo'd lines are silently skipped by the regex `continue` — a mistyped `CFAP_PG_CONTAINOR=...` gives no signal. Emit a warning to stderr for non-comment lines that fail the key check.
4. Duplicate keys: first occurrence wins, whereas dotenv semantics are last-wins; worth documenting at least.

```
        key="${line%%=*}"
        val="${line#*=}"
        key="${key//[[:space:]]/}"
```

---

## [81] MEDIUM — `deploy/scripts/common.sh` line 82-82

`dispatcher_pid()` falls back to a broad `pgrep -f 'cfap\.dispatcher'` that cannot distinguish *this deployment's daemon* from any other process mentioning the module — notably one-shot runs such as `python -m cfap.dispatcher --once` / `--dry-run` used by the smoke tests. Two concrete consequences in the callers: `start.sh` (line 74-77) prints “Dispatcher 已在运行，跳过启动” and never starts the daemon, and `stop.sh` (line 34-43) sends SIGTERM and, with `--force`, SIGKILL to that unrelated test/one-shot process. Recommend only using the PID file (plus validating it: compare `/proc/$pid/cmdline` against the expected interpreter + `-m cfap.dispatcher` with no `--once`), or at minimum scope the match (`pgrep -U "$(id -u)" -f "^[^ ]*python.* -m cfap\\.dispatcher$"`-style anchored pattern) and treat the pid as “unverified” in stop.sh.

```
    discovered="$(pgrep -f 'cfap\.dispatcher' 2>/dev/null | head -n 1 || true)"
```

---

## [82] MEDIUM — `deploy/scripts/common.sh` line 47-47

Default backup location is inside the working tree, and the accompanying `.env.example` (line 86) claims `<repo>/backups` is gitignored — but no `.gitignore` in the repo contains a `backups` entry (only `deploy/.gitignore` with `.env`, `logs/`, `run/`). Result: after `backup.sh`, full `pg_dump` SQL plus copies of the OpenMA SQLite DB (which contain credentials/PII) sit as untracked files, one `git add -A` away from being committed. Either add `/backups/` to the root `.gitignore` (and/or `chmod 700` the dir) or default to a path outside the repo, e.g. `${CFAP_BACKUP_DIR:-$HOME/cfap-backups}`.

```
export BACKUP_DIR="${CFAP_BACKUP_DIR:-$ROOT/backups}"
```

---

## [83] MEDIUM — `deploy/scripts/common.sh` line 36-36

These defaults hard-bind the scripts to the pre-existing local stack (`cfap-postgres` @ 55440), while `deploy/compose.yaml` deliberately creates a *different* stack: no `container_name` (so the container is `cfap-deploy-cfap-postgres-1`) and host port from `CFAP_PG_HOST_PORT:-55450`. After `docker compose -f deploy/compose.yaml up`, `container_running`/`container_exists` both return false here, so `start.sh` proceeds into its `docker run --name cfap-postgres -p 127.0.0.1:55440 ...` branch and creates a **duplicate PostgreSQL container** and runs `cfap.migrate` against the wrong database — silently diverging from the compose-managed data. Suggest: reconcile the naming/port contract (one source of truth for container name and host port shared by common.sh, compose.yaml and .env.example), or detect the compose project container and refuse rather than create a second instance.

```
export PG_CONTAINER="${CFAP_PG_CONTAINER:-cfap-postgres}"
```

---

## [84] MEDIUM — `deploy/scripts/restore.sh` line 65-68

`--force` is accepted (and forwarded) independently of `--execute`, and the two modes silently let the later flag win. Consequences:
- `restore.sh dump.sql --target-db cfap --force` (a plain "preview", which the header calls the safe default) is refused by cfap/backup.py:702 *before* the `dry_run` short-circuit, so the operator cannot even view the production restore plan without setting the flag that authorizes overwrite — and the error text ("如确需恢复请显式 --force") pushes them towards exactly that dangerous flag combination.
- Conversely `--dry-run --execute` (or `--execute --dry-run`) never errors; only the last one wins, so a runbook line that appends `--dry-run` after `--execute` changes behaviour in a way nothing reports.

Better: reject `--force` unless `--execute` is set, and reject a mixed `--dry-run`/`--execute` invocation instead of resolving it by argument order.

```
        --force)
            force=1
            shift
            ;;
```

---

## [85] MEDIUM — `deploy/scripts/stop.sh` line 36-37

`dispatcher_pid()` (common.sh) only checks `kill -0 "$pid"` for the PID-file value — it never verifies the process identity. If the Dispatcher crashed earlier and the kernel recycled that PID for an unrelated process, `stop.sh` sends SIGTERM (and with `--force`, SIGKILL) to a victim process such as an editor or a DB client. `2>/dev/null || true` also hides EPERM, so a dispatcher owned by another user leads to a silent 30s stall followed by a false "已停止". Verify the command line before signalling.

```
    echo "[cfap] 发送 SIGTERM 优雅停止 Dispatcher（pid=$pid，等待上限 ${STOP_TIMEOUT}s）"
    kill -TERM "$pid" 2>/dev/null || true
```

---

## [86] MEDIUM — `deploy/scripts/stop.sh` line 52-53

After `kill -KILL` the loop `break`s immediately and the script prints "[cfap] Dispatcher 已停止" without ever confirming termination; `rm -f "$PID_FILE"` then runs unconditionally. If SIGKILL failed (EPERM) or the process is stuck in an uninterruptible state, the operator is told the stop succeeded while the Dispatcher is still running. Re-check liveness after the forced kill and exit non-zero (keeping the PID file) if the process survives.

```
    done
    echo "[cfap] Dispatcher 已停止"
```

---

## [87] MEDIUM — `cfap/monitoring.py` line 966-971

Two problems in one block.

1. The `args.no_ollama` branch is unreachable in effect (dead code): when `include_ollama=False`, `collect_health` never adds an `ollama` entry, so `ollama_ok = bool({}.get("ok", True))` is `True` and `all_services_ok == required_ok`. Both `return` statements therefore always yield the same value, so `--no-ollama` changes nothing about the exit code.
2. The intended behaviour is inverted: without `--no-ollama`, an unavailable **optional** Ollama makes `health` exit 1, while `_print_health` prints “Ollama 不可用（可选）” and `REQUIRED_SERVICES` excludes it. This contradicts the module docstring (“退出码反映必需服务是否全绿”) and `deploy/README.md:149`, and diverges from `deploy/scripts/health.sh`, which only fails on Ollama with `--strict-ollama`. Any CI/deploy gate calling `python -m cfap.monitoring health` will spuriously fail whenever Ollama is down.

```
    if args.command == "health":
        _print_health(health)
        required_ok = bool(health.get("all_ok"))
        if args.no_ollama:
            return 0 if required_ok else 1
        return 0 if health.get("all_services_ok") else 1
```

---

## [88] MEDIUM — `cfap/monitoring.py` line 310-310

`status_text == ""` means *any* 2xx response whose body has no string `status` field is reported as healthy: `204 No Content`, a plain-text/HTML body (JSON decode failure falls back to a `str` payload in `_http_get_json`), or an error payload such as `{"ready": false}` / `{"detail": "...")`. This is inconsistent with `_check_openma_http` (strict membership test), with `OpenMAAdapter.health_check` (requires `status == "ok"`), with `deploy/scripts/health.sh` (requires the body to contain `healthy`), and with the test fixture, which models the sandbox as `{"status": "healthy"}`. Because `opensandbox` is in `REQUIRED_SERVICES`, a false green here silently passes the health gate and suppresses the `service_unavailable:opensandbox` alert.

```
    ok = 200 <= int(status_code) < 300 and (status_text in {"healthy", "ok", "up"} or status_text == "")
```

---

## [89] MEDIUM — `deploy/scripts/health.sh` line 104-106

Two mismatches with `cfap/monitoring.py::collect_health`, which is the other documented health entry point (P5 acceptance uses both side by side):
1. The URLs are concatenated without normalising the configured value. `collect_health` does `.rstrip("/")` (monitoring.py:357/362/368); here `CFAP_OPENMA_URL=http://127.0.0.1:8787/` in `deploy/.env` yields `http://127.0.0.1:8787//health` and can 404 → hard ❌.
2. `probe` only accepts an exact HTTP 200 plus the literal substring, while monitoring accepts any 2xx and the status set `{ok, healthy, up}` (and an empty status for OpenSandbox, monitoring.py:310). The same deployment can therefore be "healthy" per `python -m cfap.monitoring health` and "failing" per this script (exit 1), which makes CI/deploy gating non-deterministic. Align the acceptance rules (and share the normalisation).

```
probe "OpenMA" "$OPENMA_URL/health" '"ok"' 1
# 3) OpenSandbox
probe "OpenSandbox" "$SANDBOX_URL/health" 'healthy' 1
```

---

## [90] MEDIUM — `deploy/scripts/health.sh` line 74-74

`cut -c1-200` keeps the *first* 200 characters, but the useful part of a Python traceback (the exception type and message) is the *last* line. For the most common failure — DB unreachable / wrong DSN / missing psycopg — the detail becomes `Traceback (most recent call last): File "<stdin>", line 2, in <module> File ".../cfap/db.py", line 36, in connect ...`, i.e. exactly the diagnostic the operator needs is truncated away. Keep the tail instead (or grep the last non-empty line), e.g. `echo "$pg_out" | tr '\n' ' ' | rev | cut -c1-200 | rev` or `tail -n 3 "$pg_out"`.

```
        record "❌" "PostgreSQL" "$(echo "$pg_out" | tr '\n' ' ' | cut -c1-200)" 1
```

---

## [91] MEDIUM — `deploy/scripts/start.sh` line 64-64

Interpolating the raw password into a libpq URI without percent-encoding produces an invalid/ambiguous DSN for any password containing `@ : / # % " '` or whitespace (all common for generated secrets). libpq splits the authority at the last `@`, so `p@ss` silently yields the wrong host/user/db or `ValueError: invalid DSN` inside `cfap.migrate` — a very confusing failure at step 4. Encode the credential and validate the identifier parts, e.g.:

```sh
encoded_pw="$("$PY" -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1],safe=""))' "$CFAP_PG_PASSWORD")"
export CFAP_DATABASE_URL="postgresql://${PG_USER}:${encoded_pw}@127.0.0.1:${PG_PORT}/${PG_DB}"
```

```
    export CFAP_DATABASE_URL="postgresql://${PG_USER}:${CFAP_PG_PASSWORD}@127.0.0.1:${PG_PORT}/${PG_DB}"
```

---

## [92] MEDIUM — `deploy/scripts/start.sh` line 25-27

`docker start` re-creates the container exactly as it was originally configured, but this script then assumes its published host port / superuser / database equal `$PG_PORT` / `$PG_USER` / `$PG_DB` (defaults 55440/cfap/cfap). A container created by compose (host port 55450) or by `tests/run_cfap_smoke.sh`, or a container started with a different `POSTGRES_USER`, makes step 2 pass (in-container socket probe) while steps 3–5 and the dispatcher connect to a port that is not listening — the classic "migrate hangs / connection refused" that is hard to attribute. Verify the actual mapping before trusting it and fail with an actionable message:

```sh
mapped="$(docker port "$PG_CONTAINER" 5432 2>/dev/null | head -n1 || true)"
case "$mapped" in *":$PG_PORT") ;; *) echo "[cfap] 容器 $PG_CONTAINER 未映射 127.0.0.1:$PG_PORT（实际：${mapped:-无}）；请设置 CFAP_PG_PORT" >&2; exit 1 ;; esac
```

```
elif container_exists; then
    echo "[cfap] 启动已存在的容器 $PG_CONTAINER（保留原数据卷）"
    docker start "$PG_CONTAINER" >/dev/null
```

---

## [93] MEDIUM — `deploy/scripts/start.sh` line 73-73

The liveness check-then-start sequence has no mutual exclusion: two overlapping `start.sh` runs (or a run racing an operator's manual `python -m cfap.dispatcher`) both see `dispatcher_pid` empty and both spawn a dispatcher, after which `echo $! >"$PID_FILE"` keeps only the last PID — the orphan keeps claiming/leasing tasks, both processes interleave into the same `dispatcher.log`, and `stop.sh` can no longer terminate it. Guard the critical section with a lock, e.g.:

```sh
exec 9>"$RUN_DIR/start.lock"
flock -n 9 || { echo "[cfap] 另一个 start.sh 正在执行" >&2; exit 1; }
```

(placed right after `mkdir -p "$LOG_DIR" "$RUN_DIR"`, before the `dispatcher_pid` check).

```
mkdir -p "$LOG_DIR" "$RUN_DIR"
```

---

## [94] MEDIUM — `deploy/scripts/status.sh` line 21-23

`container_running` / `container_exists` are both built on `docker ps ... 2>/dev/null | grep -qx`, so when the docker CLI exists but the daemon is unreachable (daemon not started, socket permission denied, DOCKER_HOST misconfigured) both helpers silently return false and this branch prints the definite claim "容器不存在". That is a false statement and a dangerous misdiagnosis — it points the operator at `start.sh`, which will then try to *create* a brand-new container/volume. Distinguish "cannot query docker" from "container really missing".

```
    else
        echo "❌ PostgreSQL 容器: $PG_CONTAINER 不存在"
    fi
```

---

## [95] MEDIUM — `deploy/scripts/common.sh` line 34-36

These derived exports are assigned unconditionally, so they silently clobber values the operator supplied via the environment or `deploy/.env`. `load_env()` deliberately respects already-set variables ("only export unset ones"), but any `.env`/shell value named `PY`, `PG_CONTAINER`, `PG_USER`, `PG_DB`, `PG_PORT`, `OPENMA_URL`, `SANDBOX_URL`, `OLLAMA_URL`, `LOG_DIR`, `RUN_DIR`, `PID_FILE`, `LOG_FILE`, `BACKUP_DIR` or `HEALTH_TIMEOUT` is overwritten here, and several of them (`LOG_DIR`, `RUN_DIR`, `PID_FILE`, `LOG_FILE`, `PY`) have no `CFAP_*` knob at all, so they cannot be overridden. Concrete trap: `BACKUP_DIR=/mnt/nas/backups` in `deploy/.env` is ignored and backups land in `$ROOT/backups` again; `PG_PORT=55450` in `.env` is ignored and `start.sh` publishes 55440 (or fails with "port is already allocated"). Either honour pre-existing values, or rename the internal variables (e.g. `CFAP_PG_CONTAINER_RESOLVED`) so the "don't override what the user set" contract of `load_env` holds.

```
export ROOT DEPLOY_DIR SCRIPT_DIR
export PY="${CFAP_PYTHON:-$HOME/venvs/cfap/bin/python}"
export PG_CONTAINER="${CFAP_PG_CONTAINER:-cfap-postgres}"
```

---

## [96] MEDIUM — `deploy/scripts/stop.sh` line 34-35

`dispatcher_pid()` returns only a **single** PID (common.sh does `pgrep -f 'cfap\.dispatcher' | head -n 1`), so when more than one Dispatcher instance is running (easy to hit: start.sh writes a PID file, but a second manual `python -m cfap.dispatcher` run is also discovered by pgrep), stop.sh terminates just one of them and then unconditionally prints "[cfap] Dispatcher 已停止" and `rm -f "$PID_FILE"`. The remaining instance keeps polling, claiming tasks and holding leases while the operator believes the service is down — and if it later dies, its PID file is already gone, so status/stop can no longer find it via the file. Suggest stopping all matching PIDs (and, if the script is meant to be single-instance-only, explicitly warn when >1 is found).

```
pid="$(dispatcher_pid || true)"
if [[ -n "$pid" ]]; then
```

---

## [97] MEDIUM — `deploy/scripts/stop.sh` line 37-37

The `2>/dev/null || true` discards the *reason* `kill` failed. ESRCH (already gone) is benign, but EPERM — the recycled/stale PID belongs to a process owned by another user (root daemon, another account) — is silently swallowed: the loop then burns the full `${STOP_TIMEOUT}` seconds on `kill -0` (which also succeeds for a process you cannot signal, see the identity issue), and with `--force` the subsequent `kill -KILL` fails the same way yet the script still reports "Dispatcher 已停止". Distinguish the cases so a permission failure aborts immediately with a clear message instead of looking like a slow graceful stop.

```
    kill -TERM "$pid" 2>/dev/null || true
```

---

## [98] MEDIUM — `deploy/scripts/stop.sh` line 61-62

This branch contradicts the invariant declared in the script's own header ("红线：不 stop/rm 现有容器") and in start.sh ("复用现有 cfap-postgres 容器 ... 不会 stop / rm 任何现有容器"). `container_running`/`container_exists` only match the **name** `cfap-postgres`, so if the container was pre-existing and shared by other local services (the exact scenario start.sh was designed for), `--with-postgres` shuts down someone else's database with no warning and no confirmation prompt. Ownership cannot currently be proven because start.sh does not label the container it creates (no `--label` in `docker run`). Suggest tagging created containers (e.g. `--label io.cfap=1`) and gating the stop on `docker inspect -f '{{index .Config.Labels "io.cfap"}}'`, otherwise print an explicit warning that non-CFAP consumers will lose the DB.

```
        echo "[cfap] 优雅停止容器 $PG_CONTAINER（docker stop，不删除容器与数据卷）"
        docker stop "$PG_CONTAINER" >/dev/null
```

---

## [99] HIGH — `deploy/compose.yaml` line 52-52

The dispatcher's DSN default is shadowed by `deploy/.env`: the header tells users to `cp .env.example -> .env`, and `.env.example` already defines `CFAP_DATABASE_URL=postgresql://cfap:...@127.0.0.1:55440/cfap`. Compose interpolation prefers the env-file value, so the default below (and the placeholder password) is never applied — inside the container `127.0.0.1:55440` is the container itself, so the dispatcher cannot reach `cfap-postgres` and will crash-loop (`restart: unless-stopped` hides this as an infinite restart).

Two related problems in the same line: the password is duplicated as a literal `CHANGE_ME_DB_PASSWORD` instead of referencing `${CFAP_PG_PASSWORD}`, so setting only `CFAP_PG_PASSWORD` in `.env` makes `POSTGRES_PASSWORD` and the dispatcher DSN disagree (auth failure).

Suggest deriving the in-network DSN from the same variables the postgres service uses, under a distinct variable name so the host-oriented `.env` value cannot leak into the container.

```
      CFAP_DATABASE_URL: ${CFAP_DATABASE_URL:-postgresql://cfap:CHANGE_ME_DB_PASSWORD@cfap-postgres:5432/cfap}
```

---

## [100] HIGH — `deploy/compose.yaml` line 66-68

`python:3.12-slim` ships without the project's runtime dependencies (e.g. psycopg, used by `cfap/db.py`), and `/app` is mounted read-only from the host repo, so there is no place to install them and no build/entrypoint step in this service. `python -m cfap.dispatcher` will therefore fail with `ModuleNotFoundError` immediately after `depends_on` is satisfied and enter a restart loop; the host's `~/venvs/cfap` (used by `deploy/scripts/common.sh` via `PY`) is not visible in the container.

Either add a minimal image/Dockerfile that installs requirements, or install into a container-local venv at start-up (which also requires a writable path, not `:ro`), and make PYTHONPATH explicit.

```
    volumes:
      # 挂载仓库根目录供 python -m cfap.* 直接运行（只读源码；日志在容器内 stdout）
      - ..:/app:ro
```

---

## [101] HIGH — `cfap/monitoring.py` line 700-705

`check_alerts` iterates over **all** entries in `health["services"]`, which includes `ollama`, and unconditionally marks them `critical`. This contradicts the rest of the module: `REQUIRED_SERVICES` excludes ollama, the docstring/`_print_health` treat it as an optional enhancement (⚠️), and the `health` CLI exit code only fails on required services. Consequences: a deployment without Ollama (very common) emits a spurious `critical` alert plus a `logger.error` on every run, and `python -m cfap.monitoring alerts` exits 1 even though everything required is healthy — which makes the whole alert stream noisy and unreliable for downstream consumers.

Suggest differentiating by service criticality:
```python
level = "critical" if name in REQUIRED_SERVICES else "warning"
```
and consider skipping (or downgrading) optional services entirely.

```
        for name, svc in services.items():
            if isinstance(svc, Mapping) and not svc.get("ok", False):
                _add_alert(
                    alerts,
                    f"service_unavailable:{name}",
                    level="critical",
```

---

## [102] HIGH — `deploy/compose.yaml` line 72-79

The `CFAP_OPENMA_AGENT` / `CFAP_OPENMA_ENV` entries injected into this container are never read: `DispatcherConfig.from_env()` only consumes `CFAP_DISPATCHER_*`, and the argparse default for `--openma-agent` is `None` (the only env fallback in the CLI is `CFAP_OPENMA_URL`, cfap/dispatcher.py:1763/1768). Since `--openma-agent` is not forwarded in `command:` either, `default_agent_id` stays `None` and `OpenMAAdapter.create_session` raises "缺少 OpenMA agent…未提供 default_agent_id" for any task without `execution_config.openma_agent` — the exact opposite of the working host-side flow in `deploy/scripts/start.sh:83`. Pass the agent explicitly via the command (and drop `CFAP_OPENMA_ENV`, which no code reads).

```
    command:
      - python
      - -m
      - cfap.dispatcher
      - --adapter
      - openma
      - --openma-url
      - ${CFAP_OPENMA_URL:-http://host.docker.internal:8787}
```

---

## [103] HIGH — `cfap/backup.py` line 749-750

The "target already has tables → refuse" guard is silently bypassed whenever the probe fails. `psql` can return non-zero for many reasons unrelated to emptiness (no connect privilege on the target, statement timeout, `docker exec` hiccup, ON_ERROR_STOP from a session setting). In that case `table_count` is forced to `0`, the `not force` branch is skipped, `exists` stays `True` (so no `CREATE DATABASE`), and the dump is streamed straight into a possibly non-empty target — exactly the overwrite the docstring promises to prevent, with no diagnostic and no `status: failed`/`stage` record of the failed probe. Distinguish "probe failed" from "probe says zero" (and surface the error), e.g. return early with `stage: "inspect_target"` when `code != 0`, or treat the probe failure as `force`-worthy.

```
        table_count = int(out.strip().splitlines()[0]) if code == 0 and out.strip() else 0
        if table_count > 0 and not force:
```

---

## [104] HIGH — `cfap/backup.py` line 702-703

This guard (and the identical one in `drop_database`, `if target == DEFAULT_PG_DB: raise BackupError("拒绝删除 cfap 生产库")`) compares against the hardcoded constant, while the backup side of the module resolves the live database from configuration: `database = database or env.get(ENV_PG_DB) or DEFAULT_PG_DB`, and `deploy/compose.yaml` / `deploy/.env.example` allow `CFAP_PG_DB` to be anything (`POSTGRES_DB: ${CFAP_PG_DB:-cfap}`). In any deployment that overrides `CFAP_PG_DB`, the advertised invariant "默认不动生产库" silently disappears — `restore_postgres(--target-db <that name>)` and `drop_database(<that name>)` are accepted without `--force`, and `drop_database` will even execute `DROP DATABASE ... WITH (FORCE)` against the live database. Resolve the protected name from the same environment/parameter source used for backup and compare case-insensitively.

```
    if target == DEFAULT_PG_DB and not force:
        raise BackupError(
```

---

## [105] HIGH — `deploy/scripts/restore.sh` line 91-94

The header advertises "默认拒绝覆盖 cfap 生产库", but the script forwards `--target-db` untouched and relies entirely on `cfap/backup.py`, where the guard is a hardcoded literal: `if target == DEFAULT_PG_DB` (`DEFAULT_PG_DB = "cfap"`, cfap/backup.py:702). The deployment's real database name is configurable — `deploy/compose.yaml:27` (`POSTGRES_DB: ${CFAP_PG_DB:-cfap}`), `deploy/scripts/start.sh:37` and `common.sh:38` (`export PG_DB="${CFAP_PG_DB:-cfap}"`). So with `CFAP_PG_DB=cfap_prod`, `restore.sh dump.sql --target-db cfap_prod --execute --force` bypasses every "production" red line and reaches `drop_database()` → `DROP DATABASE "cfap_prod" WITH (FORCE)` (cfap/backup.py:654-660, 754-758): the live DB is deleted outright. restore.sh already sources common.sh, so it should compare `$target_db` against `$PG_DB` here instead of trusting the constant.

```
if [[ -z "$target_db" ]]; then
    echo "[cfap] 需要 --target-db <db>（PostgreSQL）或 --openma-target <path>（OpenMA SQLite）" >&2
    exit 2
fi
```

---

## [106] HIGH — `deploy/scripts/restore.sh` line 96-99

Two operational-safety gaps on the destructive path, both of which belong at this shell layer:

1. No dispatcher interlock. `common.sh` provides `dispatcher_pid()` and `stop.sh` exists precisely because the dispatcher is a long-running writer, yet `--execute` restores (and, with `--force`, `DROP DATABASE ... WITH (FORCE)` + recreate + `psql -f`) run while the dispatcher keeps committing. The result is a partially-restored production DB whose rows are silently overwritten by in-flight writes — the failure surfaces much later, far from the restore. At minimum warn (or require the dispatcher to be stopped) before `--execute`; silently proceeding is worse.

2. No confirmation and no operator-facing log. Unlike backup.sh/start.sh/stop.sh/health.sh, this script prints nothing prefixed `[cfap]` for the real action; the only record is whatever JSON Python emits. For an irreversible operation the resolved `backup_file` / `target_db` / `dry_run` / `force` should be echoed before invoking, and the `--execute --force` combination (the one that drops a database) should require an explicit confirmation so a mistyped flag order in an ops runbook cannot destroy data.

```
args=( -m cfap.backup restore-postgres "$backup_file" --target-db "$target_db" )
[[ "$dry_run" == 1 ]] && args+=(--dry-run)
[[ "$force" == 1 ]] && args+=(--force)
"$PY" "${args[@]}"
```

---

## [107] HIGH — `deploy/scripts/health.sh` line 96-96

The health verdict is decided by a plain substring test, which produces false ✅ results:
- OpenMA expects `"ok"`, but a body like `{"ok": false, "error": "..."}` (or `{"broken":...}`? no — any JSON containing the token `"ok"`) matches, so an explicitly unhealthy response is reported as healthy and the script exits 0.
- OpenSandbox expects `healthy`, which is also a substring of `unhealthy` / `not healthy`, i.e. a service reporting failure with HTTP 200 turns green.

Prefer extracting the status field and comparing its value (e.g. via `python -c`/`jq`), or at minimum anchor the match (`'"status":"ok"'`, and reject `unhealthy`).

```
    if [[ "$code" == "200" && "$body" == *"$expect"* ]]; then
```

---

## [108] HIGH — `deploy/scripts/start.sh` line 39-39

The new-container branch is broken by the mount target: `postgres:18-alpine` (the default here and in compose.yaml) expects the data volume mounted at **`/var/lib/postgresql`**, not `/var/lib/postgresql/data` — this repo already recorded that pitfall (`memory/2026-12-30.md`: "PG18 坑：数据卷必须挂 `/var/lib/postgresql`（不是 `/var/lib/postgresql/data`，否则启动报 'data in unused mount'）"). The 18+ entrypoint aborts with the "...mount a volume at /var/lib/postgresql" error, so the container never becomes running; combined with the readiness probe this script only fails after a 30s timeout with the misleading message "PostgreSQL 未就绪". Fix the mount path (and keep `${PG_VERSION}`-independent), e.g. mount at `/var/lib/postgresql`, or pin the image to `postgres:17-alpine` if `/data` must be kept. Note the same mistake exists in `deploy/compose.yaml:33` — fix both so they don't drift again.

```
        -v "${CFAP_PG_VOLUME:-cfap_pgdata}:/var/lib/postgresql/data" \
```

---

## [109] HIGH — `deploy/scripts/common.sh` line 76-76

`dispatcher_pid()` trusts the PID file too weakly, and the failure mode in `stop.sh` is dangerous:

1. `^[0-9]+$` accepts `0`. `kill -0 0` succeeds (signal 0 to the *current process group*), so a truncated/zeroed/hand-edited `dispatcher.pid` makes this function echo `0`. Then in `stop.sh` the next statement is `kill -TERM "$pid"` → `kill -TERM 0`, i.e. SIGTERM to the whole process group (the operator's shell / SSH session), and the following `while kill -0 0` loop never terminates; with `--force` it escalates to `kill -KILL 0`. In `start.sh` a `0` is also non-empty, so it wrongly prints "Dispatcher 已在运行（pid=0）" and skips starting.
2. The file branch never verifies the PID still belongs to the dispatcher. If the daemon died and the PID was recycled (`start.sh` writes `$!` without any forking, but the file survives a reboot/host restart), `stop.sh` sends SIGTERM/SIGKILL to an unrelated process — possibly a critical one — and `health.sh`/`status.sh` report a false "running".

Suggested: reject `0`/`1` and cross-check the command line before trusting the recorded PID.

```
        if [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
```

---

