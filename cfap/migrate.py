"""CFAP 迁移执行器。

用法：
    CFAP_DATABASE_URL=postgresql://... python -m cfap.migrate
    CFAP_DATABASE_URL=postgresql://... python -m cfap.migrate --force
    python cfap/migrate.py            # 同上

行为：
- 连接串只从环境变量 CFAP_DATABASE_URL 读取（见 cfap/db.py）。
- 按文件名顺序执行 cfap/migrations/*.sql；每个文件一个事务，失败回滚并中断。
- schema_migrations 记录已应用的迁移文件名 + 文件内容 SHA-256 校验和（审计用）。
- 已记录的迁移默认**跳过**（不再重复执行 SQL，避免对线上表反复拿锁）。
- `--force` 强制重跑已记录文件（重跑后会更新校验和）。
- 已记录文件内容发生变化（校验和与记录不一致）默认报错，除非 `--force`：
  新 schema 变更请新建编号迁移文件（002_xxx.sql），不要修改已记录的 001。
- 迁移结束后校验必需的表 / 列 / 约束 / 索引 / 触发器确实存在，缺失则抛
  `SchemaValidationError`（防止目标库已有同名外来表时 `CREATE TABLE IF NOT EXISTS`
  静默 no-op）。
- 只做 CREATE / ALTER 加列，不做 DROP。
"""

from __future__ import annotations

import hashlib
import sys
import time
from pathlib import Path

if __package__ in (None, ""):  # 允许 `python cfap/migrate.py` 直接运行
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from cfap import db  # type: ignore[no-redef]
    from cfap.observability import (  # type: ignore[no-redef]
        configure_logging,
        get_logger,
        log_event,
    )
else:
    from . import db
    from .observability import configure_logging, get_logger, log_event

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

logger = get_logger(__name__)

_SCHEMA_MIGRATIONS_DDL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    filename    VARCHAR(255) PRIMARY KEY,
    checksum    VARCHAR(64),
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""

# 兼容旧库（此前 schema_migrations 没有 checksum 列）
_SCHEMA_MIGRATIONS_ADD_CHECKSUM = (
    "ALTER TABLE schema_migrations ADD COLUMN IF NOT EXISTS checksum VARCHAR(64)"
)


class SchemaValidationError(RuntimeError):
    """迁移后 schema 校验失败（必需的表/列/约束等缺失）。"""


# ---------------------------------------------------------------------------
# 迁移后必须存在的 schema（与 001_init.sql + 后续迁移保持一致）
# ---------------------------------------------------------------------------

REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "models": (
        "id", "name", "provider", "model_name", "endpoint", "credential_ref",
        "input_price", "output_price", "currency", "context_limit", "enabled",
        "config", "created_at", "updated_at",
    ),
    "agents": (
        "id", "name", "agent_type", "runtime_type", "runtime_agent_id",
        "default_model_id", "system_prompt", "tool_config", "sandbox_config",
        "enabled", "created_at", "updated_at",
    ),
    "executors": (
        "id", "name", "executor_type", "runtime_type", "config", "enabled",
        "max_concurrency", "timeout_seconds", "created_at",
    ),
    "tasks": (
        "id", "task_code", "title", "description", "task_type", "status",
        "priority", "agent_id", "model_id", "executor_id", "budget_limit",
        "actual_cost", "max_retries", "retry_count", "timeout_seconds",
        "approval_policy", "execution_config", "metadata", "request_id",
        "created_at", "updated_at", "started_at", "completed_at",
    ),
    "executions": (
        "id", "execution_code", "task_id", "execution_no", "status",
        "runtime_type", "runtime_execution_id", "agent_id", "model_id",
        "executor_id", "idempotency_key", "input_snapshot", "output",
        "error_code", "error_message", "retry_of", "estimated_cost",
        "actual_cost", "started_at", "finished_at", "created_at",
    ),
    "agent_sessions": (
        "id", "task_id", "execution_id", "agent_id", "runtime_session_id",
        "session_status", "session_type", "workspace_path",
        "last_event_cursor", "last_activity_at", "created_at", "updated_at",
    ),
    "task_events": (
        "id", "task_id", "event_type", "from_status", "to_status",
        "event_data", "actor", "created_at",
    ),
    "execution_events": (
        "id", "execution_id", "runtime_event_id", "event_type", "sequence_no",
        "event_cursor", "payload", "processed", "received_at", "processed_at",
    ),
    "task_leases": (
        "id", "task_id", "owner_id", "lease_token", "lease_status",
        "acquired_at", "expires_at", "heartbeat_at", "released_at",
    ),
    "model_usages": (
        "id", "execution_id", "model_id", "provider", "provider_request_id",
        "input_tokens", "output_tokens", "cached_input_tokens", "usage_source",
        "raw_usage", "occurred_at", "created_at",
    ),
    "cost_ledger": (
        "id", "task_id", "execution_id", "usage_id", "cost_type", "quantity",
        "unit_price", "amount", "currency", "exchange_rate", "amount_base",
        "pricing_version", "idempotency_key", "created_at",
    ),
    "approvals": (
        "id", "task_id", "execution_id", "approval_type", "status",
        "requested_by", "reviewed_by", "decision", "reason", "created_at",
        "reviewed_at",
    ),
    "artifacts": (
        "id", "task_id", "execution_id", "artifact_type", "name",
        "storage_uri", "checksum", "size_bytes", "metadata", "created_at",
    ),
}

REQUIRED_CONSTRAINTS: dict[str, tuple[str, ...]] = {
    "models": (
        "models_input_price_nonneg", "models_output_price_nonneg",
        "models_context_limit_pos", "models_name_nonempty",
    ),
    "agents": ("agents_name_nonempty",),
    "executors": (
        "executors_name_nonempty", "executors_type_nonempty",
        "executors_max_concurrency_pos", "executors_timeout_pos",
    ),
    "tasks": (
        "tasks_status_check", "tasks_title_nonempty", "tasks_budget_nonneg",
        "tasks_actual_cost_nonneg", "tasks_max_retries_nonneg",
        "tasks_retry_count_nonneg", "tasks_retry_count_within_max",
        "tasks_timeout_pos",
    ),
    "executions": (
        "executions_status_check", "executions_execution_no_pos",
        "executions_task_no_unique", "executions_estimated_cost_nonneg",
        "executions_actual_cost_nonneg", "executions_retry_of_not_self",
    ),
    "task_events": (
        "task_events_event_type_nonempty", "task_events_from_status_check",
        "task_events_to_status_check",
    ),
    "execution_events": (
        "execution_events_dedup", "execution_events_event_type_nonempty",
        "execution_events_runtime_event_id_nonempty",
    ),
    "task_leases": (
        "task_leases_status_check", "task_leases_owner_nonempty",
        "task_leases_expires_after_acquired",
    ),
    "model_usages": ("model_usages_source_check", "model_usages_tokens_nonneg"),
    "cost_ledger": ("cost_ledger_cost_type_nonempty", "cost_ledger_exchange_rate_pos"),
    "approvals": (
        "approvals_type_check", "approvals_status_check",
        "approvals_decision_check",
    ),
    "artifacts": ("artifacts_size_nonneg",),
}

REQUIRED_INDEXES: tuple[str, ...] = (
    "idx_tasks_status",
    "idx_tasks_priority",
    "idx_tasks_created_at",
    "idx_tasks_agent_id",
    "idx_tasks_queue_order",
    "idx_executions_task_id",
    "idx_executions_status",
    "idx_executions_created_at",
    "idx_executions_retry_of",
    "idx_agent_sessions_execution_id",
    "idx_agent_sessions_task_id",
    "idx_task_events_task_id",
    "idx_task_events_created_at",
    "idx_execution_events_execution_id",
    "idx_execution_events_processed",
    "idx_execution_events_received_at",
    "idx_task_leases_task_id",
    "idx_task_leases_expires_at",
    "idx_model_usages_execution_id",
    "idx_model_usages_model_id",
    "idx_model_usages_occurred_at",
    "idx_cost_ledger_task_id",
    "idx_cost_ledger_execution_id",
    "idx_cost_ledger_created_at",
    "idx_cost_ledger_usage_id",
    "idx_approvals_task_id",
    "idx_approvals_status",
    "idx_approvals_created_at",
    "idx_artifacts_task_id",
    "idx_artifacts_execution_id",
    "uq_tasks_request_id",
    "uq_agent_sessions_runtime_session_id",
    "uq_task_leases_active_task",
)

REQUIRED_TRIGGERS: dict[str, tuple[str, ...]] = {
    "cost_ledger": ("trg_cost_ledger_append_only",),
    "task_events": ("trg_task_events_append_only",),
    "execution_events": ("trg_execution_events_guard",),
}

REQUIRED_SEQUENCES: tuple[str, ...] = (
    "cfap_task_code_seq",
    "cfap_execution_code_seq",
)


# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------


def migration_files(directory: Path | None = None) -> list[Path]:
    """按文件名顺序返回迁移 SQL 文件。"""
    directory = Path(directory or MIGRATIONS_DIR)
    return sorted(p for p in directory.iterdir() if p.is_file() and p.suffix == ".sql")


def file_checksum(path: Path) -> str:
    """迁移文件内容的 SHA-256（十六进制），用于审计与内容漂移检测。"""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def ensure_tracking_table(conn) -> None:
    with conn.transaction():
        conn.execute(_SCHEMA_MIGRATIONS_DDL)
        conn.execute(_SCHEMA_MIGRATIONS_ADD_CHECKSUM)


def validate_schema(conn) -> list[str]:
    """校验必需的表/列/约束/索引/触发器/序列是否存在，返回问题列表（空表示通过）。"""
    schema = conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    problems: list[str] = []

    tables = {
        r["table_name"]
        for r in conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = %s AND table_type = 'BASE TABLE'",
            (schema,),
        ).fetchall()
    }
    for table in REQUIRED_COLUMNS:
        if table not in tables:
            problems.append(f"缺少表: {schema}.{table}")

    columns: dict[str, set[str]] = {}
    for r in conn.execute(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = %s",
        (schema,),
    ).fetchall():
        columns.setdefault(r["table_name"], set()).add(r["column_name"])
    for table, required in REQUIRED_COLUMNS.items():
        if table not in tables:
            continue  # 表缺失已经报过，不再重复报每列
        present = columns.get(table, set())
        for column in required:
            if column not in present:
                problems.append(f"缺少列: {schema}.{table}.{column}")

    constraints: dict[str, set[str]] = {}
    for r in conn.execute(
        "SELECT c.relname AS table_name, con.conname AS conname "
        "FROM pg_constraint con "
        "JOIN pg_class c ON c.oid = con.conrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s",
        (schema,),
    ).fetchall():
        constraints.setdefault(r["table_name"], set()).add(r["conname"])
    for table, required in REQUIRED_CONSTRAINTS.items():
        present = constraints.get(table, set())
        for conname in required:
            if conname not in present:
                problems.append(f"缺少约束: {schema}.{table}.{conname}")

    indexes = {
        r["indexname"]
        for r in conn.execute(
            "SELECT indexname FROM pg_indexes WHERE schemaname = %s", (schema,)
        ).fetchall()
    }
    for index in REQUIRED_INDEXES:
        if index not in indexes:
            problems.append(f"缺少索引: {schema}.{index}")

    triggers: dict[str, set[str]] = {}
    for r in conn.execute(
        "SELECT event_object_table AS table_name, trigger_name "
        "FROM information_schema.triggers WHERE trigger_schema = %s",
        (schema,),
    ).fetchall():
        triggers.setdefault(r["table_name"], set()).add(r["trigger_name"])
    for table, required in REQUIRED_TRIGGERS.items():
        present = triggers.get(table, set())
        for trg in required:
            if trg not in present:
                problems.append(f"缺少触发器: {schema}.{table}.{trg}")

    sequences = {
        r["relname"]
        for r in conn.execute(
            "SELECT c.relname FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relkind = 'S'",
            (schema,),
        ).fetchall()
    }
    for seq in REQUIRED_SEQUENCES:
        if seq not in sequences:
            problems.append(f"缺少序列: {schema}.{seq}")

    return problems


def _schema_counts() -> tuple[int, int, int, int, int]:
    return (
        len(REQUIRED_COLUMNS),
        sum(len(v) for v in REQUIRED_COLUMNS.values()),
        sum(len(v) for v in REQUIRED_CONSTRAINTS.values()),
        len(REQUIRED_INDEXES),
        sum(len(v) for v in REQUIRED_TRIGGERS.values()),
    )


def migrate(
    conn=None,
    *,
    url: str | None = None,
    verbose: bool = True,
    directory: Path | None = None,
    force: bool = False,
    validate: bool = True,
) -> list[str]:
    """执行迁移（默认跳过已记录文件），返回本次**实际执行**的迁移文件名列表。

    - 已记录且内容未变：跳过（不执行 SQL）。
    - 已记录但内容校验和不一致：抛 RuntimeError（除非 force=True）。
    - force=True：重跑全部文件并更新校验和。
    - 迁移结束后校验必需 schema；失败抛 SchemaValidationError。
    """
    own_conn = conn is None
    if own_conn:
        conn = db.connect(url)
    try:
        ensure_tracking_table(conn)
        executed: list[str] = []
        skipped: list[str] = []
        for path in migration_files(directory):
            sql = path.read_text(encoding="utf-8")
            checksum = file_checksum(path)
            started = time.perf_counter()
            recorded = False
            skipped_file = False
            mismatch = False
            try:
                # 查询与执行放在同一事务内，避免额外 SELECT 起一个未提交的隐式事务
                with conn.transaction():
                    row = conn.execute(
                        "SELECT checksum FROM schema_migrations WHERE filename = %s",
                        (path.name,),
                    ).fetchone()
                    recorded = row is not None
                    if recorded and not force:
                        recorded_checksum = row["checksum"]
                        if recorded_checksum is None:
                            # 旧库（此前未记录 checksum）：补写当前校验和，不重跑文件
                            conn.execute(
                                "UPDATE schema_migrations SET checksum = %s WHERE filename = %s",
                                (checksum, path.name),
                            )
                        elif recorded_checksum != checksum:
                            mismatch = True
                            raise RuntimeError(
                                f"已记录的迁移文件 {path.name} 内容已变化 "
                                f"(recorded={recorded_checksum[:12]}..., current={checksum[:12]}...)；"
                                "已记录的迁移不可修改，请新增编号迁移文件（如 002_xxx.sql），"
                                "或使用 --force 重跑"
                            )
                        skipped_file = not mismatch
                    else:
                        conn.execute(sql)
                        if recorded:
                            conn.execute(
                                "UPDATE schema_migrations SET checksum = %s, applied_at = now() "
                                "WHERE filename = %s",
                                (checksum, path.name),
                            )
                        else:
                            conn.execute(
                                "INSERT INTO schema_migrations (filename, checksum) VALUES (%s, %s) "
                                "ON CONFLICT (filename) DO UPDATE SET checksum = EXCLUDED.checksum",
                                (path.name, checksum),
                            )
            except Exception as exc:
                if verbose:
                    print(f"[migrate] {path.name} FAILED: {exc}")
                raise
            elapsed_ms = (time.perf_counter() - started) * 1000
            if skipped_file:
                skipped.append(path.name)
                if verbose:
                    print(f"[migrate] {path.name} ... skipped (already applied, {elapsed_ms:.0f} ms)")
                continue
            if verbose:
                state = "re-applied (forced)" if recorded else "applied"
                print(f"[migrate] {path.name} ... {state} ({elapsed_ms:.0f} ms)")
            log_event(
                logger,
                "migration_applied",
                filename=path.name,
                state="re-applied" if recorded else "applied",
                elapsed_ms=round(elapsed_ms, 1),
            )
            executed.append(path.name)

        if validate:
            problems = validate_schema(conn)
            if problems:
                if verbose:
                    print(f"[migrate] schema validation FAILED: {len(problems)} problem(s)")
                    for problem in problems:
                        print(f"  - {problem}")
                raise SchemaValidationError(
                    "schema 校验失败（目标库可能存在同名外来表或迁移不完整）: "
                    + "; ".join(problems[:10])
                    + (f" 等共 {len(problems)} 项" if len(problems) > 10 else "")
                )
            if verbose:
                tables, cols, cons, idxs, trgs = _schema_counts()
                print(
                    "[migrate] schema validation OK "
                    f"({tables} tables, {cols} columns, {cons} constraints, "
                    f"{idxs} indexes, {trgs} triggers)"
                )
        log_event(
            logger,
            "migration_complete",
            applied=executed,
            skipped=skipped,
            validated=bool(validate),
        )
        if verbose:
            print(
                f"[migrate] done: applied {len(executed)} migration file(s), "
                f"skipped {len(skipped)}"
            )
        return executed
    finally:
        if own_conn:
            conn.close()


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if any(a in ("-h", "--help") for a in argv):
        print(__doc__)
        return 0
    force = False
    unknown: list[str] = []
    for arg in argv:
        if arg in ("--force", "-f"):
            force = True
        else:
            unknown.append(arg)
    if unknown:
        print(
            f"[migrate] 不支持的参数: {' '.join(unknown)}"
            "（连接串请通过 CFAP_DATABASE_URL 提供；可用 --force 强制重跑已记录迁移）",
            file=sys.stderr,
        )
        return 2
    configure_logging()
    try:
        migrate(force=force)
    except Exception as exc:  # noqa: BLE001 - CLI 顶层
        print(f"[migrate] 失败: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
