"""CFAP P1 数据库结构测试：13 张核心表、索引、约束、迁移幂等、追加写入保护。"""

from __future__ import annotations

import os
import sys
import unittest
import uuid

import psycopg

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase, ensure_schema, test_dsn

from cfap import db, migrate
from cfap.repo import cost as cost_repo
from cfap.state_machine import EXECUTION_STATUSES, TASK_STATUSES

CORE_TABLES = (
    "tasks",
    "executions",
    "agents",
    "agent_sessions",
    "models",
    "executors",
    "task_events",
    "execution_events",
    "task_leases",
    "model_usages",
    "cost_ledger",
    "approvals",
    "artifacts",
)

EXPECTED_INDEXES = (
    # CFAP-02 §8.1 核心索引
    "idx_tasks_status",
    "idx_tasks_priority",
    "idx_tasks_created_at",
    "idx_tasks_queue_order",
    "idx_executions_task_id",
    "idx_executions_status",
    "idx_executions_created_at",
    "idx_agent_sessions_execution_id",
    "idx_task_events_task_id",
    "idx_task_events_created_at",
    "idx_execution_events_execution_id",
    "idx_execution_events_processed",
    "idx_task_leases_task_id",
    "idx_task_leases_expires_at",
    "idx_model_usages_execution_id",
    "idx_model_usages_model_id",
    "idx_model_usages_occurred_at",
    "idx_cost_ledger_task_id",
    "idx_cost_ledger_execution_id",
    "idx_cost_ledger_created_at",
    "idx_approvals_task_id",
    "idx_approvals_status",
    "idx_approvals_created_at",
    "idx_artifacts_task_id",
    "idx_artifacts_execution_id",
    # 唯一索引
    "uq_tasks_request_id",
    "uq_task_leases_active_task",
    "uq_agent_sessions_runtime_session_id",
)


class SchemaTests(CfapDBTestCase):
    # ------------------------------------------------------------------ 表
    def test_all_13_core_tables_exist(self):
        ensure_schema()
        rows = self.conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
        ).fetchall()
        names = {r["table_name"] for r in rows}
        missing = [t for t in CORE_TABLES if t not in names]
        self.assertEqual(missing, [], f"缺少核心表: {missing}")
        self.assertIn("schema_migrations", names)

    def test_indexes_exist(self):
        rows = self.conn.execute(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'public'"
        ).fetchall()
        names = {r["indexname"] for r in rows}
        missing = [i for i in EXPECTED_INDEXES if i not in names]
        self.assertEqual(missing, [], f"缺少索引: {missing}")

    def test_partial_unique_index_on_active_lease(self):
        row = self.conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' "
            "AND indexname = 'uq_task_leases_active_task'"
        ).fetchone()
        self.assertIsNotNone(row, "缺少租约部分唯一索引 uq_task_leases_active_task")
        definition = row["indexdef"].lower()
        self.assertIn("unique", definition)
        self.assertIn("where", definition)
        self.assertIn("active", definition)

    # ------------------------------------------------------------------ 类型
    def test_time_columns_are_timestamptz(self):
        expected = {
            "tasks": ("created_at", "updated_at", "started_at", "completed_at"),
            "executions": ("started_at", "finished_at", "created_at"),
            "task_events": ("created_at",),
            "execution_events": ("received_at", "processed_at"),
            "task_leases": ("acquired_at", "expires_at", "heartbeat_at", "released_at"),
            "cost_ledger": ("created_at",),
        }
        for table, columns in expected.items():
            rows = self.conn.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = %s",
                (table,),
            ).fetchall()
            types = {r["column_name"]: r["data_type"] for r in rows}
            for col in columns:
                self.assertIn(col, types, f"{table}.{col} 不存在")
                self.assertEqual(
                    types[col], "timestamp with time zone", f"{table}.{col} 必须是 TIMESTAMPTZ"
                )

    def test_money_columns_are_numeric(self):
        expected = {
            "tasks": ("budget_limit", "actual_cost"),
            "executions": ("estimated_cost", "actual_cost"),
            "cost_ledger": ("quantity", "unit_price", "amount", "exchange_rate", "amount_base"),
            "models": ("input_price", "output_price"),
        }
        for table, columns in expected.items():
            rows = self.conn.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = %s",
                (table,),
            ).fetchall()
            types = {r["column_name"]: r["data_type"] for r in rows}
            for col in columns:
                self.assertEqual(types.get(col), "numeric", f"{table}.{col} 必须是 NUMERIC")

    # ------------------------------------------------------------------ 唯一约束
    def test_unique_constraints_enforced(self):
        # tasks.task_code
        task = self.create_task()
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO tasks (task_code, title, agent_id, executor_id) VALUES (%s, 'dup', %s, %s)",
            (task.task_code, self.agent_id, self.executor_id),
        )
        # tasks.request_id
        task2 = self.create_task(request_id=f"req-{uuid.uuid4().hex}")
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO tasks (task_code, title, agent_id, executor_id, request_id) "
            "VALUES (%s, 'dup', %s, %s, %s)",
            (f"CFAP-TASK-DUP-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id, task2.request_id),
        )
        # executions.idempotency_key / (task_id, execution_no)
        execution = self.executions.create_execution(task.id)
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO executions (execution_code, task_id, execution_no, idempotency_key) "
            "VALUES (%s, %s, %s, %s)",
            (
                f"CFAP-EXEC-DUP-{uuid.uuid4().hex[:8]}",
                task.id,
                99,
                execution.idempotency_key,
            ),
        )
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO executions (execution_code, task_id, execution_no, idempotency_key) "
            "VALUES (%s, %s, %s, %s)",
            (
                f"CFAP-EXEC-DUP-{uuid.uuid4().hex[:8]}",
                task.id,
                execution.execution_no,
                f"other-key-{uuid.uuid4().hex}",
            ),
        )
        # execution_events (execution_id, runtime_event_id)
        self.conn.execute(
            "INSERT INTO execution_events (execution_id, runtime_event_id, event_type) "
            "VALUES (%s, %s, 'tool_called')",
            (execution.id, "evt-schema-dup"),
        )
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO execution_events (execution_id, runtime_event_id, event_type) "
            "VALUES (%s, %s, 'tool_called')",
            (execution.id, "evt-schema-dup"),
        )
        # cost_ledger.idempotency_key
        self.conn.execute(
            "INSERT INTO cost_ledger (task_id, cost_type, amount, idempotency_key) "
            "VALUES (%s, 'input', 1.0, %s)",
            (task.id, "schema-dup-key"),
        )
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO cost_ledger (task_id, cost_type, amount, idempotency_key) "
            "VALUES (%s, 'input', 1.0, %s)",
            (task.id, "schema-dup-key"),
        )
        # task_leases.lease_token
        lease = self.leases.acquire(task.id, "schema-owner")
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO task_leases (task_id, owner_id, lease_token, lease_status, expires_at) "
            "VALUES (%s, 'other', %s, 'released', now() + interval '1 minute')",
            (task.id, lease.lease_token),
        )

    def test_task_and_execution_no_unique_constraint_exists(self):
        rows = self.conn.execute(
            "SELECT conname, contype, pg_get_constraintdef(oid) AS def "
            "FROM pg_constraint WHERE conrelid = 'executions'::regclass"
        ).fetchall()
        defs = {(r["conname"], r["def"]) for r in rows}
        found = any(
            "UNIQUE (task_id, execution_no)" in d for _, d in defs
        )
        self.assertTrue(found, f"executions 缺少 (task_id, execution_no) 唯一约束: {defs}")
        rows = self.conn.execute(
            "SELECT conname, pg_get_constraintdef(oid) AS def "
            "FROM pg_constraint WHERE conrelid = 'execution_events'::regclass"
        ).fetchall()
        found = any("UNIQUE (execution_id, runtime_event_id)" in r["def"] for r in rows)
        self.assertTrue(found, "execution_events 缺少 (execution_id, runtime_event_id) 唯一约束")

    # ------------------------------------------------------------------ CHECK
    def test_task_check_constraints(self):
        # 非法 status
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO tasks (task_code, title, status, agent_id, executor_id) "
            "VALUES (%s, 't', 'not_a_status', %s, %s)",
            (f"CFAP-TASK-BAD-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id),
        )
        # budget_limit < 0
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO tasks (task_code, title, budget_limit, agent_id, executor_id) "
            "VALUES (%s, 't', -1, %s, %s)",
            (f"CFAP-TASK-BAD-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id),
        )
        # retry_count > max_retries
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO tasks (task_code, title, max_retries, retry_count, agent_id, executor_id) "
            "VALUES (%s, 't', 2, 3, %s, %s)",
            (f"CFAP-TASK-BAD-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id),
        )
        # timeout_seconds <= 0
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO tasks (task_code, title, timeout_seconds, agent_id, executor_id) "
            "VALUES (%s, 't', 0, %s, %s)",
            (f"CFAP-TASK-BAD-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id),
        )

    def test_execution_check_constraints(self):
        task = self.create_task()
        execution = self.executions.create_execution(task.id)
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "UPDATE executions SET status = 'bogus' WHERE id = %s",
            (execution.id,),
        )
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "UPDATE executions SET execution_no = 0 WHERE id = %s",
            (execution.id,),
        )
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "UPDATE executions SET estimated_cost = -1 WHERE id = %s",
            (execution.id,),
        )

    def test_lease_status_check_and_expiry_check(self):
        task = self.create_task()
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO task_leases (task_id, owner_id, lease_token, lease_status, expires_at) "
            "VALUES (%s, 'o', gen_random_uuid(), 'bogus', now() + interval '1 minute')",
            (task.id,),
        )
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO task_leases (task_id, owner_id, lease_token, lease_status, acquired_at, expires_at) "
            "VALUES (%s, 'o', gen_random_uuid(), 'released', now(), now() - interval '1 minute')",
            (task.id,),
        )

    def test_usage_source_check_and_cost_checks(self):
        task = self.create_task()
        execution = self.executions.create_execution(task.id)
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO model_usages (execution_id, usage_source) VALUES (%s, 'bogus_source')",
            (execution.id,),
        )
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO model_usages (execution_id, input_tokens) VALUES (%s, -1)",
            (execution.id,),
        )
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO cost_ledger (task_id, cost_type, amount, idempotency_key) "
            "VALUES (%s, '', 1.0, %s)",
            (task.id, f"empty-type-{uuid.uuid4().hex}"),
        )
        self.assert_db_error(
            psycopg.errors.CheckViolation,
            "INSERT INTO cost_ledger (task_id, cost_type, amount, exchange_rate, idempotency_key) "
            "VALUES (%s, 'input', 1.0, 0, %s)",
            (task.id, f"bad-rate-{uuid.uuid4().hex}"),
        )

    # ------------------------------------------------------------------ 外键 / 非空
    def test_foreign_key_constraints(self):
        missing = uuid.uuid4()
        self.assert_db_error(
            psycopg.errors.ForeignKeyViolation,
            "INSERT INTO tasks (task_code, title, agent_id, executor_id) VALUES (%s, 't', %s, %s)",
            (f"CFAP-TASK-FK-{uuid.uuid4().hex[:8]}", missing, self.executor_id),
        )
        self.assert_db_error(
            psycopg.errors.ForeignKeyViolation,
            "INSERT INTO tasks (task_code, title, agent_id, executor_id) VALUES (%s, 't', %s, %s)",
            (f"CFAP-TASK-FK-{uuid.uuid4().hex[:8]}", self.agent_id, missing),
        )
        self.assert_db_error(
            psycopg.errors.ForeignKeyViolation,
            "INSERT INTO executions (execution_code, task_id, execution_no, idempotency_key) "
            "VALUES (%s, %s, 1, %s)",
            (f"CFAP-EXEC-FK-{uuid.uuid4().hex[:8]}", missing, f"fk-key-{uuid.uuid4().hex}"),
        )
        self.assert_db_error(
            psycopg.errors.ForeignKeyViolation,
            "INSERT INTO task_events (task_id, event_type) VALUES (%s, 'x')",
            (missing,),
        )

    def test_not_null_constraints(self):
        self.assert_db_error(
            psycopg.errors.NotNullViolation,
            "INSERT INTO tasks (task_code, title, agent_id, executor_id) VALUES (%s, NULL, %s, %s)",
            (f"CFAP-TASK-NN-{uuid.uuid4().hex[:8]}", self.agent_id, self.executor_id),
        )
        self.assert_db_error(
            psycopg.errors.NotNullViolation,
            "INSERT INTO executions (task_id, execution_no, idempotency_key) VALUES (%s, 1, %s)",
            (
                self.create_task().id,
                f"no-code-{uuid.uuid4().hex}",
            ),
        )
        execution = self.executions.create_execution(self.create_task().id)
        self.assert_db_error(
            psycopg.errors.NotNullViolation,
            "INSERT INTO execution_events (execution_id, event_type) VALUES (%s, 'x')",
            (execution.id,),
        )

    # ------------------------------------------------------------------ DDL 与状态机一致
    def test_db_status_check_accepts_all_state_machine_statuses(self):
        task = self.create_task()
        for status in TASK_STATUSES:
            with self.conn.transaction():
                self.conn.execute("UPDATE tasks SET status = %s WHERE id = %s", (status, task.id))
        execution = self.executions.create_execution(task.id)
        for status in EXECUTION_STATUSES:
            with self.conn.transaction():
                self.conn.execute(
                    "UPDATE executions SET status = %s WHERE id = %s", (status, execution.id)
                )

    # ------------------------------------------------------------------ 租约唯一索引
    def test_lease_partial_unique_index_blocks_second_active_lease(self):
        task = self.create_task()
        lease = self.leases.acquire(task.id, "owner-1")
        self.assert_db_error(
            psycopg.errors.UniqueViolation,
            "INSERT INTO task_leases (task_id, owner_id, lease_token, lease_status, expires_at) "
            "VALUES (%s, 'owner-2', gen_random_uuid(), 'active', now() + interval '1 minute')",
            (task.id,),
        )
        # 释放后可再次插入 active 租约
        self.leases.release(task.id, lease.lease_token)
        self.conn.execute(
            "INSERT INTO task_leases (task_id, owner_id, lease_token, lease_status, expires_at) "
            "VALUES (%s, 'owner-2', gen_random_uuid(), 'active', now() + interval '1 minute')",
            (task.id,),
        )
        active = self.conn.execute(
            "SELECT count(*) AS n FROM task_leases WHERE task_id = %s AND lease_status = 'active'",
            (task.id,),
        ).fetchone()["n"]
        self.assertEqual(active, 1)

    # ------------------------------------------------------------------ 追加写入保护
    def test_cost_ledger_and_task_events_are_append_only(self):
        task = self.create_task()
        execution = self.executions.create_execution(task.id)
        usage = cost_repo.insert_model_usage(
            self.conn, execution.id, model_id=self.model_id, input_tokens=10, usage_source="estimated"
        )
        cost_repo.record_cost_entry(
            self.conn,
            task_id=task.id,
            execution_id=execution.id,
            usage_id=usage.id,
            cost_type="input",
            quantity=10,
            unit_price="0.01",
            amount="0.10",
            pricing_version="v1",
        )
        self.assert_db_error(psycopg.errors.RaiseException, "UPDATE cost_ledger SET amount = 0")
        self.assert_db_error(psycopg.errors.RaiseException, "DELETE FROM cost_ledger")
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE task_events SET actor = 'tampered' WHERE task_id = %s",
            (task.id,),
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "DELETE FROM task_events WHERE task_id = %s",
            (task.id,),
        )

    def test_execution_events_only_processed_fields_are_mutable(self):
        task = self.create_task()
        execution = self.executions.create_execution(task.id)
        event = self.conn.execute(
            "INSERT INTO execution_events (execution_id, runtime_event_id, event_type, payload) "
            "VALUES (%s, %s, 'tool_called', '{\"tool\": \"x\"}'::jsonb) RETURNING *",
            (execution.id, f"evt-guard-{uuid.uuid4().hex}"),
        ).fetchone()
        # 允许标记 processed
        updated = self.conn.execute(
            "UPDATE execution_events SET processed = TRUE, processed_at = now() WHERE id = %s RETURNING *",
            (event["id"],),
        ).fetchone()
        self.assertTrue(updated["processed"])
        # 不允许改 payload / DELETE
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE execution_events SET payload = '{}'::jsonb WHERE id = %s",
            (event["id"],),
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "DELETE FROM execution_events WHERE id = %s",
            (event["id"],),
        )
        # processed / processed_at 只允许 FALSE -> TRUE（单向，不能回退）
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE execution_events SET processed = FALSE WHERE id = %s",
            (event["id"],),
        )
        self.assert_db_error(
            psycopg.errors.RaiseException,
            "UPDATE execution_events SET processed_at = NULL WHERE id = %s",
            (event["id"],),
        )

    # ------------------------------------------------------------------ 迁移语义
    def test_migration_is_idempotent(self):
        # 迁移使用独立连接执行并提交（不干扰本测试的外层回滚事务）
        conn = db.connect(test_dsn())
        try:
            # 已记录的迁移默认跳过（不再重复执行 DDL，避免重复拿锁）
            skipped = migrate.migrate(conn=conn, verbose=False)
            self.assertEqual(skipped, [])
            # --force 强制重跑已记录文件
            forced = migrate.migrate(conn=conn, verbose=False, force=True)
            self.assertEqual(forced, ["001_init.sql"])
            rows = conn.execute(
                "SELECT filename, count(*) AS n, min(checksum) AS checksum "
                "FROM schema_migrations GROUP BY filename"
            ).fetchall()
            counts = {r["filename"]: r["n"] for r in rows}
            self.assertEqual(counts.get("001_init.sql"), 1)
            expected_checksum = migrate.file_checksum(
                migrate.MIGRATIONS_DIR / "001_init.sql"
            )
            self.assertEqual(rows[0]["checksum"], expected_checksum)
            tables = {
                r["table_name"]
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
                ).fetchall()
            }
            for table in CORE_TABLES:
                self.assertIn(table, tables)
        finally:
            conn.close()

    def test_migration_checksum_detects_modified_recorded_file(self):
        # 修改已记录迁移文件（校验和不一致）默认报错，除非 --force
        self.conn.execute(
            "UPDATE schema_migrations SET checksum = %s WHERE filename = '001_init.sql'",
            ("0" * 64,),
        )
        with self.assertRaises(RuntimeError):
            migrate.migrate(conn=self.conn, verbose=False)
        # --force 允许重跑并刷新校验和
        reapplied = migrate.migrate(conn=self.conn, verbose=False, force=True)
        self.assertEqual(reapplied, ["001_init.sql"])

    def test_migration_validates_required_schema(self):
        # 目标库同名外来表导致 CREATE TABLE IF NOT EXISTS 静默 no-op 时，校验必须报出缺失
        with self.conn.transaction():
            self.conn.execute("ALTER TABLE task_leases RENAME TO task_leases_foreign_tmp")
        problems = migrate.validate_schema(self.conn)
        self.assertTrue(any("task_leases" in p for p in problems), problems)
        with self.assertRaises(migrate.SchemaValidationError):
            migrate.migrate(conn=self.conn, verbose=False)

    def test_sequences_generate_readable_codes(self):
        task = self.create_task()
        self.assertRegex(task.task_code, r"^CFAP-TASK-\d{6}$")
        execution = self.executions.create_execution(task.id)
        self.assertRegex(execution.execution_code, r"^CFAP-EXEC-\d{6}$")


if __name__ == "__main__":
    unittest.main()
