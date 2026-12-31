"""P5 备份与恢复测试（CFAP-05 §8.4）。

覆盖：
- 单元测试（不依赖 docker / 不碰生产库）：
  - backup_postgres（注入 runner，验证 docker exec pg_dump 参数与失败路径）
  - backup_openma_sqlite（只读在线备份 / 源文件缺失跳过）
  - backup_configs（tar.gz 不包含真实 .env 密钥）
  - backup_artifacts（本地文件复制 / 缺失跳过 / 无产物跳过 / 外部 URI 跳过）
  - restore_postgres（默认拒绝 cfap 生产库、拒绝覆盖已有表库、dry-run 不执行）
  - restore_postgres（注入 runner，验证建库/导入/校验流程）
  - restore_openma_sqlite（dry-run / 恢复 / 拒绝覆盖）
- 演练：
  - 数据库恢复演练：真实 `pg_dump` → 临时库 `CREATE DATABASE cfap_restore_test_*`
    → 恢复 → 校验关键表 → `DROP DATABASE`（不动 55440 的 cfap 库）
  - 任务恢复 / 执行状态对账演练（StubRuntimeAdapter，测试事务内回滚）
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase, ensure_schema, test_dsn

from cfap import backup, db
from cfap.cost_manager import CostManager
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.repo import agent_sessions as agent_sessions_repo
from cfap.runtime_adapter import StubRuntimeAdapter


class BackupComponentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="cfap_backup_unit_")
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    # ------------------------------------------------------------------ postgres
    def test_backup_postgres_uses_docker_exec_pg_dump(self):
        calls = []

        def runner(args, input_text, timeout):
            calls.append(args)
            return 0, "-- CFAP dump\nSELECT 1;\n", ""

        result = backup.backup_postgres(
            self.root / "backups",
            timestamp_str="TS1",
            runner=runner,
            environ={},
        )
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["method"], "docker exec pg_dump")
        self.assertEqual(result["bytes"], len("-- CFAP dump\nSELECT 1;\n"))
        out_path = Path(result["path"])
        self.assertTrue(out_path.is_file())
        self.assertEqual(out_path.read_text(encoding="utf-8"), "-- CFAP dump\nSELECT 1;\n")
        self.assertEqual(calls[0][:4], ["docker", "exec", "cfap-postgres", "pg_dump"])
        self.assertIn("-U", calls[0])
        self.assertIn("cfap", calls[0])
        self.assertIn("--format=plain", calls[0])

    def test_backup_postgres_failure_returns_failed(self):
        def runner(args, input_text, timeout):
            return 1, "", "pg_dump: error: connection refused"

        result = backup.backup_postgres(
            self.root / "backups", timestamp_str="TS2", runner=runner, environ={}
        )
        self.assertEqual(result["status"], "failed")
        self.assertIn("connection refused", result["error"])
        self.assertFalse((self.root / "backups" / "postgres" / "cfap_TS2.sql").exists())

    # ------------------------------------------------------------------ openma
    def test_backup_openma_sqlite_online_backup(self):
        source = self.root / "oma.db"
        conn = sqlite3.connect(source)
        conn.execute("CREATE TABLE agents (id TEXT PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO agents (id, name) VALUES ('a1', 'p0-tool')")
        conn.commit()
        conn.close()

        result = backup.backup_openma_sqlite(
            self.root / "backups", source=source, timestamp_str="TS3"
        )
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["method"], "sqlite3.backup")
        out_path = Path(result["path"])
        self.assertTrue(out_path.is_file())
        restored = sqlite3.connect(f"file:{out_path}?mode=ro", uri=True)
        try:
            rows = restored.execute("SELECT id, name FROM agents").fetchall()
        finally:
            restored.close()
        self.assertEqual(rows, [("a1", "p0-tool")])

    def test_backup_openma_missing_source_is_skipped(self):
        result = backup.backup_openma_sqlite(
            self.root / "backups",
            source=self.root / "missing.db",
            timestamp_str="TS4",
        )
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "source_not_found")

    # ------------------------------------------------------------------ config
    def test_backup_configs_tar_excludes_env_secrets(self):
        project = self.root / "proj"
        (project / "config").mkdir(parents=True)
        (project / "config" / "pricing.yaml").write_text("version: 3\n", encoding="utf-8")
        (project / "deploy").mkdir(parents=True)
        (project / "deploy" / ".env.example").write_text("CFAP_ENV=dev\n", encoding="utf-8")
        (project / "deploy" / "compose.yaml").write_text("name: x\n", encoding="utf-8")
        (project / "deploy" / ".env").write_text(
            "CFAP_DATABASE_URL=postgresql://user:REAL_SECRET@host/db\n", encoding="utf-8"
        )
        result = backup.backup_configs(
            self.root / "backups", project_root=project, timestamp_str="TS5"
        )
        self.assertEqual(result["status"], "ok")
        self.assertIn("config/pricing.yaml", result["files"])
        self.assertIn("deploy/.env.example", result["files"])
        self.assertNotIn("deploy/.env", result["files"])
        import tarfile

        with tarfile.open(result["path"], "r:gz") as archive:
            names = archive.getnames()
        self.assertIn("config/pricing.yaml", names)
        self.assertIn("deploy/.env.example", names)
        self.assertNotIn("deploy/.env", names)

    # ------------------------------------------------------------------ artifacts
    def test_backup_artifacts_requires_database_when_no_conn(self):
        result = backup.backup_artifacts(
            self.root / "backups", timestamp_str="TS6", environ={}
        )
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "database_not_configured")

    def test_artifact_local_path_parsing(self):
        path, reason = backup._artifact_local_path("file:///tmp/a/b.txt")
        self.assertEqual(str(path), "/tmp/a/b.txt")
        self.assertIsNone(reason)
        path, reason = backup._artifact_local_path("/tmp/a/b.txt")
        self.assertEqual(str(path), "/tmp/a/b.txt")
        self.assertIsNone(reason)
        path, reason = backup._artifact_local_path("s3://bucket/key")
        self.assertIsNone(path)
        self.assertEqual(reason, "unsupported_uri_scheme:s3")
        path, reason = backup._artifact_local_path("")
        self.assertIsNone(path)
        self.assertEqual(reason, "empty_storage_uri")


class BackupArtifactsDBTests(CfapDBTestCase):
    def test_backup_artifacts_copies_local_files_and_skips_missing(self):
        with tempfile.TemporaryDirectory(prefix="cfap_artifacts_") as tmp:
            tmp_path = Path(tmp)
            artifact_file = tmp_path / "result.txt"
            artifact_file.write_text("CFAP result", encoding="utf-8")
            task = self.create_task()
            execution = self.executions.create_execution(task.id)
            self.conn.execute(
                "INSERT INTO artifacts (task_id, execution_id, artifact_type, name, storage_uri) "
                "VALUES (%s, %s, 'output', 'result.txt', %s), "
                "(%s, %s, 'output', 'missing.txt', %s), "
                "(%s, %s, 'output', 'remote.bin', 's3://bucket/remote.bin')",
                (
                    task.id,
                    execution.id,
                    artifact_file.as_uri(),
                    task.id,
                    execution.id,
                    (tmp_path / "missing.txt").as_uri(),
                    task.id,
                    execution.id,
                ),
            )
            result = backup.backup_artifacts(
                tmp_path / "backups",
                conn=self.conn,
                timestamp_str="TS7",
                environ={},
            )
            self.assertEqual(result["status"], "partial")
            self.assertEqual(result["count"], 3)
            self.assertEqual(len(result["copied"]), 1)
            copied = result["copied"][0]
            self.assertEqual(Path(copied["path"]).read_text(encoding="utf-8"), "CFAP result")
            skipped_reasons = {item["reason"] for item in result["skipped"]}
            self.assertIn("file_not_found", skipped_reasons)
            self.assertIn("unsupported_uri_scheme:s3", skipped_reasons)

    def test_backup_artifacts_no_rows_skipped(self):
        self.conn.execute("DELETE FROM artifacts")
        with tempfile.TemporaryDirectory(prefix="cfap_artifacts_empty_") as tmp:
            result = backup.backup_artifacts(
                tmp, conn=self.conn, timestamp_str="TS8", environ={}
            )
            self.assertEqual(result["status"], "skipped")
            self.assertEqual(result["reason"], "no_artifacts")
            self.assertEqual(result["count"], 0)

    def test_run_backup_manifest_written(self):
        task = self.create_task()
        execution = self.executions.create_execution(task.id)
        self.conn.execute(
            "INSERT INTO artifacts (task_id, execution_id, artifact_type, name, storage_uri) "
            "VALUES (%s, %s, 'output', 'none', %s)",
            (task.id, execution.id, "file:///nonexistent/cfap-artifact.bin"),
        )
        with tempfile.TemporaryDirectory(prefix="cfap_manifest_") as tmp:
            def runner(args, input_text, timeout):
                return 0, "-- dump\n", ""

            manifest = backup.run_backup(
                tmp,
                components=["postgres", "config", "artifacts"],
                project_root=Path(__file__).resolve().parent.parent,
                conn=self.conn,
                runner=runner,
                timestamp_str="TS9",
                environ={},
            )
            self.assertEqual(manifest["status"], "ok")
            self.assertEqual(manifest["components"]["postgres"]["status"], "ok")
            self.assertEqual(manifest["components"]["config"]["status"], "ok")
            self.assertIn("artifacts", manifest["components"])
            manifest_path = Path(manifest["manifest_path"])
            self.assertTrue(manifest_path.is_file())
            saved = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["timestamp"], "TS9")
            self.assertEqual(saved["components"]["postgres"]["status"], "ok")


class RestoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="cfap_restore_unit_")
        self.root = Path(self.tmp.name)
        self.sql_file = self.root / "cfap_dump.sql"
        self.sql_file.write_text("-- PostgreSQL database dump\nSELECT 1;\n", encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_restore_postgres_refuses_prod_database_by_default(self):
        with self.assertRaises(backup.BackupError) as ctx:
            backup.restore_postgres(self.sql_file, target_db="cfap", environ={})
        self.assertIn("拒绝默认覆盖 cfap 生产库", str(ctx.exception))

    def test_restore_postgres_rejects_invalid_identifier(self):
        with self.assertRaises(backup.BackupError):
            backup.restore_postgres(self.sql_file, target_db="bad;drop", environ={})
        with self.assertRaises(backup.BackupError):
            backup.restore_postgres(self.sql_file, target_db="1bad", environ={})

    def test_restore_postgres_missing_file(self):
        with self.assertRaises(backup.BackupError):
            backup.restore_postgres(
                self.root / "nope.sql", target_db="cfap_restore_test", environ={}
            )

    def test_restore_postgres_dry_run_does_not_call_runner(self):
        def runner(args, input_text, timeout):
            raise AssertionError("dry-run 不应执行任何命令")

        result = backup.restore_postgres(
            self.sql_file,
            target_db="cfap_restore_test",
            dry_run=True,
            runner=runner,
            environ={},
        )
        self.assertEqual(result["status"], "dry_run")
        self.assertEqual(result["operation"], "restore_postgres")
        self.assertTrue(result["steps"])

    def test_restore_postgres_flow_with_fake_runner(self):
        calls = []

        def runner(args, input_text, timeout):
            calls.append((args, input_text))
            last = args[-1] if args else ""
            if last == "-":
                return 0, "", ""
            if "pg_database" in last:
                return 0, "", ""  # 目标库不存在
            if last.startswith("CREATE DATABASE"):
                return 0, "", ""
            if "information_schema.tables" in last:
                return 0, "14\n", ""
            if last.startswith("SELECT count(*)"):
                return 0, "5\n", ""
            return 0, "", ""

        result = backup.restore_postgres(
            self.sql_file,
            target_db="cfap_restore_fake",
            runner=runner,
            environ={},
        )
        self.assertEqual(result["status"], "ok")
        self.assertTrue(result["verified"])
        self.assertEqual(result["table_count"], 14)
        self.assertEqual(result["key_table_counts"]["tasks"], 5)
        # 确认调用了建库、导入、校验
        sqls = [args[-1] for args, _ in calls if args]
        self.assertTrue(any("CREATE DATABASE" in sql for sql in sqls))
        self.assertTrue(any(args[-1] == "-" for args, _ in calls))
        self.assertEqual(
            next(input_text for args, input_text in calls if args[-1] == "-"),
            self.sql_file.read_text(encoding="utf-8"),
        )

    def test_restore_postgres_refuses_existing_tables_without_force(self):
        def runner(args, input_text, timeout):
            last = args[-1] if args else ""
            if "pg_database" in last:
                return 0, "1\n", ""
            if "information_schema.tables" in last:
                return 0, "14\n", ""
            return 0, "", ""

        with self.assertRaises(backup.BackupError) as ctx:
            backup.restore_postgres(
                self.sql_file,
                target_db="cfap_restore_fake",
                runner=runner,
                environ={},
            )
        self.assertIn("已存在 14 张表", str(ctx.exception))

    def test_restore_openma_sqlite_dry_run_and_restore(self):
        source_db = self.root / "oma.db"
        conn = sqlite3.connect(source_db)
        conn.execute("CREATE TABLE agents (id TEXT PRIMARY KEY)")
        conn.execute("INSERT INTO agents (id) VALUES ('a1')")
        conn.commit()
        conn.close()

        target = self.root / "restore" / "oma_restore.db"
        dry = backup.restore_openma_sqlite(source_db, target_path=target, dry_run=True)
        self.assertEqual(dry["status"], "dry_run")
        self.assertFalse(target.exists())
        result = backup.restore_openma_sqlite(source_db, target_path=target)
        self.assertEqual(result["status"], "ok")
        self.assertTrue(target.is_file())
        self.assertIn("agents", result["tables"])
        with self.assertRaises(backup.BackupError):
            backup.restore_openma_sqlite(source_db, target_path=target)
        overwritten = backup.restore_openma_sqlite(
            source_db, target_path=target, force=True
        )
        self.assertEqual(overwritten["status"], "ok")

    def test_drop_database_refuses_prod(self):
        with self.assertRaises(backup.BackupError):
            backup.drop_database("cfap", environ={})


@unittest.skipIf(
    os.environ.get("CFAP_SKIP_DB_DRILL") == "1",
    "CFAP_SKIP_DB_DRILL=1，跳过真实数据库恢复演练",
)
class BackupRestoreDrillTests(unittest.TestCase):
    """真实数据库恢复演练：只读导出 cfap 库 → 恢复到临时库 → 校验 → 删除临时库。"""

    @classmethod
    def setUpClass(cls):
        if shutil.which("docker") is None:
            raise unittest.SkipTest("docker 不可用，跳过数据库恢复演练")
        code, out, _ = backup._resolve_command(
            ["docker", "ps", "--format", "{{.Names}}"], timeout=10
        )
        if code != 0 or "cfap-postgres" not in out.splitlines():
            raise unittest.SkipTest("cfap-postgres 容器未运行，跳过数据库恢复演练")
        ensure_schema()

    def test_pg_dump_restore_drill_temp_database(self):
        tmp = tempfile.TemporaryDirectory(prefix="cfap_restore_drill_")
        temp_db = f"cfap_restore_test_{uuid.uuid4().hex[:8]}"
        ts = f"drill_{uuid.uuid4().hex[:8]}"
        try:
            dump = backup.backup_postgres(
                tmp.name, timestamp_str=ts, environ={}
            )
            self.assertEqual(dump["status"], "ok", dump)
            self.assertTrue(Path(dump["path"]).is_file())

            dry = backup.restore_postgres(
                dump["path"], target_db=temp_db, dry_run=True, environ={}
            )
            self.assertEqual(dry["status"], "dry_run")

            restored = backup.restore_postgres(
                dump["path"], target_db=temp_db, environ={}
            )
            self.assertEqual(restored["status"], "ok", restored)
            self.assertTrue(restored["verified"])
            self.assertEqual(restored["table_count"], 14)
            for table in backup._KEY_TABLES:
                self.assertIsNotNone(restored["key_table_counts"][table])

            # 与源库（独立连接读取已提交状态）比对关键表行数
            source_conn = db.connect(test_dsn())
            try:
                source_tasks = source_conn.execute(
                    "SELECT count(*) AS c FROM tasks"
                ).fetchone()["c"]
                source_executions = source_conn.execute(
                    "SELECT count(*) AS c FROM executions"
                ).fetchone()["c"]
                source_ledger = source_conn.execute(
                    "SELECT count(*) AS c FROM cost_ledger"
                ).fetchone()["c"]
                source_conn.commit()
            finally:
                source_conn.close()
            self.assertEqual(restored["key_table_counts"]["tasks"], source_tasks)
            self.assertEqual(
                restored["key_table_counts"]["executions"], source_executions
            )
            self.assertEqual(restored["key_table_counts"]["cost_ledger"], source_ledger)
        finally:
            dropped = backup.drop_database(temp_db, environ={})
            self.assertEqual(dropped["status"], "ok", dropped)
            tmp.cleanup()


class TaskRecoveryReconcileDrillTests(CfapDBTestCase):
    """任务恢复 / 执行状态对账演练（CFAP-05 §8.4；Stub adapter，事务回滚）。"""

    def _dispatcher(self, adapter, owner_id):
        config = DispatcherConfig(
            poll_interval_s=0.0,
            max_concurrency=10,
            max_concurrency_per_agent=10,
            max_concurrency_per_model=10,
            retry_backoff_base_s=0.0,
            retry_backoff_factor=2.0,
            retry_backoff_cap_s=0.0,
        )
        return Dispatcher(
            self.conn, adapter=adapter, owner_id=owner_id, config=config
        )

    def test_task_recovery_and_execution_reconcile_drill(self):
        from cfap.db import utcnow

        task = self.create_queued_task(timeout_seconds=600, max_retries=3)
        stub = StubRuntimeAdapter(pending_forever=True)
        first = self._dispatcher(stub, "p5-drill-dispatcher-a")
        result = first.dispatch_once()
        self.assertIn(task.id, result.claimed)
        self.assertIn(task.id, result.started)
        execution = self.executions.list_executions(task.id)[0]
        self.assertEqual(execution.status, "running")
        runtime_id = execution.runtime_execution_id
        self.assertEqual(self.tasks.get_task(task.id).status, "running")
        self.assertIsNotNone(
            agent_sessions_repo.get_agent_session_by_execution(self.conn, execution.id)
        )

        # 模拟 Dispatcher 异常退出：租约过期后由新实例接管
        future = utcnow().replace(year=utcnow().year + 1)
        self.leases.expire_stale(now=future)
        second = self._dispatcher(stub, "p5-drill-dispatcher-b")
        reconcile_result = second.dispatch_once()
        self.assertIn(task.id, reconcile_result.reconciled)
        self.assertEqual(reconcile_result.claimed, [])
        self.assertEqual(reconcile_result.started, [])
        self.assertEqual(len(self.executions.list_executions(task.id)), 1)
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(stub.start_calls, 1)

        # 恢复后正常完成 + 执行状态对账
        stub.complete_execution(runtime_id, {"recovered": True})
        final = second.dispatch_once()
        self.assertIn(task.id, final.completed)
        self.assertEqual(self.tasks.get_task(task.id).status, "completed")
        refreshed = self.executions.get_execution(execution.id)
        self.assertEqual(refreshed.status, "completed")
        self.assertEqual(refreshed.output, {"recovered": True})
        reconcile_cost = CostManager(self.conn).reconcile_execution_cost(execution.id)
        self.assertEqual(reconcile_cost["status"], "ok")
        self.assertEqual(reconcile_cost["missing_ledger_usage_ids"], [])


if __name__ == "__main__":
    unittest.main()
