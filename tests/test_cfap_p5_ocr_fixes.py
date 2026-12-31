"""CFAP P5 OCR 修复回归测试（H-99..H-109 + M-51..M-98）。

对应 `memory/ocr-cfap-p5-high-medium.md` 的 59 条 high/medium findings。
覆盖：observability / monitoring / backup / migrate / dispatcher、
deploy 脚本（common/start/stop/status/health/backup/restore）与 compose/Dockerfile。
全部使用本地测试事务或临时目录/fake 可执行文件，不联网、不修改现有容器。
"""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap import backup, dispatcher, migrate, monitoring, observability

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPO_ROOT / "deploy" / "scripts"
REAL_PYTHON = sys.executable


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------


def _clean_env(**overrides):
    """干净的脚本运行环境：移除可能干扰的 CFAP_* / PG_* / 派生变量。"""
    env = dict(os.environ)
    for key in list(env):
        if key.startswith(("CFAP_", "PG_")):
            env.pop(key, None)
    for key in (
        "BACKUP_DIR",
        "LOG_DIR",
        "RUN_DIR",
        "PID_FILE",
        "LOG_FILE",
        "HEALTH_TIMEOUT",
        "OPENMA_URL",
        "SANDBOX_URL",
        "OLLAMA_URL",
        "OLLAMA_BASE_URL",
        "PY",
    ):
        env.pop(key, None)
    env["CFAP_PYTHON"] = REAL_PYTHON
    env["PATH"] = os.environ.get("PATH", "/usr/bin:/bin")
    env["HOME"] = os.environ.get("HOME", "/tmp")
    env.update(overrides)
    return env


def _write_fake_python(path: Path) -> None:
    path.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
REAL="${FAKE_REAL_PYTHON:?}"
if [[ "${1:-}" == "-" || "${1:-}" == "-c" ]]; then
    exec "$REAL" "$@"
fi
if [[ "${1:-}" == "-m" && "${2:-}" == "cfap.backup" ]]; then
    if [[ -n "${FAKE_ARGS_FILE:-}" ]]; then
        printf '%s\\n' "$@" >"$FAKE_ARGS_FILE"
    fi
    if [[ -n "${FAKE_MANIFEST_JSON:-}" ]]; then
        printf '%s\\n' "$FAKE_MANIFEST_JSON"
    fi
    exit "${FAKE_PYTHON_RC:-0}"
fi
exec "$REAL" "$@"
""",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _write_fake_pgrep(path: Path) -> None:
    path.write_text(
        """#!/usr/bin/env bash
for p in ${FAKE_PGREP_PIDS:-}; do
    printf '%s\\n' "$p"
done
exit 0
""",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _write_fake_docker_fail(path: Path) -> None:
    path.write_text("#!/usr/bin/env bash\nexit 1\n", encoding="utf-8")
    path.chmod(0o755)


def _write_fake_curl(path: Path) -> None:
    path.write_text(
        r"""#!/usr/bin/env bash
url="${@: -1}"
if [[ -n "${FAKE_CURL_ARGS_FILE:-}" ]]; then
    printf '%s\n' "${*//$'\n'/ }" >>"$FAKE_CURL_ARGS_FILE"
fi
mode="${FAKE_CURL_MODE:-bad}"
case "$url" in
    *://*//health)
        printf '%s\n%s' '{}' 404
        ;;
    *:8787/health)
        if [[ "$mode" == "good" ]]; then
            printf '%s\n%s' '{"status":"ok"}' 201
        else
            printf '%s\n%s' '{"ok": false, "error": "boom"}' 200
        fi
        ;;
    *:8095/health)
        if [[ "$mode" == "good" ]]; then
            printf '%s\n%s' '{"status":"healthy"}' 200
        else
            printf '%s\n%s' '{"status":"unhealthy",
 "detail": "bad \"quoted\" path"}' 200
        fi
        ;;
    *:11434/api/tags)
        printf '%s\n%s' '{"models":[{"name":"qwen3:4b"}]}' 200
        ;;
    *)
        printf '%s\n%s' '{}' 404
        ;;
esac
""",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _spawn_fake_dispatcher(base_dir: Path, *extra_args) -> subprocess.Popen:
    """启动一个 cmdline 为 `python -m cfap.dispatcher ...` 的假进程。"""
    pkg_dir = base_dir / f"fakedispatch_{uuid.uuid4().hex[:8]}"
    (pkg_dir / "cfap").mkdir(parents=True, exist_ok=True)
    (pkg_dir / "cfap" / "__init__.py").write_text("", encoding="utf-8")
    (pkg_dir / "cfap" / "dispatcher.py").write_text(
        "import time\ntime.sleep(60)\n", encoding="utf-8"
    )
    proc = subprocess.Popen(
        [REAL_PYTHON, "-m", "cfap.dispatcher", *extra_args],
        cwd=str(pkg_dir),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ, "PYTHONPATH": str(pkg_dir)},
    )
    deadline = time.time() + 3
    while time.time() < deadline:
        cmdline = Path(f"/proc/{proc.pid}/cmdline")
        if cmdline.exists():
            try:
                raw = cmdline.read_bytes().decode("utf-8", "replace")
            except OSError:
                raw = ""
            if "cfap.dispatcher" in raw:
                break
        time.sleep(0.02)
    return proc


def _stop_process(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def _manifest(components_status, status="ok"):
    return {
        "timestamp": "20990101_000000",
        "status": status,
        "components": {
            name: {"status": st} for name, st in components_status.items()
        },
    }


# ---------------------------------------------------------------------------
# observability：M-52 / M-62 / M-63 / M-64 / M-65
# ---------------------------------------------------------------------------


class ObservabilityOcrFixTests(unittest.TestCase):
    def tearDown(self):
        observability.reset_logging()

    def test_m52_repeat_configure_updates_handler_level(self):
        buffer = io.StringIO()
        observability.configure_logging(level="INFO", fmt="text", stream=buffer, force=True)
        # 幂等路径也必须更新 handler 级别，否则 DEBUG 会被旧 handler 过滤
        observability.configure_logging(level="DEBUG")
        observability.log_event(
            observability.get_logger("cfap.monitoring"),
            "debug_event",
            level=logging.DEBUG,
        )
        self.assertIn("debug_event", buffer.getvalue())

    def test_m62_force_reconfigure_closes_removed_handlers(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "cfap.log"
            observability.configure_logging(
                level="INFO", fmt="text", log_file=log_path, force=True
            )
            root = logging.getLogger("cfap")
            old_handlers = list(root.handlers)
            self.assertTrue(old_handlers)
            observability.configure_logging(
                level="INFO", fmt="text", stream=io.StringIO(), force=True
            )
            for handler in old_handlers:
                self.assertNotIn(handler, root.handlers)
            file_handlers = [h for h in old_handlers if hasattr(h, "stream")]
            self.assertTrue(file_handlers)
            self.assertTrue(all(h.stream is None for h in file_handlers))

    def test_m63_get_logger_service_is_scoped_per_call(self):
        buffer = io.StringIO()
        observability.configure_logging(level="INFO", fmt="json", stream=buffer, force=True)
        runtime_logger = observability.get_logger(
            "cfap.runtime_adapter", service=observability.SERVICE_RUNTIME
        )
        dispatcher_logger = observability.get_logger(
            "cfap.runtime_adapter", service=observability.SERVICE_DISPATCHER
        )
        observability.log_event(runtime_logger, "runtime_event")
        observability.log_event(dispatcher_logger, "dispatcher_event")
        payloads = [json.loads(line) for line in buffer.getvalue().splitlines() if line]
        self.assertEqual(
            [p["service"] for p in payloads], ["cfap-runtime", "cfap-dispatcher"]
        )
        # 默认 logger 不应被前一次调用永久改写
        default_logger = observability.get_logger("cfap.runtime_adapter")
        observability.log_event(default_logger, "default_event")
        payloads = [json.loads(line) for line in buffer.getvalue().splitlines() if line]
        self.assertEqual(payloads[-1]["service"], "cfap-runtime")

    def test_m64_text_formatter_prevents_log_forging(self):
        buffer = io.StringIO()
        observability.configure_logging(level="INFO", fmt="text", stream=buffer, force=True)
        observability.log_event(
            observability.get_logger("cfap.security"),
            "approval_decision",
            reason="ok\n2099-01-01 INFO cfap-security cfap.security forged",
        )
        output = buffer.getvalue()
        self.assertEqual(len(output.splitlines()), 1)
        self.assertIn("\\n", output)
        self.assertNotIn(
            "\n2099-01-01 INFO cfap-security cfap.security forged",
            output,
        )

    def test_m65_entry_points_configure_logging(self):
        with mock.patch.object(migrate, "configure_logging") as cfg, mock.patch.object(
            migrate, "migrate", return_value=[]
        ):
            self.assertEqual(migrate.main([]), 0)
            cfg.assert_called_once()

        healthy = {"all_ok": True, "services": {}, "ollama_ok": True}
        with mock.patch.object(monitoring, "configure_logging") as cfg, mock.patch.object(
            monitoring, "collect_health", return_value=healthy
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["health", "--no-ollama"]), 0)
            cfg.assert_called_once()

        with mock.patch.object(backup, "configure_logging") as cfg, mock.patch.object(
            backup, "run_backup", return_value={"status": "ok"}
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(backup.main(["backup"]), 0)
            cfg.assert_called_once()

        fake_adapter = mock.Mock()
        fake_adapter.health_check.return_value = True
        with mock.patch.object(dispatcher, "configure_logging") as cfg, mock.patch.object(
            dispatcher, "_build_adapter", return_value=fake_adapter
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(dispatcher.main(["--health-check"]), 0)
            cfg.assert_called_once()


# ---------------------------------------------------------------------------
# monitoring：M-53 / M-54 / M-55 / M-87 / M-88 / H-101
# ---------------------------------------------------------------------------


class MonitoringOcrFixTests(CfapDBTestCase):
    def test_m53_recent_failure_total_uses_real_counts(self):
        task = self.create_task()
        execution = self.executions.create_execution(task.id)
        for i in range(25):
            self.conn.execute(
                "INSERT INTO execution_events (execution_id, runtime_event_id, event_type, received_at) "
                "VALUES (%s, %s, 'session_error', now())",
                (execution.id, f"ocr-err-{i}-{uuid.uuid4().hex}"),
            )
        for _ in range(12):
            self.conn.execute(
                "INSERT INTO task_events (task_id, event_type, to_status, created_at) "
                "VALUES (%s, 'failed', 'failed', now())",
                (task.id,),
            )
        metrics = monitoring.collect_metrics(self.conn, environ={})
        self.assertEqual(metrics["failures"]["recent_events_24h"], 37)
        # 明细样本仍限制 10 条
        self.assertEqual(len(metrics["failures"]["recent_failed_events"]), 10)
        self.assertEqual(len(metrics["failures"]["recent_failed_task_events"]), 10)

    def test_m54_metrics_skips_health_and_all_probes_once(self):
        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring, "collect_health", side_effect=AssertionError("metrics 不应探测健康")
        ), mock.patch.object(
            monitoring, "_collect_metrics_with_conn", return_value=({"tasks": {}}, 0)
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["metrics"]), 0)

        calls = []

        def fake_collect_health(*args, **kwargs):
            calls.append(1)
            return {"all_ok": True, "services": {}, "ollama_ok": True}

        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring, "collect_health", side_effect=fake_collect_health
        ), mock.patch.dict(os.environ, {"CFAP_DATABASE_URL": ""}, clear=False):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["all"]), 0)
        self.assertEqual(len(calls), 1)

    def test_m55_metrics_and_alerts_db_failure_return_json_error(self):
        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring.db, "connect", side_effect=RuntimeError("db down")
        ):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = monitoring.main(["metrics"])
            self.assertNotEqual(rc, 0)
            payload = json.loads(out.getvalue())
            self.assertIn("error", payload)
            self.assertIn("数据库不可用", payload["error"])

        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring, "collect_health", return_value={"services": {}, "all_ok": True}
        ), mock.patch.object(
            monitoring.db, "connect", side_effect=RuntimeError("db down")
        ):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = monitoring.main(["alerts"])
            self.assertNotEqual(rc, 0)
            payload = json.loads(out.getvalue())
            self.assertIn("数据库不可用", payload["error"])

    def test_m87_health_exit_code_ignores_optional_ollama(self):
        health = {
            "all_ok": True,
            "all_services_ok": False,
            "ollama_ok": False,
            "services": {
                "postgres": {"ok": True},
                "openma": {"ok": True},
                "opensandbox": {"ok": True},
                "ollama": {"ok": False, "detail": "down"},
            },
        }
        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring, "collect_health", return_value=health
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["health"]), 0)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["health", "--no-ollama"]), 0)
        failed_health = dict(health, all_ok=False)
        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring, "collect_health", return_value=failed_health
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["health"]), 1)

    def test_m88_sandbox_requires_explicit_healthy_status(self):
        def make(payload, code=200):
            return monitoring._check_sandbox_http(
                "http://sandbox.test/health",
                timeout_s=1,
                http_get=lambda url, timeout: (code, payload),
            )

        self.assertTrue(make({"status": "healthy"})["ok"])
        self.assertTrue(make({"status": "ok"})["ok"])
        for payload in (None, {}, {"ready": False}, {"status": ""}, "plain") :
            self.assertFalse(make(payload)["ok"], payload)
        self.assertFalse(make(None, code=204)["ok"])
        self.assertFalse(make({"status": "unhealthy"})["ok"])

    def test_h101_optional_service_alert_is_warning_not_critical(self):
        alerts = monitoring.check_alerts(
            {},
            health={
                "services": {
                    "postgres": {"ok": False, "detail": "down"},
                    "openma": {"ok": False, "detail": "down"},
                    "opensandbox": {"ok": True},
                    "ollama": {"ok": False, "detail": "optional down"},
                }
            },
            environ={},
        )
        levels = {a["type"]: a["level"] for a in alerts}
        self.assertEqual(levels["service_unavailable:postgres"], "critical")
        self.assertEqual(levels["service_unavailable:openma"], "critical")
        self.assertEqual(levels["service_unavailable:ollama"], "warning")

        # alerts 命令只在 critical 告警时退出 1
        health = {
            "all_ok": True,
            "services": {"ollama": {"ok": False, "detail": "optional down"}},
        }
        with mock.patch.object(monitoring, "configure_logging"), mock.patch.object(
            monitoring, "collect_health", return_value=health
        ), mock.patch.object(
            monitoring, "_collect_metrics_with_conn", return_value=({}, 0)
        ):
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(monitoring.main(["alerts"]), 0)


# ---------------------------------------------------------------------------
# backup：M-57 / M-58 / M-68 / H-103 / H-104
# ---------------------------------------------------------------------------


class BackupOcrFixDBTests(CfapDBTestCase):
    def test_m57_artifact_copy_failure_is_aggregated(self):
        with tempfile.TemporaryDirectory(prefix="cfap_ocr_art_") as tmp:
            tmp_path = Path(tmp)
            artifact_file = tmp_path / "result.txt"
            artifact_file.write_text("CFAP result", encoding="utf-8")
            task = self.create_task()
            execution = self.executions.create_execution(task.id)
            self.conn.execute(
                "INSERT INTO artifacts (task_id, execution_id, artifact_type, name, storage_uri) "
                "VALUES (%s, %s, 'output', 'result.txt', %s)",
                (task.id, execution.id, artifact_file.as_uri()),
            )
            with mock.patch.object(
                backup.shutil, "copy2", side_effect=PermissionError("denied")
            ):
                result = backup.backup_artifacts(
                    tmp_path / "backups",
                    conn=self.conn,
                    timestamp_str="TS57",
                    environ={},
                )
        self.assertIn(result["status"], {"skipped", "partial"})
        self.assertEqual(result["copied"], [])
        reasons = [item["reason"] for item in result["skipped"]]
        self.assertTrue(any(r.startswith("copy_failed") for r in reasons), reasons)


class BackupOcrFixUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="cfap_ocr_restore_")
        self.root = Path(self.tmp.name)
        self.sql_file = self.root / "cfap_dump.sql"
        self.sql_file.write_text("-- dump\nSELECT 1;\n", encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def _existing_tables_runner(self, calls):
        def runner(args, input_text, timeout):
            last = args[-1] if args else ""
            calls.append(last)
            if last == "-":
                return 0, "", ""
            if "DROP DATABASE" in last:
                return 0, "", ""
            if "pg_database" in last:
                return 0, "1\n", ""
            if "information_schema.tables" in last:
                return 0, "14\n", ""
            if last.startswith("CREATE DATABASE"):
                return 0, "", ""
            if last.startswith("SELECT count(*)"):
                return 0, "5\n", ""
            return 0, "", ""

        return runner

    def test_m58_force_restore_of_prod_database_is_supported(self):
        calls = []
        result = backup.restore_postgres(
            self.sql_file,
            target_db="cfap",
            force=True,
            runner=self._existing_tables_runner(calls),
            environ={},
        )
        self.assertEqual(result["status"], "ok")
        self.assertTrue(any("DROP DATABASE" in sql for sql in calls))
        self.assertTrue(any("CREATE DATABASE" in sql for sql in calls))

    def test_m58_dry_run_preview_prod_without_force_allowed(self):
        result = backup.restore_postgres(
            self.sql_file,
            target_db="cfap",
            dry_run=True,
            environ={},
        )
        self.assertEqual(result["status"], "dry_run")
        self.assertTrue(result["requires_force"])

    def test_h104_protected_database_follows_cfap_pg_db_case_insensitive(self):
        env = {"CFAP_PG_DB": "cfap_prod"}
        for target in ("cfap_prod", "CFAP_PROD", "Cfap_Prod"):
            with self.assertRaises(backup.BackupError):
                backup.restore_postgres(self.sql_file, target_db=target, environ=env)
            with self.assertRaises(backup.BackupError):
                backup.drop_database(target, environ=env)

    def test_h103_probe_failure_does_not_look_like_zero_tables(self):
        calls = []

        def runner(args, input_text, timeout):
            last = args[-1] if args else ""
            calls.append(last)
            if "pg_database" in last:
                return 0, "1\n", ""
            if "information_schema.tables" in last:
                return 1, "", "permission denied for database target"
            raise AssertionError("探测失败后不应继续导入 / drop")

        result = backup.restore_postgres(
            self.sql_file,
            target_db="cfap_restore_fake",
            runner=runner,
            environ={},
        )
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["stage"], "inspect_target")
        self.assertIn("permission denied", result["error"])
        self.assertFalse(any(last == "-" for last in calls))

    def test_m68_partial_manifest_and_empty_components(self):
        with tempfile.TemporaryDirectory(prefix="cfap_ocr_manifest_") as tmp:
            with mock.patch.object(
                backup,
                "backup_artifacts",
                return_value={
                    "component": "artifacts",
                    "status": "partial",
                    "copied": [{"path": "x"}],
                    "skipped": [{"reason": "file_not_found"}],
                },
            ):
                manifest = backup.run_backup(
                    tmp,
                    components=["artifacts"],
                    timestamp_str="TS68",
                    environ={},
                )
            self.assertEqual(manifest["status"], "partial")
            self.assertEqual(manifest["partial_components"], ["artifacts"])
            self.assertTrue(Path(manifest["manifest_path"]).is_file())

        with tempfile.TemporaryDirectory(prefix="cfap_ocr_manifest_empty_") as tmp:
            with self.assertRaises(backup.BackupError):
                backup.run_backup(
                    tmp,
                    components=[],
                    timestamp_str="TS68E",
                    environ={},
                )


# ---------------------------------------------------------------------------
# deploy 脚本：静态护栏（H-60/61/99/100/102/105/107/108）
# ---------------------------------------------------------------------------


class DeployStaticGuardTests(unittest.TestCase):
    @staticmethod
    def _read(path: Path) -> str:
        return path.read_text(encoding="utf-8")

    def test_h108_pg18_volume_mount_path(self):
        start = self._read(SCRIPTS_DIR / "start.sh")
        compose = self._read(REPO_ROOT / "deploy" / "compose.yaml")
        self.assertNotIn("/var/lib/postgresql/data", start)
        self.assertNotIn("/var/lib/postgresql/data", compose)
        self.assertIn(":/var/lib/postgresql\"", start)
        self.assertIn("/var/lib/postgresql", compose)

    def test_h60_h100_h102_h99_h61_compose_docker_bootstrap(self):
        compose = self._read(REPO_ROOT / "deploy" / "compose.yaml")
        entrypoint = self._read(REPO_ROOT / "deploy" / "docker-entrypoint.sh")
        dockerfile = self._read(REPO_ROOT / "deploy" / "Dockerfile")
        requirements = self._read(REPO_ROOT / "deploy" / "requirements.txt")

        # H-100：镜像安装 psycopg + PYTHONPATH
        self.assertIn("psycopg", requirements)
        self.assertIn("pip install", dockerfile)
        self.assertIn("PYTHONPATH=/app", dockerfile)
        self.assertIn("dockerfile: deploy/Dockerfile", compose)

        # H-60：容器启动前先迁移
        self.assertIn("python -m cfap.migrate", entrypoint)
        self.assertLess(
            entrypoint.index("python -m cfap.migrate"),
            entrypoint.index("cfap.dispatcher"),
        )

        # H-102：显式传递 agent/env
        self.assertIn("--openma-agent", entrypoint)
        self.assertIn("--openma-env", entrypoint)

        # H-99 / M-61：容器内不使用宿主 127.0.0.1 变量
        self.assertNotIn("${CFAP_DATABASE_URL:-", compose)
        self.assertNotIn("${CFAP_OPENMA_URL:-", compose)
        self.assertIn("CFAP_DISPATCHER_DATABASE_URL", compose)
        self.assertIn("CFAP_OPENMA_CONTAINER_URL", compose)

    def test_h105_h107_start_restore_health_static_guards(self):
        restore = self._read(SCRIPTS_DIR / "restore.sh")
        health = self._read(SCRIPTS_DIR / "health.sh")
        start = self._read(SCRIPTS_DIR / "start.sh")

        # H-105：restore.sh 用解析后的 PG_DB 做生产库护栏
        self.assertIn("${target_db,,}", restore)
        self.assertIn("${PG_DB,,}", restore)
        # H-107：health.sh 不再用 substring 判定
        self.assertNotIn('"$body" == *"$expect"*', health)
        self.assertIn("body_matches", health)
        self.assertIn("--noproxy", health)
        # M-72/73/91/92/93
        self.assertIn("pg_isready -h 127.0.0.1", start)
        self.assertIn("flock", start)
        self.assertIn("urllib.parse.quote", start)
        self.assertIn('docker port "$PG_CONTAINER"', start)
        self.assertIn("io.cfap=1", start)


# ---------------------------------------------------------------------------
# common.sh：M-80 / M-81 / M-95 / H-109
# ---------------------------------------------------------------------------


class CommonScriptOcrFixTests(unittest.TestCase):
    def _bash(self, script: str, env=None):
        return subprocess.run(
            ["bash", "-c", script],
            capture_output=True,
            text=True,
            env=env or _clean_env(),
            cwd=str(REPO_ROOT),
            check=False,
        )

    def test_m80_load_env_parses_export_trims_warns_and_last_wins(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / ".env").write_text(
                "\n".join(
                    [
                        "export FOO=bar",
                        "CFAP_PG_PORT = 12345 ",
                        "BAD LINE",
                        "DUP=1",
                        "DUP=2",
                        "PRE_EXISTING=fromfile",
                        "CFAP_PG_DB=\"quoted_db\"",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            script = f"""
set -euo pipefail
source {SCRIPTS_DIR}/common.sh
DEPLOY_DIR={tmp_path}
unset FOO CFAP_PG_PORT DUP CFAP_PG_DB exportFOO
load_env 2>{tmp_path / "err"}
printf 'FOO=%s\\n' "$FOO"
printf 'PORT=[%s]\\n' "$CFAP_PG_PORT"
printf 'DUP=%s\\n' "$DUP"
printf 'DB=[%s]\\n' "$CFAP_PG_DB"
printf 'PRE=%s\\n' "$PRE_EXISTING"
printf 'EXP=%s\\n' "${{exportFOO:-unset}}"
"""
            proc = self._bash(
                script,
                _clean_env(
                    PRE_EXISTING="from-env",
                    PATH=f"{tmp_path}:" + os.environ.get("PATH", "/usr/bin:/bin"),
                ),
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            lines = dict(line.split("=", 1) for line in proc.stdout.splitlines())
            self.assertEqual(lines["FOO"], "bar")
            self.assertEqual(lines["PORT"], "[12345]")
            self.assertEqual(lines["DUP"], "2")
            self.assertEqual(lines["DB"], "[quoted_db]")
            self.assertEqual(lines["PRE"], "from-env")
            self.assertEqual(lines["EXP"], "unset")
            err = (tmp_path / "err").read_text(encoding="utf-8")
            self.assertIn("警告", err)

    def test_m95_common_honors_preconfigured_values(self):
        script = f"""
set -euo pipefail
source {SCRIPTS_DIR}/common.sh
printf 'PG_PORT=%s\\n' "$PG_PORT"
printf 'BACKUP_DIR=%s\\n' "$BACKUP_DIR"
printf 'LOG_DIR=%s\\n' "$LOG_DIR"
printf 'HEALTH_TIMEOUT=%s\\n' "$HEALTH_TIMEOUT"
"""
        proc = self._bash(
            script,
            _clean_env(
                PG_PORT="55999",
                BACKUP_DIR="/tmp/custom-backups",
                LOG_DIR="/tmp/custom-logs",
                HEALTH_TIMEOUT="9",
            ),
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        lines = dict(line.split("=", 1) for line in proc.stdout.splitlines())
        self.assertEqual(lines["PG_PORT"], "55999")
        self.assertEqual(lines["BACKUP_DIR"], "/tmp/custom-backups")
        self.assertEqual(lines["LOG_DIR"], "/tmp/custom-logs")
        self.assertEqual(lines["HEALTH_TIMEOUT"], "9")

    def test_h109_dispatcher_pid_rejects_zero_and_recycled_pid(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bin"
            bin_dir.mkdir()
            _write_fake_pgrep(bin_dir / "pgrep")
            pid_file = tmp_path / "dispatcher.pid"
            script = f"""
set -euo pipefail
source {SCRIPTS_DIR}/common.sh
if _pid_is_dispatcher 0; then echo BAD_ZERO; exit 1; fi
if _pid_is_dispatcher 1; then echo BAD_ONE; exit 1; fi
if _pid_is_dispatcher "$$"; then echo BAD_SELF; exit 1; fi
pid="$(dispatcher_pid || true)"
printf 'PID=[%s]\\n' "$pid"
"""
            for content in ("0\n", "  0  \n", "$$\n"):
                pid_file.write_text(content, encoding="utf-8")
                env = _clean_env(
                    PID_FILE=str(pid_file),
                    PATH=f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                    FAKE_PGREP_PIDS="",
                )
                proc = self._bash(script, env)
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertNotIn("BAD_", proc.stdout)
                self.assertIn("PID=[]", proc.stdout)

    def test_m81_list_dispatcher_pids_filters_once_and_verifies_cmdline(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bin"
            bin_dir.mkdir()
            _write_fake_pgrep(bin_dir / "pgrep")
            procs = []
            try:
                p1 = _spawn_fake_dispatcher(tmp_path)
                procs.append(p1)
                p2 = _spawn_fake_dispatcher(tmp_path)
                procs.append(p2)
                p_once = _spawn_fake_dispatcher(tmp_path, "--once")
                procs.append(p_once)
                p_health = _spawn_fake_dispatcher(tmp_path, "--health-check")
                procs.append(p_health)
                pid_file = tmp_path / "dispatcher.pid"
                pid_file.write_text(f"{p1.pid}\n", encoding="utf-8")
                script = f"""
set -euo pipefail
source {SCRIPTS_DIR}/common.sh
list_dispatcher_pids
"""
                env = _clean_env(
                    PID_FILE=str(pid_file),
                    PATH=f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                    FAKE_PGREP_PIDS=f"{p1.pid} {p2.pid} {p_once.pid} {p_health.pid}",
                )
                proc = self._bash(script, env)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                pids = {line for line in proc.stdout.splitlines() if line}
                self.assertEqual(pids, {str(p1.pid), str(p2.pid)})
            finally:
                for proc in procs:
                    _stop_process(proc)


# ---------------------------------------------------------------------------
# start/stop/status 行为测试：M-74/75/76/81/86/94/96/97/109
# ---------------------------------------------------------------------------


class StopScriptOcrFixTests(unittest.TestCase):
    def test_m96_stop_stops_all_dispatcher_instances(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bin"
            bin_dir.mkdir()
            _write_fake_pgrep(bin_dir / "pgrep")
            procs = []
            try:
                p1 = _spawn_fake_dispatcher(tmp_path)
                procs.append(p1)
                p2 = _spawn_fake_dispatcher(tmp_path)
                procs.append(p2)
                pid_file = tmp_path / "dispatcher.pid"
                pid_file.write_text(f"{p1.pid}\n", encoding="utf-8")
                env = _clean_env(
                    PID_FILE=str(pid_file),
                    PATH=f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                    FAKE_PGREP_PIDS=f"{p1.pid} {p2.pid}",
                    CFAP_STOP_TIMEOUT="2",
                )
                proc = subprocess.run(
                    ["bash", str(SCRIPTS_DIR / "stop.sh")],
                    capture_output=True,
                    text=True,
                    env=env,
                    check=False,
                    cwd=str(REPO_ROOT),
                    timeout=30,
                )
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertIn("发现 2 个 Dispatcher", proc.stderr)
                self.assertIn("Dispatcher 已停止", proc.stdout)
                for p in (p1, p2):
                    p.wait(timeout=5)
                    self.assertIsNotNone(p.poll())
                self.assertFalse(pid_file.exists())
            finally:
                for proc in procs:
                    _stop_process(proc)

    def test_h109_stop_with_zero_pid_file_does_not_signal_group(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bin_dir = tmp_path / "bin"
            bin_dir.mkdir()
            _write_fake_pgrep(bin_dir / "pgrep")
            pid_file = tmp_path / "dispatcher.pid"
            pid_file.write_text("0\n", encoding="utf-8")
            env = _clean_env(
                PID_FILE=str(pid_file),
                PATH=f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
                FAKE_PGREP_PIDS="",
                CFAP_STOP_TIMEOUT="1",
            )
            proc = subprocess.run(
                ["bash", str(SCRIPTS_DIR / "stop.sh")],
                capture_output=True,
                text=True,
                env=env,
                check=False,
                cwd=str(REPO_ROOT),
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertIn("Dispatcher 未运行", proc.stdout)
            self.assertNotIn("SIGTERM", proc.stdout)
            self.assertFalse(pid_file.exists())


# ---------------------------------------------------------------------------
# health.sh：M-69/70/71/89/90/H-107
# ---------------------------------------------------------------------------


class HealthScriptOcrFixTests(unittest.TestCase):
    def _run_health(self, tmp_path: Path, *, mode: str, openma_url: str):
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir()
        _write_fake_curl(bin_dir / "curl")
        _write_fake_docker_fail(bin_dir / "docker")
        args_file = tmp_path / "curl_args.txt"
        env = _clean_env(
            PATH=f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            FAKE_CURL_MODE=mode,
            FAKE_CURL_ARGS_FILE=str(args_file),
            CFAP_OPENMA_URL=openma_url,
            CFAP_SANDBOX_URL="http://127.0.0.1:8095",
            OLLAMA_BASE_URL="http://127.0.0.1:11434",
        )
        proc = subprocess.run(
            ["bash", str(SCRIPTS_DIR / "health.sh"), "--json", "--no-dispatcher"],
            capture_output=True,
            text=True,
            env=env,
            check=False,
            cwd=str(REPO_ROOT),
            timeout=30,
        )
        return proc, args_file

    def test_h107_status_field_checked_not_substring(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, args_file = self._run_health(
                Path(tmp), mode="bad", openma_url="http://127.0.0.1:8787"
            )
            self.assertNotEqual(proc.returncode, 0)
            payload = json.loads(proc.stdout)
            marks = {row["name"]: row["mark"] for row in payload["results"]}
            # {"ok": false} 不能被当成健康；unhealthy 也不能因包含 healthy 而通过
            self.assertEqual(marks["OpenMA"], "❌")
            self.assertEqual(marks["OpenSandbox"], "❌")
            self.assertEqual(marks["Ollama"], "✅")
            # JSON 整体可解析（detail 含引号/换行已正确转义/清洗）
            for row in payload["results"]:
                self.assertNotIn("\n", row["detail"])
            # M-70：所有 curl 调用都带 --noproxy
            lines = args_file.read_text(encoding="utf-8").splitlines()
            self.assertTrue(lines)
            for line in lines:
                self.assertIn("--noproxy", line)

    def test_m89_url_normalized_and_2xx_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc, _ = self._run_health(
                Path(tmp), mode="good", openma_url="http://127.0.0.1:8787/"
            )
            payload = json.loads(proc.stdout)
            marks = {row["name"]: row["mark"] for row in payload["results"]}
            self.assertEqual(marks["OpenMA"], "✅")
            self.assertEqual(marks["OpenSandbox"], "✅")
            self.assertEqual(marks["Ollama"], "✅")


# ---------------------------------------------------------------------------
# backup.sh：M-56/77/78/79
# ---------------------------------------------------------------------------


class BackupScriptOcrFixTests(unittest.TestCase):
    def _run_backup(self, tmp_path: Path, *, args=None, env_overrides=None, manifest=None):
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir(exist_ok=True)
        fake_python = bin_dir / "fake_python"
        _write_fake_python(fake_python)
        args_file = tmp_path / "backup_args.txt"
        if manifest is None:
            manifest = _manifest(
                {
                    "postgres": "ok",
                    "openma": "ok",
                    "config": "ok",
                    "artifacts": "ok",
                }
            )
        env = _clean_env(
            CFAP_PYTHON=str(fake_python),
            FAKE_REAL_PYTHON=REAL_PYTHON,
            FAKE_ARGS_FILE=str(args_file),
            FAKE_MANIFEST_JSON=json.dumps(manifest, ensure_ascii=False),
            LOG_DIR=str(tmp_path / "logs"),
            CFAP_BACKUP_DIR=str(tmp_path / "default_backups"),
        )
        if env_overrides:
            env.update(env_overrides)
        command = ["bash", str(SCRIPTS_DIR / "backup.sh"), *(args or [])]
        proc = subprocess.run(
            command,
            capture_output=True,
            text=True,
            env=env,
            check=False,
            cwd=str(REPO_ROOT),
            timeout=30,
        )
        return proc, args_file, manifest

    def test_m56_caller_backup_dir_not_overridden_and_pg_flags_forwarded(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            proc, args_file, _ = self._run_backup(
                tmp_path,
                env_overrides={
                    "CFAP_PG_CONTAINER": "my_pg",
                    "CFAP_PG_USER": "my_user",
                    "CFAP_PG_DB": "my_db",
                },
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            args = args_file.read_text(encoding="utf-8").splitlines()
            self.assertEqual(args[args.index("--pg-container") + 1], "my_pg")
            self.assertEqual(args[args.index("--pg-user") + 1], "my_user")
            self.assertEqual(args[args.index("--pg-db") + 1], "my_db")
            self.assertEqual(
                args[args.index("--backup-dir") + 1], str(tmp_path / "default_backups")
            )

            custom_dir = tmp_path / "custom_backups"
            proc, args_file, _ = self._run_backup(
                tmp_path,
                args=["--backup-dir", str(custom_dir), "--components", "postgres"],
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            args = args_file.read_text(encoding="utf-8").splitlines()
            self.assertEqual(args.count("--backup-dir"), 1)
            self.assertEqual(args[args.index("--backup-dir") + 1], str(custom_dir))

    def test_m77_m78_permissions_and_gitignore_for_repo_backup_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            backup_dir = Path(
                tempfile.mkdtemp(prefix=".cfap-ocr-backup-", dir=str(REPO_ROOT))
            )
            try:
                backup_dir.chmod(0o755)
                proc, _, _ = self._run_backup(
                    tmp_path, env_overrides={"CFAP_BACKUP_DIR": str(backup_dir)}
                )
                self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
                self.assertEqual(stat.S_IMODE(backup_dir.stat().st_mode), 0o700)
                gitignore = backup_dir / ".gitignore"
                self.assertTrue(gitignore.is_file())
                self.assertIn("*", gitignore.read_text(encoding="utf-8"))
            finally:
                shutil.rmtree(backup_dir, ignore_errors=True)

    def test_m79_manifest_tee_and_key_component_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            proc, _, manifest = self._run_backup(tmp_path)
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            log_files = list((tmp_path / "logs").glob("backup_manifest_*.json"))
            self.assertEqual(len(log_files), 1)
            recorded = json.loads(log_files[0].read_text(encoding="utf-8"))
            self.assertEqual(recorded["status"], "ok")
            self.assertEqual(recorded["timestamp"], manifest["timestamp"])

        # 关键分量 skipped：即使 Python 退出 0 也必须脚本失败
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            manifest = _manifest({"postgres": "skipped", "openma": "ok", "config": "ok"})
            proc, _, _ = self._run_backup(tmp_path, manifest=manifest)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("备份校验失败", proc.stderr)
            self.assertIn("postgres=skipped", proc.stderr)

        # partial 清单状态也必须失败
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            manifest = _manifest({"postgres": "ok", "openma": "ok"}, status="partial")
            proc, _, _ = self._run_backup(tmp_path, manifest=manifest)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("备份状态异常", proc.stderr)


# ---------------------------------------------------------------------------
# restore.sh：M-66/67/84/105/106
# ---------------------------------------------------------------------------


class RestoreScriptOcrFixTests(unittest.TestCase):
    def _run_restore(
        self,
        tmp_path: Path,
        args,
        *,
        env_overrides=None,
        cwd=None,
        fake_pgrep_pids="",
    ):
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir(exist_ok=True)
        fake_python = bin_dir / "fake_python"
        _write_fake_python(fake_python)
        _write_fake_pgrep(bin_dir / "pgrep")
        args_file = tmp_path / "restore_args.txt"
        if args_file.exists():
            args_file.unlink()
        env = _clean_env(
            CFAP_PYTHON=str(fake_python),
            FAKE_REAL_PYTHON=REAL_PYTHON,
            FAKE_ARGS_FILE=str(args_file),
            PATH=f"{bin_dir}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            FAKE_PGREP_PIDS=fake_pgrep_pids,
            PID_FILE=str(tmp_path / "dispatcher.pid"),
        )
        if env_overrides:
            env.update(env_overrides)
        proc = subprocess.run(
            ["bash", str(SCRIPTS_DIR / "restore.sh"), *args],
            capture_output=True,
            text=True,
            env=env,
            check=False,
            cwd=str(cwd or REPO_ROOT),
            stdin=subprocess.DEVNULL,
            timeout=30,
        )
        return proc, args_file

    def test_m66_relative_input_paths_absolutized_before_cd(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "dump.sql").write_text("SELECT 1;\n", encoding="utf-8")
            proc, args_file = self._run_restore(
                tmp_path,
                ["dump.sql", "--target-db", "cfap_restore_test"],
                cwd=tmp_path,
                env_overrides={
                    "CFAP_PG_CONTAINER": "pg_c",
                    "CFAP_PG_USER": "pg_u",
                    "CFAP_PG_DB": "cfap",
                },
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            args = args_file.read_text(encoding="utf-8").splitlines()
            self.assertEqual(args[args.index("restore-postgres") + 1], str(tmp_path / "dump.sql"))
            self.assertEqual(args[args.index("--pg-container") + 1], "pg_c")
            self.assertEqual(args[args.index("--pg-user") + 1], "pg_u")
            self.assertIn("--dry-run", args)
            self.assertIn("恢复计划", proc.stdout)

    def test_m67_m84_ambiguous_or_conflicting_flags_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "dump.sql").write_text("SELECT 1;\n", encoding="utf-8")
            cases = [
                [
                    "dump.sql",
                    "--target-db",
                    "x",
                    "--openma-target",
                    str(tmp_path / "y.db"),
                ],
                ["dump.sql", "--target-db", "x", "--force"],
                ["dump.sql", "--target-db", "x", "--execute", "--dry-run"],
                ["dump.sql", "--target-db", "x", "--dry-run", "--execute"],
            ]
            for case in cases:
                proc, args_file = self._run_restore(tmp_path, case, cwd=tmp_path)
                self.assertEqual(proc.returncode, 2, (case, proc.stdout, proc.stderr))
                self.assertFalse(args_file.exists(), case)

    def test_h105_prod_guard_uses_resolved_pg_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "dump.sql").write_text("SELECT 1;\n", encoding="utf-8")
            for target in ("cfap_prod", "CFAP_PROD"):
                proc, args_file = self._run_restore(
                    tmp_path,
                    ["dump.sql", "--target-db", target, "--execute"],
                    cwd=tmp_path,
                    env_overrides={"CFAP_PG_DB": "cfap_prod"},
                )
                self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
                self.assertIn("拒绝覆盖生产库", proc.stderr)
                self.assertFalse(args_file.exists())

            # dry-run 预览生产库允许且不要求 --force
            proc, args_file = self._run_restore(
                tmp_path,
                ["dump.sql", "--target-db", "cfap_prod"],
                cwd=tmp_path,
                env_overrides={"CFAP_PG_DB": "cfap_prod"},
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertTrue(args_file.exists())
            self.assertIn("注意: 目标是当前生产库", proc.stderr)

    def test_h106_dispatcher_interlock_and_force_confirmation(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            (tmp_path / "dump.sql").write_text("SELECT 1;\n", encoding="utf-8")
            proc_fake = _spawn_fake_dispatcher(tmp_path)
            try:
                proc, args_file = self._run_restore(
                    tmp_path,
                    ["dump.sql", "--target-db", "cfap_restore_test", "--execute"],
                    cwd=tmp_path,
                    fake_pgrep_pids=str(proc_fake.pid),
                )
                self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
                self.assertIn("Dispatcher 正在运行", proc.stderr)
                self.assertFalse(args_file.exists())
            finally:
                _stop_process(proc_fake)

            # 非交互 --execute --force 无确认必须拒绝
            proc, args_file = self._run_restore(
                tmp_path,
                ["dump.sql", "--target-db", "cfap_restore_test", "--execute", "--force"],
                cwd=tmp_path,
            )
            self.assertEqual(proc.returncode, 2, proc.stdout + proc.stderr)
            self.assertIn("CFAP_RESTORE_CONFIRM=YES", proc.stderr)
            self.assertFalse(args_file.exists())

            # 显式确认后放行
            proc, args_file = self._run_restore(
                tmp_path,
                ["dump.sql", "--target-db", "cfap_restore_test", "--execute", "--force"],
                cwd=tmp_path,
                env_overrides={"CFAP_RESTORE_CONFIRM": "YES"},
            )
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            args = args_file.read_text(encoding="utf-8").splitlines()
            self.assertIn("--force", args)
            self.assertNotIn("--dry-run", args)
            self.assertIn("恢复计划", proc.stdout)


if __name__ == "__main__":
    unittest.main()
