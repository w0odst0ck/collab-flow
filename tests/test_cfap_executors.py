"""P3 执行器管理测试（CFAP-05 §6.4/§6.5）。"""

from __future__ import annotations

import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.errors import NotFoundError, ValidationError
from cfap.repo import executors as executors_repo
from cfap.repo import tasks as tasks_repo


class ExecutorRegistryTests(CfapDBTestCase):
    def _register(self, executor_type="stub", **overrides):
        name = overrides.pop("name", f"cfap-exec-{uuid.uuid4().hex[:8]}")
        params = {"runtime_type": None, "config": {}}
        params.update(overrides)
        return executors_repo.register_executor(
            self.conn, name, executor_type, **params
        )

    def test_register_supported_types(self):
        expected_runtime = {
            "openma_agent": "openma",
            "ollama_local": "ollama",
            "stub": "stub",
            "script": "script",
        }
        for executor_type, runtime_type in expected_runtime.items():
            with self.subTest(executor_type=executor_type):
                executor = self._register(executor_type, config={"owner": executor_type})
                self.assertEqual(executor.executor_type, executor_type)
                self.assertEqual(executor.runtime_type, runtime_type)
                self.assertTrue(executor.enabled)
                self.assertEqual(executor.config["version"], 1)
                self.assertEqual(executor.config["history"], [])
                self.assertEqual(executor.config["audit_log"], [])
                fetched = executors_repo.get_executor(self.conn, executor.id)
                self.assertEqual(fetched.id, executor.id)
                self.assertIn(
                    executor.id,
                    [e.id for e in executors_repo.list_executors(self.conn)],
                )
                self.assertIn(
                    executor.id,
                    [
                        e.id
                        for e in executors_repo.list_executors(
                            self.conn, enabled_only=True, executor_type=executor_type
                        )
                    ],
                )

    def test_register_reasonix_rejected(self):
        for bad in ("reasonix", "Reasonix", "REASONIX"):
            with self.subTest(bad=bad):
                name = f"cfap-reasonix-{uuid.uuid4().hex[:8]}"
                with self.assertRaises(ValidationError) as ctx:
                    executors_repo.register_executor(self.conn, name, bad)
                self.assertIn("reasonix", str(ctx.exception).lower())
                self.assertIsNone(executors_repo.get_executor_by_name(self.conn, name))

    def test_register_unknown_type_rejected(self):
        with self.assertRaises(ValidationError):
            executors_repo.register_executor(
                self.conn, f"cfap-unknown-{uuid.uuid4().hex[:8]}", "mystery"
            )
        with self.assertRaises(ValidationError):
            executors_repo.register_executor(
                self.conn, f"cfap-empty-{uuid.uuid4().hex[:8]}", ""
            )

    def test_register_is_idempotent_by_name(self):
        name = f"cfap-exec-idem-{uuid.uuid4().hex[:8]}"
        first = executors_repo.register_executor(
            self.conn, name, "stub", max_concurrency=2
        )
        second = executors_repo.register_executor(
            self.conn, name, "stub", max_concurrency=2
        )
        self.assertEqual(first.id, second.id)
        self.assertEqual(second.config["version"], 1)

        updated = executors_repo.register_executor(
            self.conn, name, "stub", max_concurrency=4
        )
        self.assertEqual(updated.id, first.id)
        self.assertEqual(updated.max_concurrency, 4)
        self.assertEqual(updated.config["version"], 2)

    def test_update_executor_config_version_and_audit(self):
        executor = self._register(
            "ollama_local", config={"endpoint": "http://127.0.0.1:11434", "model": "qwen"}
        )
        updated = executors_repo.update_executor_config(
            self.conn,
            executor.id,
            {"model": "qwen2.5-coder", "timeout": 45},
            actor="tester",
            reason="switch model",
        )
        self.assertEqual(updated.config["version"], 2)
        self.assertEqual(updated.config["model"], "qwen2.5-coder")
        self.assertEqual(updated.config["timeout"], 45)
        self.assertEqual(len(updated.config["history"]), 1)
        self.assertEqual(updated.config["history"][-1]["version"], 2)
        audit = updated.config["audit_log"]
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[-1]["event"], "config_updated")
        self.assertEqual(audit[-1]["actor"], "tester")
        self.assertEqual(audit[-1]["reason"], "switch model")
        self.assertEqual(audit[-1]["version"], 2)
        self.assertEqual(audit[-1]["patch"]["timeout"], 45)

        updated2 = executors_repo.update_executor_config(
            self.conn, executor.id, {"max_concurrency": 3}
        )
        self.assertEqual(updated2.config["version"], 3)
        self.assertEqual(updated2.max_concurrency, 3)
        self.assertEqual(len(updated2.config["audit_log"]), 2)

    def test_enabled_disable_toggle_and_audit(self):
        executor = self._register("stub")
        disabled = executors_repo.set_executor_enabled(
            self.conn, executor.id, False, actor="ops", reason="maintenance"
        )
        self.assertFalse(disabled.enabled)
        audit = disabled.config["audit_log"]
        self.assertEqual(audit[-1]["event"], "disabled")
        self.assertEqual(audit[-1]["action"], "disable")
        self.assertFalse(audit[-1]["enabled"])
        self.assertEqual(audit[-1]["actor"], "ops")
        self.assertEqual(audit[-1]["reason"], "maintenance")
        # 开关不污染配置版本
        self.assertEqual(disabled.config["version"], 1)

        health = executors_repo.check_executor(self.conn, executor.id)
        self.assertFalse(health["healthy"])
        self.assertFalse(health["available"])
        self.assertEqual(health["reason"], "executor_disabled")

        enabled = executors_repo.set_executor_enabled(
            self.conn, executor.id, True, actor="ops"
        )
        self.assertTrue(enabled.enabled)
        audit = enabled.config["audit_log"]
        self.assertEqual(audit[-1]["event"], "enabled")
        self.assertEqual(audit[-1]["action"], "enable")
        self.assertTrue(executors_repo.check_executor(self.conn, executor.id)["healthy"])

    def test_executor_config_is_independent(self):
        first = self._register("stub", config={"tag": "a"})
        second = self._register("script", config={"tag": "b"})
        executors_repo.update_executor_config(
            self.conn, first.id, {"tag": "a2", "extra": True}
        )
        first_after = executors_repo.get_executor(self.conn, first.id)
        second_after = executors_repo.get_executor(self.conn, second.id)
        self.assertEqual(first_after.config["tag"], "a2")
        self.assertTrue(first_after.config["extra"])
        self.assertEqual(first_after.config["version"], 2)
        self.assertEqual(second_after.config["tag"], "b")
        self.assertEqual(second_after.config["version"], 1)

    def test_fault_detection_from_config_markers(self):
        healthy_executor = self._register("stub")
        result = executors_repo.check_executor(self.conn, healthy_executor.id)
        self.assertTrue(result["healthy"])
        self.assertTrue(result["available"])

        unhealthy_by_config = self._register(
            "stub", config={"health": {"healthy": False, "reason": "probe failed"}}
        )
        result = executors_repo.check_executor(self.conn, unhealthy_by_config.id)
        self.assertFalse(result["healthy"])
        self.assertIn("probe failed", result["reason"])

        unhealthy_by_status = self._register("stub", config={"status": "failed"})
        self.assertFalse(
            executors_repo.check_executor(self.conn, unhealthy_by_status.id)["healthy"]
        )

        marked = executors_repo.set_executor_health(
            self.conn, healthy_executor.id, False, reason="timeout", actor="ops"
        )
        self.assertFalse(marked["healthy"])
        self.assertEqual(marked["previous_healthy"], True)
        self.assertFalse(
            executors_repo.check_executor(self.conn, healthy_executor.id)["healthy"]
        )
        refreshed = executors_repo.get_executor(self.conn, healthy_executor.id)
        self.assertEqual(refreshed.config["audit_log"][-1]["event"], "health_changed")

        executors_repo.set_executor_health(self.conn, healthy_executor.id, True)
        self.assertTrue(
            executors_repo.check_executor(self.conn, healthy_executor.id)["healthy"]
        )

    def test_disabled_fixture_executor_detected(self):
        result = executors_repo.check_executor(self.conn, self.disabled_executor_id)
        self.assertFalse(result["healthy"])
        self.assertFalse(result["enabled"])
        self.assertEqual(result["reason"], "executor_disabled")

    def test_update_and_check_missing_executor(self):
        missing = uuid.uuid4()
        self.assertIsNone(executors_repo.get_executor(self.conn, missing))
        with self.assertRaises(NotFoundError):
            executors_repo.update_executor_config(self.conn, missing, {"x": 1})
        with self.assertRaises(NotFoundError):
            executors_repo.set_executor_enabled(self.conn, missing, True)
        with self.assertRaises(NotFoundError):
            executors_repo.check_executor(self.conn, missing)
        with self.assertRaises(ValidationError):
            executors_repo.update_executor_config(
                self.conn, self.executor_id, {"max_concurrency": 0}
            )
        # 与既有 tasks_repo 的配置实体查询兼容
        self.assertEqual(
            tasks_repo.get_executor(self.conn, self.executor_id).id, self.executor_id
        )


if __name__ == "__main__":
    unittest.main()
