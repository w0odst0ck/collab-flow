"""P5 监控 / 日志 / 告警测试（CFAP-05 §8.3）。

覆盖：
- cfap.observability：统一日志配置（text/json）、service/event 字段、脱敏、
  log_api_request / log_security_event（不依赖外部网络与推送）
- cfap.monitoring：collect_health（注入 http_get，不联网）、collect_metrics、
  check_alerts（积压/失败率/成本/磁盘/租约/事件/故障/服务不可用）、collect_all、
  resolve_thresholds、JSON 可序列化。
"""

from __future__ import annotations

import io
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap import monitoring, observability


class ObservabilityTests(unittest.TestCase):
    def tearDown(self):
        observability.reset_logging()

    def test_configure_logging_json_fields_and_redaction(self):
        buffer = io.StringIO()
        observability.configure_logging(
            level="DEBUG", fmt="json", stream=buffer, force=True
        )
        logger = observability.get_logger("cfap.dispatcher")
        observability.log_event(
            logger,
            "execution_submitted",
            task_id="task-1",
            execution_id="exec-1",
            api_key="secret-key",
            lease_token="token-123",
            input_tokens=42,
        )
        lines = [line for line in buffer.getvalue().splitlines() if line.strip()]
        self.assertEqual(len(lines), 1)
        payload = json.loads(lines[0])
        self.assertEqual(payload["service"], "cfap-dispatcher")
        self.assertEqual(payload["event"], "execution_submitted")
        self.assertEqual(payload["task_id"], "task-1")
        self.assertEqual(payload["execution_id"], "exec-1")
        self.assertEqual(payload["api_key"], "***")
        self.assertEqual(payload["lease_token"], "***")
        # tokens 计数不是敏感信息，不应被脱敏
        self.assertEqual(payload["input_tokens"], 42)
        self.assertEqual(payload["message"], "execution_submitted")

    def test_configure_logging_text_format_contains_service_and_event(self):
        buffer = io.StringIO()
        observability.configure_logging(
            level="INFO", fmt="text", stream=buffer, force=True
        )
        logger = observability.get_logger("cfap.event_worker")
        observability.log_event(logger, "event_processed", task_id="t-1", status="ok")
        output = buffer.getvalue()
        self.assertIn("INFO", output)
        self.assertIn("cfap-event-worker", output)
        self.assertIn("event_processed", output)
        self.assertIn("task_id=t-1", output)

    def test_redact_masks_password_dsn_and_bearer(self):
        redacted = observability.redact(
            {
                "password": "p",
                "nested": {"api_key": "k", "safe": "v"},
                "dsn": "postgresql://user:secretpass@127.0.0.1:55440/cfap",
                "auth": "Bearer abc.def",
                "output_tokens": 7,
            }
        )
        self.assertEqual(redacted["password"], "***")
        self.assertEqual(redacted["nested"]["api_key"], "***")
        self.assertEqual(redacted["nested"]["safe"], "v")
        self.assertNotIn("secretpass", redacted["dsn"])
        self.assertIn("***", redacted["dsn"])
        self.assertNotIn("abc.def", redacted["auth"])
        self.assertEqual(redacted["output_tokens"], 7)

    def test_service_for_logger_mapping(self):
        self.assertEqual(observability.service_for_logger("cfap.dispatcher"), "cfap-dispatcher")
        self.assertEqual(observability.service_for_logger("cfap.openma_adapter"), "cfap-runtime")
        self.assertEqual(observability.service_for_logger("cfap.event_worker"), "cfap-event-worker")
        self.assertEqual(observability.service_for_logger("cfap.model_router"), "cfap-model")
        self.assertEqual(observability.service_for_logger("cfap.cost_manager"), "cfap-cost")
        self.assertEqual(observability.service_for_logger("cfap.security"), "cfap-security")
        self.assertEqual(observability.service_for_logger("unknown"), "cfap")

    def test_api_and_security_log_helpers(self):
        buffer = io.StringIO()
        observability.configure_logging(
            level="DEBUG", fmt="json", stream=buffer, force=True
        )
        observability.log_api_request(
            method="POST",
            path="/v1/tasks",
            status_code=201,
            duration_ms=12.5,
            request_id="req-1",
            authorization="Bearer secret",
        )
        observability.log_security_event(
            "approval_decision",
            actor="reviewer",
            task_id="task-1",
            status="rejected",
            reason="no",
        )
        lines = buffer.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        api_payload = json.loads(lines[0])
        self.assertEqual(api_payload["service"], "cfap-api")
        self.assertEqual(api_payload["event"], "api_request")
        self.assertEqual(api_payload["status_code"], 201)
        self.assertEqual(api_payload["authorization"], "***")
        security_payload = json.loads(lines[1])
        self.assertEqual(security_payload["service"], "cfap-security")
        self.assertEqual(security_payload["event"], "approval_decision")
        self.assertEqual(security_payload["status"], "rejected")
        self.assertEqual(security_payload["level"], "WARNING")

    def test_configure_logging_with_file(self):
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "nested" / "cfap.log"
            observability.configure_logging(
                level="INFO", fmt="text", log_file=log_path, force=True
            )
            observability.log_event(
                observability.get_logger("cfap.cost_manager"), "cost_recorded", amount="0.1"
            )
            content = log_path.read_text(encoding="utf-8")
            self.assertIn("cfap-cost", content)
            self.assertIn("cost_recorded", content)


def _fake_http_get(statuses: dict | None = None, fail_hosts: set | None = None):
    statuses = statuses or {}
    fail_hosts = fail_hosts or set()

    def http_get(url, timeout):
        for host in fail_hosts:
            if host in url:
                raise RuntimeError(f"connection refused: {url}")
        if "8787" in url:
            return 200, {"status": "ok"}
        if "8095" in url:
            return 200, statuses.get("sandbox", {"status": "healthy"})
        if "11434" in url:
            return 200, {"models": [{"name": "qwen3:4b"}]}
        return 404, {"error": "not found"}

    return http_get


class MonitoringHealthTests(CfapDBTestCase):
    def test_collect_health_all_ok_with_injected_http(self):
        health = monitoring.collect_health(
            self.conn, http_get=_fake_http_get(), environ={}
        )
        self.assertTrue(health["all_ok"])
        self.assertTrue(health["required_ok"])
        self.assertTrue(health["ollama_ok"])
        self.assertTrue(health["all_services_ok"])
        self.assertTrue(health["services"]["postgres"]["ok"])
        self.assertEqual(health["services"]["openma"]["ok"], True)
        self.assertEqual(health["services"]["opensandbox"]["ok"], True)
        self.assertEqual(health["services"]["ollama"]["ok"], True)
        self.assertEqual(health["required"], ["postgres", "openma", "opensandbox"])

    def test_collect_health_detects_unavailable_services(self):
        health = monitoring.collect_health(
            self.conn,
            http_get=_fake_http_get(fail_hosts={"8095", "11434"}),
            environ={},
        )
        self.assertFalse(health["all_ok"])
        self.assertFalse(health["services"]["opensandbox"]["ok"])
        self.assertFalse(health["services"]["ollama"]["ok"])
        self.assertTrue(health["services"]["postgres"]["ok"])
        self.assertTrue(health["services"]["openma"]["ok"])
        alerts = monitoring.check_alerts({}, health=health, environ={})
        alert_types = {alert["type"] for alert in alerts}
        self.assertIn("service_unavailable:opensandbox", alert_types)
        self.assertIn("service_unavailable:ollama", alert_types)

    def test_collect_health_with_adapter_health_check(self):
        class FakeAdapter:
            base_url = "http://fake-openma"

            def health_check(self):
                return True

        health = monitoring.collect_health(
            self.conn,
            openma_adapter=FakeAdapter(),
            http_get=_fake_http_get(),
            environ={},
        )
        self.assertTrue(health["services"]["openma"]["ok"])
        self.assertIn("adapter.health_check()=True", health["services"]["openma"]["detail"])
        self.assertTrue(health["all_ok"])

    def test_check_postgres_ok_and_failure(self):
        ok = monitoring.check_postgres(self.conn)
        self.assertTrue(ok["ok"])
        bad = monitoring.check_postgres(dsn="postgresql://invalid:invalid@127.0.0.1:1/nope")
        self.assertFalse(bad["ok"])
        self.assertIn("detail", bad)


class MonitoringMetricsTests(CfapDBTestCase):
    def test_collect_metrics_shape_and_serializable(self):
        queued = self.create_queued_task()
        running = self.create_running_task()
        metrics = monitoring.collect_metrics(
            self.conn, environ={}, now=None
        )
        # JSON 可序列化
        json.dumps(metrics)
        self.assertIn("generated_at", metrics)
        self.assertEqual(metrics["tasks"]["queued"], 1)
        self.assertEqual(metrics["tasks"]["running"], 1)
        self.assertIn("by_status", metrics["tasks"])
        self.assertIn("failure_rate", metrics["tasks"])
        self.assertIn("by_status", metrics["executions"])
        self.assertIn("unprocessed", metrics["events"])
        self.assertIn("active", metrics["leases"])
        self.assertIn("stale", metrics["leases"])
        self.assertIn("pending", metrics["approvals"])
        self.assertIn("today", metrics["cost"])
        self.assertIn("week", metrics["cost"])
        self.assertIn("data_dir", metrics["disk"])
        self.assertIn("backup_dir", metrics["disk"])
        self.assertIn("failed_tasks", metrics["failures"])
        self.assertIn("recent_failed_events", metrics["failures"])
        self.assertIn("recent_events_24h", metrics["failures"])
        # 任务/执行 fixture 确实存在
        self.assertTrue(queued.id)
        self.assertTrue(running.id)

    def test_collect_metrics_disk_usage(self):
        metrics = monitoring.collect_metrics(self.conn, environ={})
        for key in ("data_dir", "backup_dir"):
            usage = metrics["disk"][key]
            self.assertIn("percent_used", usage)
            self.assertGreaterEqual(usage["percent_used"], 0.0)
            self.assertLessEqual(usage["percent_used"], 100.0)
            self.assertIn("total_bytes", usage)

    def test_check_alerts_none_for_healthy_metrics(self):
        metrics = monitoring.collect_metrics(self.conn, environ={})
        health = monitoring.collect_health(
            self.conn, http_get=_fake_http_get(), environ={}
        )
        alerts = monitoring.check_alerts(metrics, health=health, environ={})
        self.assertEqual(alerts, [])

    def test_check_alerts_all_thresholds(self):
        alerts = monitoring.check_alerts(
            {
                "tasks": {"queued": 50, "failure_rate": 0.5, "failed": 3},
                "executions": {"failure_rate": 0.4},
                "events": {"unprocessed": 500},
                "leases": {"stale": 3, "active": 5},
                "cost": {"today": {"amount": "1234.56", "currency": "USD"}},
                "disk": {
                    "data_dir": {"percent_used": 99.0, "path": "/data"},
                    "backup_dir": {"percent_used": 10.0, "path": "/backups"},
                },
                "failures": {"recent_events_24h": 2, "failed_tasks": 3},
            },
            health={
                "services": {
                    "postgres": {"ok": True},
                    "openma": {"ok": False, "detail": "down"},
                }
            },
            environ={},
        )
        types = {alert["type"] for alert in alerts}
        self.assertIn("task_backlog_high", types)
        self.assertIn("task_failure_rate_high", types)
        self.assertIn("execution_failure_rate_high", types)
        self.assertIn("daily_cost_exceeded", types)
        self.assertIn("disk_usage_high:data_dir", types)
        self.assertNotIn("disk_usage_high:backup_dir", types)
        self.assertIn("stale_leases", types)
        self.assertIn("unprocessed_events_high", types)
        self.assertIn("recent_failures", types)
        self.assertIn("service_unavailable:openma", types)
        for alert in alerts:
            self.assertIn("level", alert)
            self.assertIn("message", alert)
        json.dumps(alerts)

    def test_check_alerts_custom_thresholds_and_env(self):
        base = {
            "tasks": {"queued": 3, "failure_rate": 0.01, "failed": 0},
            "executions": {"failure_rate": 0.0},
            "events": {"unprocessed": 0},
            "leases": {"stale": 0},
            "cost": {"today": {"amount": "5"}},
            "disk": {"data_dir": {"percent_used": 50.0}},
            "failures": {"recent_events_24h": 0},
        }
        self.assertEqual(
            monitoring.check_alerts(base, thresholds={"backlog": 10}, environ={}), []
        )
        alerts = monitoring.check_alerts(base, thresholds={"backlog": 1}, environ={})
        self.assertEqual([a["type"] for a in alerts], ["task_backlog_high"])
        env_alerts = monitoring.check_alerts(
            base, environ={"CFAP_ALERT_DAILY_COST_THRESHOLD": "4"}
        )
        self.assertEqual([a["type"] for a in env_alerts], ["daily_cost_exceeded"])

    def test_resolve_thresholds_defaults_and_invalid_env(self):
        resolved = monitoring.resolve_thresholds({}, environ={})
        self.assertEqual(resolved["backlog"], 10)
        self.assertEqual(resolved["failure_rate"], 0.2)
        resolved = monitoring.resolve_thresholds(
            {"cost": 12}, environ={"CFAP_ALERT_BACKLOG_THRESHOLD": "3"}
        )
        self.assertEqual(resolved["backlog"], 3)
        self.assertEqual(resolved["daily_cost"], 12)
        # 非法值忽略并保留默认
        resolved = monitoring.resolve_thresholds(
            {}, environ={"CFAP_ALERT_BACKLOG_THRESHOLD": "not-a-number"}
        )
        self.assertEqual(resolved["backlog"], 10)

    def test_collect_all_with_conn(self):
        result = monitoring.collect_all(
            self.conn, http_get=_fake_http_get(), environ={}
        )
        self.assertIn("health", result)
        self.assertIn("metrics", result)
        self.assertIn("alerts", result)
        self.assertTrue(result["health"]["all_ok"])
        json.dumps(result)


if __name__ == "__main__":
    unittest.main()
