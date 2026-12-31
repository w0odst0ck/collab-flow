"""P3 模型路由 / 模型注册测试（CFAP-03 §7、CFAP-05 §6.2/§6.3）。"""

from __future__ import annotations

import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.errors import NotFoundError, ValidationError
from cfap.model_router import (
    DEFAULT_PRICING_VERSION,
    STRATEGY_CAPABILITY,
    STRATEGY_DEFAULT,
    STRATEGY_FALLBACK,
    STRATEGY_USER_SPECIFIED,
    ModelRouter,
)
from cfap.repo import events as events_repo
from cfap.repo import models as models_repo
from cfap.repo import tasks as tasks_repo
from cfap.runtime_adapter import StubRuntimeAdapter

ROUTE_RESULT_KEYS = {
    "model_id",
    "provider",
    "model_name",
    "strategy",
    "pricing_version",
    "estimated_cost",
    "reason",
}


class ModelRegistryTests(CfapDBTestCase):
    def _register(self, **overrides):
        name = overrides.pop("name", f"cfap-model-{uuid.uuid4().hex[:8]}")
        params = {
            "provider": "ollama",
            "model_name": "qwen2.5-coder",
            "endpoint": "http://127.0.0.1:11434",
            "context_limit": 8192,
            "input_price": "0.5",
            "output_price": "1.5",
            "currency": "USD",
            "config": {"capabilities": ["coding"]},
        }
        params.update(overrides)
        return models_repo.register_model(self.conn, name, **params)

    def test_register_model_defaults_and_query(self):
        model = self._register(name=f"reg-{uuid.uuid4().hex[:8]}")
        self.assertIsNotNone(model.id)
        self.assertTrue(model.enabled)
        self.assertEqual(model.context_limit, 8192)
        self.assertEqual(model.config["version"], 1)
        self.assertEqual(model.config["capabilities"], ["coding"])
        self.assertEqual(model.config["history"], [])

        fetched = models_repo.get_model(self.conn, model.id)
        self.assertEqual(fetched.id, model.id)
        by_name = models_repo.get_model_by_name(self.conn, model.name)
        self.assertEqual(by_name.id, model.id)
        self.assertIn(model.id, [m.id for m in models_repo.list_models(self.conn)])
        self.assertIn(
            model.id, [m.id for m in models_repo.list_models(self.conn, enabled_only=True)]
        )

    def test_register_model_is_idempotent_by_name(self):
        name = f"idem-{uuid.uuid4().hex[:8]}"
        first = self._register(name=name)
        second = self._register(name=name)
        self.assertEqual(first.id, second.id)
        self.assertEqual(second.config["version"], 1)  # 无变化不递增版本

        updated = self._register(
            name=name, config={"capabilities": ["coding", "reasoning"]}
        )
        self.assertEqual(updated.id, first.id)
        self.assertEqual(updated.config["version"], 2)
        self.assertEqual(updated.config["capabilities"], ["coding", "reasoning"])

    def test_update_model_config_increments_version_and_history(self):
        model = self._register()
        updated = models_repo.update_model_config(
            self.conn,
            model.id,
            {"capabilities": ["coding", "reasoning"], "is_default": True},
            actor="tester",
            reason="add capabilities",
        )
        self.assertEqual(updated.config["version"], 2)
        self.assertEqual(updated.config["capabilities"], ["coding", "reasoning"])
        self.assertTrue(updated.config["is_default"])
        history = updated.config["history"]
        self.assertEqual(len(history), 1)
        self.assertEqual(history[-1]["version"], 2)
        self.assertEqual(history[-1]["actor"], "tester")
        self.assertEqual(history[-1]["reason"], "add capabilities")

        updated2 = models_repo.update_model_config(
            self.conn, model.id, {"context_limit": 16384}
        )
        self.assertEqual(updated2.config["version"], 3)
        self.assertEqual(updated2.context_limit, 16384)
        self.assertEqual(len(updated2.config["history"]), 2)

    def test_disable_enable_model(self):
        model = self._register()
        disabled = models_repo.disable_model(self.conn, model.id)
        self.assertFalse(disabled.enabled)
        self.assertNotIn(
            model.id, [m.id for m in models_repo.list_models(self.conn, enabled_only=True)]
        )
        enabled = models_repo.enable_model(self.conn, model.id)
        self.assertTrue(enabled.enabled)
        with self.assertRaises(NotFoundError):
            models_repo.disable_model(self.conn, uuid.uuid4())

    def test_set_model_health_and_health_check(self):
        model = self._register()
        result = models_repo.set_model_health(
            self.conn, model.id, False, reason="timeout", source="test"
        )
        self.assertFalse(result["healthy"])
        self.assertEqual(result["reason"], "timeout")
        refreshed = models_repo.get_model(self.conn, model.id)
        self.assertEqual(refreshed.config["health"]["healthy"], False)
        self.assertEqual(len(refreshed.config["health_history"]), 1)

        router = ModelRouter(self.conn)
        health = router.health_check(model.id)
        self.assertTrue(health["exists"])
        self.assertFalse(health["healthy"])
        self.assertEqual(health["source"], "config")
        # adapter 探测优先
        adapter_health = router.health_check(
            model.id, adapter=StubRuntimeAdapter(healthy=True)
        )
        self.assertTrue(adapter_health["healthy"])
        self.assertEqual(adapter_health["source"], "adapter")
        self.assertFalse(
            router.health_check(model.id, adapter=StubRuntimeAdapter(healthy=False))[
                "healthy"
            ]
        )
        missing = router.health_check(uuid.uuid4())
        self.assertFalse(missing["exists"])
        self.assertFalse(missing["healthy"])

    def test_get_model_config_and_validate_model(self):
        model = self._register()
        router = ModelRouter(self.conn)
        cfg = router.get_model_config(model.id)
        self.assertEqual(cfg["id"], str(model.id))
        self.assertEqual(cfg["name"], model.name)
        self.assertEqual(cfg["provider"], "ollama")
        self.assertEqual(cfg["capabilities"], ["coding"])
        self.assertEqual(cfg["pricing_version"], DEFAULT_PRICING_VERSION)
        self.assertEqual(cfg["version"], 1)
        self.assertTrue(router.validate_model(model.id))
        self.assertFalse(router.validate_model(self.disabled_model_id))
        self.assertFalse(router.validate_model(uuid.uuid4()))
        self.assertFalse(router.validate_model("not-a-uuid"))
        with self.assertRaises(NotFoundError):
            router.get_model_config(uuid.uuid4())


class ModelRouterSelectionTests(CfapDBTestCase):
    def setUp(self):
        super().setUp()
        self.router = ModelRouter(self.conn)

    def _register(self, **overrides):
        name = overrides.pop("name", f"route-model-{uuid.uuid4().hex[:8]}")
        params = {
            "provider": "test-provider",
            "model_name": "route-model",
            "context_limit": 4096,
            "input_price": "0.01",
            "output_price": "0.02",
            "currency": "USD",
            "config": {},
        }
        params.update(overrides)
        return models_repo.register_model(self.conn, name, **params)

    def _events(self, task):
        return [
            e
            for e in events_repo.list_task_events(self.conn, task.id)
            if e.event_type == "model_switched"
        ]

    def _disable_all_models(self, *, keep=()):
        keep_ids = set(keep)
        for model in models_repo.list_models(self.conn, enabled_only=True):
            if model.id not in keep_ids:
                models_repo.disable_model(self.conn, model.id)

    def test_user_specified_model_priority_and_result_fields(self):
        model = self._register(config={"capabilities": ["coding"]})
        task = self.create_task(
            model_id=self.model_id, execution_config={"model_id": str(model.id)}
        )
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(model.id))
        self.assertEqual(result["strategy"], STRATEGY_USER_SPECIFIED)
        self.assertEqual(set(result.keys()), ROUTE_RESULT_KEYS)
        self.assertEqual(result["provider"], "test-provider")
        self.assertEqual(result["model_name"], "route-model")
        self.assertEqual(result["pricing_version"], DEFAULT_PRICING_VERSION)
        self.assertIsInstance(result["reason"], str)
        self.assertIsInstance(result["estimated_cost"], str)

    def test_task_model_id_used_when_no_execution_config(self):
        model = self._register()
        task = self.create_task(model_id=model.id)
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(model.id))
        self.assertEqual(result["strategy"], STRATEGY_USER_SPECIFIED)
        self.assertEqual(self._events(task), [])

    def test_disabled_specified_model_falls_back_and_writes_event(self):
        fallback = self._register(config={"is_default": True})
        task = self.create_task(model_id=self.model_id)
        models_repo.disable_model(self.conn, self.model_id)

        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(fallback.id))
        self.assertEqual(result["strategy"], STRATEGY_FALLBACK)

        events = self._events(task)
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual(event.actor, "model_router")
        data = event.event_data
        self.assertEqual(data["from_model_id"], str(self.model_id))
        self.assertEqual(data["to_model_id"], str(fallback.id))
        self.assertEqual(data["actor"], "model_router")
        self.assertIn("reason", data)
        self.assertIn("strategy", data)

    def test_disabled_specified_model_without_fallback_raises(self):
        task = self.create_task(model_id=self.model_id)
        self._disable_all_models()
        with self.assertRaises(ValidationError):
            self.router.select_model(task)

    def test_capability_match_by_task_type(self):
        coding = self._register(config={"capabilities": ["coding"]})
        reasoning = self._register(config={"capabilities": ["reasoning"]})
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_no_model_id,
            task_type="coding",
            execution_config={},
        )
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(coding.id))
        self.assertEqual(result["strategy"], STRATEGY_CAPABILITY)
        self.assertNotEqual(result["model_id"], str(reasoning.id))

    def test_default_model_via_is_default_flag(self):
        default_model = self._register(config={"is_default": True})
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_no_model_id,
            task_type="general",
            execution_config={},
        )
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(default_model.id))
        self.assertEqual(result["strategy"], STRATEGY_DEFAULT)

    def test_default_model_via_agent_default_model_id(self):
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_id,
            task_type="general",
            execution_config={},
        )
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(self.model_id))
        self.assertEqual(result["strategy"], STRATEGY_DEFAULT)

    def test_unhealthy_model_is_skipped_for_available_model(self):
        alternative = self._register(config={"is_default": True})
        models_repo.set_model_health(self.conn, self.model_id, False, reason="down")
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_id,
            task_type="general",
            execution_config={},
        )
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(alternative.id))
        events = self._events(task)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].event_data["to_model_id"], str(alternative.id))

    def test_all_models_unavailable_raises(self):
        self._disable_all_models()
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_no_model_id,
            task_type="general",
            execution_config={},
        )
        with self.assertRaises(ValidationError):
            self.router.select_model(task)

    def test_unhealthy_is_also_unavailable(self):
        self._disable_all_models()
        models_repo.enable_model(self.conn, self.model_id)
        models_repo.set_model_health(self.conn, self.model_id, False, reason="down")
        task = self.create_task(
            model_id=None,
            agent_id=self.agent_no_model_id,
            task_type="general",
            execution_config={},
        )
        with self.assertRaises(ValidationError):
            self.router.select_model(task)

    def test_specified_missing_model_falls_back_or_raises(self):
        alternative = self._register(config={"capabilities": ["coding"]})
        task = self.create_task(model_id=self.model_id)
        task.model_id = uuid.uuid4()  # 直接构造不存在的指定模型
        result = self.router.select_model(task)
        self.assertEqual(result["model_id"], str(alternative.id))
        self.assertEqual(result["strategy"], STRATEGY_FALLBACK)

    def test_estimate_cost_returns_dict(self):
        model = self._register(input_price="1", output_price="2", context_limit=100)
        task = self.create_task(
            model_id=model.id,
            metadata={"estimated_input_tokens": 1000, "estimated_output_tokens": 500},
        )
        estimate = self.router.estimate_cost(task, model.id)
        self.assertIsInstance(estimate, dict)
        self.assertEqual(estimate["model_id"], str(model.id))
        self.assertEqual(estimate["input_tokens"], 1000)
        self.assertEqual(estimate["output_tokens"], 500)
        self.assertAlmostEqual(float(estimate["estimated_cost"]), 2.0, places=6)
        self.assertTrue(estimate["exceeds_context_limit"])
        self.assertEqual(estimate["currency"], "USD")

        # 没有 metadata 时按文本长度粗估，不抛异常
        task2 = self.create_task(model_id=model.id, metadata={})
        estimate2 = self.router.estimate_cost(task2, model.id)
        self.assertGreater(estimate2["input_tokens"], 0)
        self.assertIn("estimated_cost", estimate2)
        with self.assertRaises(NotFoundError):
            self.router.estimate_cost(task, uuid.uuid4())

    def test_fallback_model_returns_candidate_or_none(self):
        alternative = self._register()
        self._disable_all_models(keep={self.model_id, alternative.id})
        candidate = self.router.fallback_model(self.disabled_model_id, "disabled")
        self.assertIn(candidate, {str(self.model_id), str(alternative.id)})
        self.assertNotEqual(candidate, str(self.disabled_model_id))
        # 停用 alternative 后，只剩当前模型自身可用 → 没有其它候选返回 None
        models_repo.disable_model(self.conn, alternative.id)
        self.assertIsNone(self.router.fallback_model(self.model_id, "error"))

    def test_fallback_model_writes_event_when_task_given(self):
        alternative = self._register()
        self._disable_all_models(keep={self.model_id, alternative.id})
        task = self.create_task(model_id=self.model_id)
        candidate = self.router.fallback_model(
            self.model_id, "runtime error", task=task
        )
        self.assertEqual(candidate, str(alternative.id))
        events = self._events(task)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].event_data["from_model_id"], str(self.model_id))
        self.assertEqual(events[0].event_data["to_model_id"], str(alternative.id))


class DispatcherModelRouterIntegrationTests(CfapDBTestCase):
    def _dispatcher(self, adapter):
        return Dispatcher(
            self.conn,
            adapter=adapter,
            owner_id=f"dispatcher-model-{uuid.uuid4().hex[:6]}",
            config=DispatcherConfig(
                poll_interval_s=0.0,
                max_concurrency=10,
                max_concurrency_per_agent=10,
                max_concurrency_per_model=10,
                lease_ttl_ms=60_000,
            ),
        )

    def test_dispatcher_routes_and_persists_model_on_execution(self):
        coding = models_repo.register_model(
            self.conn,
            f"dispatch-coding-{uuid.uuid4().hex[:8]}",
            provider="ollama",
            model_name="qwen-coder",
            config={"capabilities": ["coding"]},
        )
        task = self.create_queued_task(
            model_id=None,
            agent_id=self.agent_no_model_id,
            task_type="coding",
            execution_config={},
        )
        dispatcher = self._dispatcher(StubRuntimeAdapter(pending_forever=True))
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.started)

        executions = self.executions.list_executions(task.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].model_id, coding.id)
        self.assertEqual(
            executions[0].input_snapshot["model_router"]["model_id"], str(coding.id)
        )
        refreshed = tasks_repo.get(self.conn, task.id)
        self.assertEqual(refreshed.model_id, coding.id)
        switched = [
            e
            for e in events_repo.list_task_events(self.conn, task.id)
            if e.event_type == "model_switched"
        ]
        self.assertEqual(len(switched), 1)
        self.assertEqual(switched[0].event_data["to_model_id"], str(coding.id))

    def test_dispatcher_routing_failure_goes_existing_failure_path(self):
        # 没有任何可用模型：任务应走既有失败路径，不创建 Execution
        for model in models_repo.list_models(self.conn, enabled_only=True):
            models_repo.disable_model(self.conn, model.id)
        task = self.create_queued_task(
            model_id=None,
            agent_id=self.agent_no_model_id,
            max_retries=0,
            execution_config={},
        )
        dispatcher = self._dispatcher(StubRuntimeAdapter(pending_forever=True))
        result = dispatcher.dispatch_once()
        self.assertIn(task.id, result.failed)
        self.assertEqual(self.executions.list_executions(task.id), [])
        refreshed = tasks_repo.get(self.conn, task.id)
        self.assertEqual(refreshed.status, "failed")
        events = events_repo.list_task_events(self.conn, task.id)
        failed = [e for e in events if e.event_type == "execution_failed"]
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0].event_data["error_code"], "EXECUTION_CREATE_FAILED")
        self.assertIn("模型", failed[0].event_data["error_message"])


if __name__ == "__main__":
    unittest.main()
