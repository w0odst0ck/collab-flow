"""CFAP P3 OCR 修复回归测试（H-25 + M-13..M-24）。"""

from __future__ import annotations

import os
import sys
import threading
import unittest
import uuid
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase, test_dsn

from cfap import db as db_module
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.model_router import (
    DEFAULT_PRICING_UNIT,
    STRATEGY_USER_SPECIFIED,
    ModelRouter,
)
from cfap.repo import events as events_repo
from cfap.repo import executors as executors_repo
from cfap.repo import models as models_repo
from cfap.runtime_adapter import StubRuntimeAdapter


class P3OcrFixTests(CfapDBTestCase):
    # ------------------------------------------------------------------ 辅助
    def _register_model(self, name=None, **overrides):
        name = name or f"ocr-model-{uuid.uuid4().hex[:8]}"
        params = {
            "provider": "ollama",
            "model_name": "ocr-model",
            "input_price": "0.01",
            "output_price": "0.02",
            "currency": "USD",
            "config": {},
        }
        params.update(overrides)
        return models_repo.register_model(self.conn, name, **params)

    def _register_executor(self, name=None, executor_type="stub", **overrides):
        name = name or f"ocr-exec-{uuid.uuid4().hex[:8]}"
        params = {"config": {}}
        params.update(overrides)
        return executors_repo.register_executor(
            self.conn, name, executor_type, **params
        )

    def _dispatcher(self, **overrides):
        defaults = {
            "poll_interval_s": 0.0,
            "max_concurrency": 10,
            "max_concurrency_per_agent": 10,
            "max_concurrency_per_model": 10,
            "lease_ttl_ms": 60_000,
        }
        defaults.update(overrides)
        return Dispatcher(
            self.conn,
            adapter=StubRuntimeAdapter(pending_forever=True),
            owner_id=f"ocr-dispatch-{uuid.uuid4().hex[:6]}",
            config=DispatcherConfig(**defaults),
        )

    # ------------------------------------------------------------------ H-25
    def test_h25_runtime_type_default_only_filled_on_insert(self):
        name = f"h25-{uuid.uuid4().hex[:8]}"
        created = executors_repo.register_executor(
            self.conn, name, "ollama_local", runtime_type="ollama-v2"
        )
        self.assertEqual(created.runtime_type, "ollama-v2")
        self.assertEqual(created.config["version"], 1)

        # 省略 runtime_type 重注册已有 executor：不得被默认值 ollama 覆盖
        merged = executors_repo.register_executor(self.conn, name, "ollama_local")
        self.assertEqual(merged.id, created.id)
        self.assertEqual(merged.runtime_type, "ollama-v2")
        self.assertEqual(merged.config["version"], 1)
        self.assertEqual(merged.config["audit_log"], [])
        self.assertEqual(merged.config["history"], [])

        # insert 路径仍按类型填默认 runtime_type
        fresh = executors_repo.register_executor(
            self.conn, f"h25-fresh-{uuid.uuid4().hex[:8]}", "ollama_local"
        )
        self.assertEqual(fresh.runtime_type, "ollama")

    # ------------------------------------------------------------------ M-13
    def test_m13_reserved_config_keys_filtered_on_update_and_merge(self):
        name = f"m13-{uuid.uuid4().hex[:8]}"
        executor = self._register_executor(name, "stub", config={"model": "a"})
        executor = executors_repo.update_executor_config(
            self.conn, executor.id, {"model": "b"}
        )
        self.assertEqual(executor.config["version"], 2)
        self.assertEqual(len(executor.config["audit_log"]), 1)
        self.assertEqual(len(executor.config["history"]), 1)

        updated = executors_repo.update_executor_config(
            self.conn,
            executor.id,
            {
                "audit_log": [],
                "history": [],
                "version": 999,
                "model": "c",
            },
        )
        self.assertEqual(updated.config["model"], "c")
        self.assertEqual(updated.config["version"], 3)
        self.assertEqual(len(updated.config["history"]), 2)
        self.assertEqual(len(updated.config["audit_log"]), 2)

        # 只传保留键：不覆盖审计/历史，也不无意义地 bump 版本
        before_version = updated.config["version"]
        before_audit = len(updated.config["audit_log"])
        noop = executors_repo.update_executor_config(
            self.conn, executor.id, {"audit_log": [], "history": [], "version": 1}
        )
        self.assertEqual(noop.config["version"], before_version)
        self.assertEqual(len(noop.config["audit_log"]), before_audit)

        # register_executor 的 merge 路径同样跳过保留键
        merged = executors_repo.register_executor(
            self.conn, name, "stub", config={"audit_log": [], "model": "d"}
        )
        self.assertEqual(merged.config["model"], "d")
        self.assertEqual(len(merged.config["audit_log"]), 3)

    # ------------------------------------------------------------------ M-14
    def test_m14_name_is_stripped_before_store_and_lookup(self):
        base = f"m14-{uuid.uuid4().hex[:8]}"
        created = executors_repo.register_executor(
            self.conn, f"  {base}  ", "stub"
        )
        self.assertEqual(created.name, base)
        self.assertEqual(
            executors_repo.get_executor_by_name(self.conn, f" {base} ").id,
            created.id,
        )
        again = executors_repo.register_executor(
            self.conn, base, "stub", max_concurrency=2
        )
        self.assertEqual(again.id, created.id)
        self.assertEqual(again.max_concurrency, 2)
        count = self.conn.execute(
            "SELECT COUNT(*) AS c FROM executors WHERE name = %s", (base,)
        ).fetchone()["c"]
        self.assertEqual(count, 1)

        # models name 同样规范化，近似重复名不再造出两行
        model_base = f"m14-model-{uuid.uuid4().hex[:8]}"
        model = models_repo.register_model(
            self.conn, f" {model_base} ", provider="p"
        )
        self.assertEqual(model.name, model_base)
        self.assertEqual(
            models_repo.get_model_by_name(self.conn, model_base).id, model.id
        )
        model_again = models_repo.register_model(self.conn, model_base, provider="p")
        self.assertEqual(model_again.id, model.id)
        model_count = self.conn.execute(
            "SELECT COUNT(*) AS c FROM models WHERE name = %s", (model_base,)
        ).fetchone()["c"]
        self.assertEqual(model_count, 1)

    # ------------------------------------------------------------------ M-15
    def test_m15_capabilities_explicit_normalization(self):
        model_str = self._register_model(config={"capabilities": "coding"})
        self.assertEqual(model_str.config["capabilities"], ["coding"])

        model_num = self._register_model(config={"capabilities": 123})
        self.assertEqual(model_num.config["capabilities"], [])

        model_none = self._register_model(config={"capabilities": None})
        self.assertEqual(model_none.config["capabilities"], [])

        model_missing = self._register_model(config={})
        self.assertEqual(model_missing.config["capabilities"], [])

        model_list = self._register_model(
            config={"capabilities": ["coding", "reasoning"]}
        )
        self.assertEqual(model_list.config["capabilities"], ["coding", "reasoning"])

        # update_model_config 写入的非 list 也规范化；等价 patch 不再误判为变更
        updated = models_repo.update_model_config(
            self.conn, model_str.id, {"capabilities": "reasoning"}
        )
        self.assertEqual(updated.config["capabilities"], ["reasoning"])
        self.assertEqual(updated.config["version"], 2)
        same = models_repo.update_model_config(
            self.conn, model_str.id, {"capabilities": "reasoning"}
        )
        self.assertEqual(same.config["version"], 2)

    # ------------------------------------------------------------------ M-16
    def test_m16_unchanged_config_patch_is_noop(self):
        model = self._register_model(
            config={"capabilities": ["coding"], "is_default": True}
        )
        same = models_repo.update_model_config(
            self.conn,
            model.id,
            {"capabilities": ["coding"], "is_default": True},
        )
        self.assertEqual(same.id, model.id)
        self.assertEqual(same.config["version"], 1)
        self.assertEqual(same.config["history"], [])

    # ------------------------------------------------------------------ M-17
    def test_m17_model_name_lookup_order_and_advisory_lock(self):
        name = f"m17-{uuid.uuid4().hex[:8]}"
        id1 = self.conn.execute(
            "INSERT INTO models (name) VALUES (%s) RETURNING id", (name,)
        ).fetchone()["id"]
        id2 = self.conn.execute(
            "INSERT INTO models (name) VALUES (%s) RETURNING id", (name,)
        ).fetchone()["id"]
        self.assertEqual(
            models_repo.get_model_by_name(self.conn, name).id, min(id1, id2)
        )

        lock_name = f"m17-lock-{uuid.uuid4().hex[:8]}"
        with mock.patch.object(
            models_repo,
            "advisory_xact_lock",
            wraps=models_repo.advisory_xact_lock,
        ) as lock:
            models_repo.register_model(self.conn, lock_name, provider="p")
        lock.assert_called_once()
        self.assertEqual(lock.call_args.args[1], "cfap:models:name")
        self.assertEqual(lock.call_args.args[2], lock_name)

    def test_m17_concurrent_register_model_is_serialized(self):
        name = f"m17-race-{uuid.uuid4().hex[:8]}"
        results = {}
        errors = []
        acquired = threading.Event()
        release = threading.Event()
        started = threading.Event()

        def first():
            conn = db_module.connect(test_dsn())
            try:
                conn.execute("BEGIN")
                model = models_repo.register_model(conn, name, provider="first")
                results["first"] = model.id
                acquired.set()
                release.wait(5.0)
                conn.commit()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
                conn.rollback()
            finally:
                conn.close()

        def second():
            conn = db_module.connect(test_dsn())
            try:
                acquired.wait(5.0)
                started.set()
                model = models_repo.register_model(conn, name, provider="second")
                results["second"] = model.id
                conn.commit()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
                conn.rollback()
            finally:
                conn.close()

        t1 = threading.Thread(target=first, daemon=True)
        t2 = threading.Thread(target=second, daemon=True)
        try:
            t1.start()
            t2.start()
            self.assertTrue(started.wait(5.0))
            # 无 advisory lock 时 t2 会在 t1 提交前插入重复行并立即结束
            t2.join(timeout=0.4)
        finally:
            release.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        count_conn = db_module.connect(test_dsn())
        try:
            row_count = count_conn.execute(
                "SELECT COUNT(*) AS c FROM models WHERE name = %s", (name,)
            ).fetchone()["c"]
        finally:
            count_conn.close()
        cleanup = db_module.connect(test_dsn())
        try:
            cleanup.execute("DELETE FROM models WHERE name = %s", (name,))
            cleanup.commit()
        finally:
            cleanup.close()

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        self.assertEqual(str(results["first"]), str(results["second"]))
        self.assertEqual(row_count, 1)

    # ------------------------------------------------------------------ M-18
    def test_m18_blank_exec_config_model_falls_back_to_task_model(self):
        for blank in ("", "   "):
            with self.subTest(blank=blank):
                model = self._register_model()
                task = self.create_task(
                    model_id=model.id,
                    execution_config={"model_id": blank},
                )
                result = ModelRouter(self.conn).select_model(task)
                self.assertEqual(result["model_id"], str(model.id))
                self.assertEqual(result["strategy"], STRATEGY_USER_SPECIFIED)
                switched = [
                    e
                    for e in events_repo.list_task_events(self.conn, task.id)
                    if e.event_type == "model_switched"
                ]
                self.assertEqual(switched, [])

    # ------------------------------------------------------------------ M-19
    def test_m19_per_model_counter_updated_after_routing(self):
        disabled_default = models_repo.register_model(
            self.conn,
            f"m19-disabled-{uuid.uuid4().hex[:8]}",
            provider="p",
            enabled=False,
        )
        healthy = models_repo.register_model(
            self.conn,
            f"m19-healthy-{uuid.uuid4().hex[:8]}",
            provider="p",
            config={"is_default": True, "capabilities": ["coding"]},
        )
        agent_disabled_default = self._insert_agent(
            f"m19-agent-a-{uuid.uuid4().hex[:8]}", disabled_default.id, enabled=True
        )
        agent_healthy = self._insert_agent(
            f"m19-agent-b-{uuid.uuid4().hex[:8]}", healthy.id, enabled=True
        )
        task_routed = self.create_queued_task(
            priority=10,
            model_id=None,
            agent_id=agent_disabled_default,
            execution_config={},
            task_type="coding",
        )
        task_second = self.create_queued_task(
            priority=5,
            model_id=None,
            agent_id=agent_healthy,
            execution_config={},
            task_type="coding",
        )
        dispatcher = self._dispatcher(
            max_concurrency=10,
            max_concurrency_per_agent=10,
            max_concurrency_per_model=1,
        )
        result = dispatcher.dispatch_once()

        self.assertEqual(result.claimed, [task_routed.id])
        self.assertEqual(self.tasks.get_task(task_second.id).status, "queued")
        executions = self.executions.list_executions(task_routed.id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(executions[0].model_id, healthy.id)

    # ------------------------------------------------------------------ M-20
    def test_m20_executor_config_only_change_lists_changed_keys(self):
        name = f"m20-{uuid.uuid4().hex[:8]}"
        created = self._register_executor(name, "stub", config={"model": "a"})
        updated = self._register_executor(name, "stub", config={"model": "b"})
        self.assertEqual(updated.id, created.id)
        self.assertEqual(updated.config["version"], 2)
        self.assertEqual(updated.config["history"][-1]["changed_fields"], ["model"])
        self.assertEqual(updated.config["audit_log"][-1]["changed_fields"], ["model"])

    # ------------------------------------------------------------------ M-21
    def test_m21_executor_name_lookup_order_locks_and_for_update(self):
        name = f"m21-{uuid.uuid4().hex[:8]}"
        id1 = self.conn.execute(
            "INSERT INTO executors (name, executor_type) VALUES (%s, 'stub') "
            "RETURNING id",
            (name,),
        ).fetchone()["id"]
        id2 = self.conn.execute(
            "INSERT INTO executors (name, executor_type) VALUES (%s, 'stub') "
            "RETURNING id",
            (name,),
        ).fetchone()["id"]
        self.assertEqual(
            executors_repo.get_executor_by_name(self.conn, name).id, min(id1, id2)
        )

        lock_name = f"m21-lock-{uuid.uuid4().hex[:8]}"
        with mock.patch.object(
            executors_repo,
            "advisory_xact_lock",
            wraps=executors_repo.advisory_xact_lock,
        ) as lock:
            executors_repo.register_executor(self.conn, lock_name, "stub")
        lock.assert_called_once()
        self.assertEqual(lock.call_args.args[1], "cfap:executors:name")
        self.assertEqual(lock.call_args.args[2], lock_name)

        executor = self._register_executor(f"m21-fu-{uuid.uuid4().hex[:8]}", "stub")
        with mock.patch.object(
            executors_repo,
            "_get_executor_for_update",
            wraps=executors_repo._get_executor_for_update,
        ) as for_update:
            executors_repo.update_executor_config(
                self.conn, executor.id, {"model": "x"}
            )
            executors_repo.set_executor_enabled(self.conn, executor.id, False)
            executors_repo.set_executor_health(
                self.conn, executor.id, False, reason="probe"
            )
        self.assertEqual(for_update.call_count, 3)

    def test_m21_concurrent_register_executor_is_serialized(self):
        name = f"m21-race-{uuid.uuid4().hex[:8]}"
        results = {}
        errors = []
        acquired = threading.Event()
        release = threading.Event()
        started = threading.Event()

        def first():
            conn = db_module.connect(test_dsn())
            try:
                conn.execute("BEGIN")
                executor = executors_repo.register_executor(
                    conn, name, "stub", config={"tag": "first"}
                )
                results["first"] = executor.id
                acquired.set()
                release.wait(5.0)
                conn.commit()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
                conn.rollback()
            finally:
                conn.close()

        def second():
            conn = db_module.connect(test_dsn())
            try:
                acquired.wait(5.0)
                started.set()
                executor = executors_repo.register_executor(
                    conn, name, "stub", config={"tag": "second"}
                )
                results["second"] = executor.id
                conn.commit()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)
                conn.rollback()
            finally:
                conn.close()

        t1 = threading.Thread(target=first, daemon=True)
        t2 = threading.Thread(target=second, daemon=True)
        try:
            t1.start()
            t2.start()
            self.assertTrue(started.wait(5.0))
            t2.join(timeout=0.4)
        finally:
            release.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        count_conn = db_module.connect(test_dsn())
        try:
            row_count = count_conn.execute(
                "SELECT COUNT(*) AS c FROM executors WHERE name = %s", (name,)
            ).fetchone()["c"]
        finally:
            count_conn.close()
        cleanup = db_module.connect(test_dsn())
        try:
            cleanup.execute("DELETE FROM executors WHERE name = %s", (name,))
            cleanup.commit()
        finally:
            cleanup.close()

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        self.assertEqual(str(results["first"]), str(results["second"]))
        self.assertEqual(row_count, 1)

    # ------------------------------------------------------------------ M-22
    def test_m22_set_model_health_locks_row_and_merges_config(self):
        model = self._register_model(
            config={"capabilities": ["coding"], "keep": "v1"}
        )
        with mock.patch.object(
            models_repo,
            "_get_model_for_update",
            wraps=models_repo._get_model_for_update,
        ) as for_update:
            models_repo.set_model_health(
                self.conn, model.id, False, reason="down", source="test"
            )
        for_update.assert_called_once()

        models_repo.update_model_config(self.conn, model.id, {"extra": "kept"})
        models_repo.set_model_health(self.conn, model.id, True)
        refreshed = models_repo.get_model(self.conn, model.id)
        self.assertEqual(len(refreshed.config["health_history"]), 2)
        self.assertEqual(refreshed.config["keep"], "v1")
        self.assertEqual(refreshed.config["extra"], "kept")
        self.assertTrue(refreshed.config["health"]["healthy"])

    # ------------------------------------------------------------------ M-23
    def test_m23_effective_model_id_precedence_and_invalid_fallback(self):
        model_a = self._register_model()
        model_b = self._register_model()
        dispatcher = self._dispatcher()

        # ① execution_config["model_id"] 优先于 task.model_id
        task_both = self.create_task(
            model_id=model_a.id,
            execution_config={"model_id": str(model_b.id)},
        )
        self.assertEqual(dispatcher._effective_model_id(task_both), model_b.id)

        # 空白 execution_config 回退 task.model_id
        task_blank = self.create_task(
            model_id=model_a.id,
            execution_config={"model_id": "   "},
        )
        self.assertEqual(dispatcher._effective_model_id(task_blank), model_a.id)

        # ② 非法 UUID 不早退，回退 agent 默认模型
        task_invalid = self.create_task(
            model_id=None,
            agent_id=self.agent_id,
            execution_config={"model_id": "not-a-uuid"},
        )
        self.assertEqual(
            dispatcher._effective_model_id(task_invalid), self.model_id
        )

    # ------------------------------------------------------------------ M-24
    def test_m24_pricing_unit_normalization(self):
        router = ModelRouter(self.conn)
        cases = [
            ("per_token", 1000, "1000.00000000", "per_token"),
            ("token", 1000, "1000.00000000", "per_token"),
            ("per_1k_tokens", 1000, "1.00000000", "per_1k_tokens"),
            ("per_1000_tokens", 1000, "1.00000000", "per_1k_tokens"),
            ("per_1m_tokens", 1_000_000, "1.00000000", "per_1m_tokens"),
            ("per_1000k_tokens", 1_000_000, "1.00000000", "per_1m_tokens"),
            ("PER-1M-TOKENS", 1_000_000, "1.00000000", "per_1m_tokens"),
        ]
        for unit, tokens, expected, expected_unit in cases:
            with self.subTest(unit=unit):
                model = self._register_model(
                    input_price="1",
                    output_price="0",
                    config={"pricing_unit": unit},
                )
                task = self.create_task(
                    model_id=model.id,
                    metadata={
                        "estimated_input_tokens": tokens,
                        "estimated_output_tokens": 0,
                    },
                )
                estimate = router.estimate_cost(task, model.id)
                self.assertEqual(estimate["pricing_unit"], expected_unit)
                self.assertEqual(estimate["estimated_cost"], expected)

        # 未知单位走文档默认 per_1k_tokens（不静默按 1000 以外分支算错）
        unknown = self._register_model(
            input_price="1",
            output_price="0",
            config={"pricing_unit": "per_fathom"},
        )
        task = self.create_task(
            model_id=unknown.id,
            metadata={
                "estimated_input_tokens": 1000,
                "estimated_output_tokens": 0,
            },
        )
        with self.assertLogs("cfap.model_router", level="WARNING"):
            estimate = router.estimate_cost(task, unknown.id)
        self.assertEqual(estimate["pricing_unit"], DEFAULT_PRICING_UNIT)
        self.assertEqual(estimate["estimated_cost"], "1.00000000")

    def test_m24_sort_key_normalizes_price_unit(self):
        cheap_per_million = self._register_model(
            input_price="1", config={"pricing_unit": "per_1m_tokens"}
        )
        expensive_per_token = self._register_model(
            input_price="0.001", config={"pricing_unit": "per_token"}
        )
        ordered = sorted(
            [expensive_per_token, cheap_per_million], key=ModelRouter._sort_key
        )
        self.assertEqual(ordered[0].id, cheap_per_million.id)


if __name__ == "__main__":
    unittest.main()
