"""RuntimeAdapter 抽象与 StubRuntimeAdapter 测试（CFAP-03 §5）。"""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap.runtime_adapter import RuntimeAdapter, StubRuntimeAdapter


class _FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class RuntimeAdapterAbstractTests(unittest.TestCase):
    def test_runtime_adapter_cannot_be_instantiated(self):
        with self.assertRaises(TypeError):
            RuntimeAdapter()  # type: ignore[abstract]

    def test_incomplete_subclass_rejected(self):
        class Incomplete(RuntimeAdapter):
            def health_check(self):
                return True

        with self.assertRaises(TypeError):
            Incomplete()  # type: ignore[abstract]

    def test_minimal_subclass_gets_optional_defaults(self):
        class Minimal(RuntimeAdapter):
            def health_check(self):
                return True

            def create_session(self, request):
                return {"runtime_session_id": "s"}

            def start_execution(self, request):
                return {"runtime_execution_id": "e"}

            def get_execution(self, runtime_execution_id):
                return {"status": "running", "output": None, "error": None}

            def get_session(self, runtime_session_id):
                return {"runtime_session_id": runtime_session_id}

            def cancel_execution(self, runtime_execution_id):
                return {"runtime_execution_id": runtime_execution_id, "status": "cancelled"}

        adapter = Minimal()
        self.assertTrue(adapter.health_check())
        self.assertEqual(adapter.list_events("e"), [])
        self.assertEqual(adapter.get_events("e", cursor="c1"), [])
        usage = adapter.get_usage("e")
        self.assertEqual(usage["input_tokens"], 0)
        self.assertEqual(usage["output_tokens"], 0)
        self.assertEqual(usage["usage_source"], "unknown")

    def test_stub_is_runtime_adapter(self):
        self.assertIsInstance(StubRuntimeAdapter(), RuntimeAdapter)


class StubRuntimeAdapterTests(unittest.TestCase):
    def test_health_check(self):
        self.assertTrue(StubRuntimeAdapter().health_check())
        self.assertFalse(StubRuntimeAdapter(healthy=False).health_check())

    def test_session_create_and_get(self):
        stub = StubRuntimeAdapter()
        session = stub.create_session({"agent_id": "a1"})
        session_id = session["runtime_session_id"]
        self.assertTrue(session_id.startswith("stub-session-"))
        fetched = stub.get_session(session_id)
        self.assertEqual(fetched["runtime_session_id"], session_id)
        self.assertEqual(fetched["status"], "active")
        missing = stub.get_session("nope")
        self.assertEqual(missing["status"], "not_found")

    def test_start_execution_returns_runtime_id_and_runs(self):
        stub = StubRuntimeAdapter()
        response = stub.start_execution({"idempotency_key": "k1", "task_id": "t1"})
        runtime_id = response["runtime_execution_id"]
        self.assertTrue(runtime_id.startswith("stub-"))
        state = stub.get_execution(runtime_id)
        self.assertEqual(state["status"], "running")
        self.assertIsNone(state["output"])
        self.assertIsNone(state["error"])
        self.assertEqual(stub.execution_count, 1)

    def test_auto_complete_after_s_uses_clock(self):
        clock = _FakeClock()
        stub = StubRuntimeAdapter(auto_complete_after_s=10.0, clock=clock)
        runtime_id = stub.start_execution({"idempotency_key": "k1"})["runtime_execution_id"]
        self.assertEqual(stub.get_execution(runtime_id)["status"], "running")
        clock.advance(9.9)
        self.assertEqual(stub.get_execution(runtime_id)["status"], "running")
        clock.advance(0.2)
        state = stub.get_execution(runtime_id)
        self.assertEqual(state["status"], "completed")
        self.assertEqual(state["output"]["stub"], True)

    def test_auto_complete_zero_completes_on_next_query(self):
        stub = StubRuntimeAdapter(auto_complete_after_s=0)
        runtime_id = stub.start_execution({"idempotency_key": "k1"})["runtime_execution_id"]
        state = stub.get_execution(runtime_id)
        self.assertEqual(state["status"], "completed")

    def test_pending_forever_never_completes(self):
        clock = _FakeClock()
        stub = StubRuntimeAdapter(
            auto_complete_after_s=1.0, pending_forever=True, clock=clock
        )
        runtime_id = stub.start_execution({"idempotency_key": "k1"})["runtime_execution_id"]
        clock.advance(10_000)
        self.assertEqual(stub.get_execution(runtime_id)["status"], "running")

    def test_fail_next_marks_execution_failed(self):
        stub = StubRuntimeAdapter(fail_next=1, failure_message="boom")
        first = stub.start_execution({"idempotency_key": "k1"})
        self.assertEqual(first["status"], "failed")
        state = stub.get_execution(first["runtime_execution_id"])
        self.assertEqual(state["status"], "failed")
        self.assertEqual(state["error"], "boom")
        self.assertEqual(state["error_code"], "STUB_FAILED")
        second = stub.start_execution({"idempotency_key": "k2"})
        self.assertEqual(second["status"], "running")
        self.assertEqual(stub.execution_count, 2)

    def test_raise_on_start(self):
        stub = StubRuntimeAdapter(raise_on_start=True, failure_message="cannot start")
        with self.assertRaises(RuntimeError) as ctx:
            stub.start_execution({"idempotency_key": "k1"})
        self.assertIn("cannot start", str(ctx.exception))
        self.assertEqual(stub.start_calls, 1)
        self.assertEqual(stub.execution_count, 0)

    def test_idempotent_start_same_key_returns_same_runtime_id(self):
        stub = StubRuntimeAdapter()
        first = stub.start_execution({"idempotency_key": "dup-key"})
        second = stub.start_execution({"idempotency_key": "dup-key"})
        self.assertEqual(first["runtime_execution_id"], second["runtime_execution_id"])
        self.assertTrue(second.get("idempotent_replay"))
        self.assertEqual(stub.execution_count, 1)
        self.assertEqual(stub.start_calls, 2)
        third = stub.start_execution({"idempotency_key": "other-key"})
        self.assertNotEqual(first["runtime_execution_id"], third["runtime_execution_id"])
        self.assertEqual(stub.execution_count, 2)

    def test_cancel_execution(self):
        stub = StubRuntimeAdapter()
        runtime_id = stub.start_execution({"idempotency_key": "k1"})["runtime_execution_id"]
        cancelled = stub.cancel_execution(runtime_id)
        self.assertEqual(cancelled["status"], "cancelled")
        self.assertEqual(stub.get_execution(runtime_id)["status"], "cancelled")
        missing = stub.cancel_execution("stub-unknown")
        self.assertEqual(missing["status"], "not_found")

    def test_unknown_execution_returns_not_found_state(self):
        stub = StubRuntimeAdapter()
        state = stub.get_execution("stub-unknown")
        self.assertEqual(state["status"], "not_found")
        self.assertIsNone(state["output"])
        self.assertIsNotNone(state["error"])

    def test_complete_and_fail_execution_helpers(self):
        stub = StubRuntimeAdapter()
        rid1 = stub.start_execution({"idempotency_key": "k1"})["runtime_execution_id"]
        completed = stub.complete_execution(rid1, {"answer": 42})
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["output"], {"answer": 42})
        # 终态不被覆盖
        self.assertEqual(stub.fail_execution(rid1)["status"], "completed")

        rid2 = stub.start_execution({"idempotency_key": "k2"})["runtime_execution_id"]
        failed = stub.fail_execution(rid2, "bad things", error_code="E_BAD")
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["error"], "bad things")
        self.assertEqual(failed["error_code"], "E_BAD")
        self.assertEqual(stub.fail_execution("stub-unknown")["status"], "not_found")

    def test_events_and_usage_optional_methods(self):
        stub = StubRuntimeAdapter()
        rid = stub.start_execution({"idempotency_key": "k1"})["runtime_execution_id"]
        self.assertEqual(stub.list_events(rid), [])
        self.assertEqual(stub.get_events(rid), [])
        usage = stub.get_usage(rid)
        self.assertEqual(usage["runtime_execution_id"], rid)
        self.assertEqual(usage["input_tokens"], 0)

    def test_invalid_constructor_arguments(self):
        with self.assertRaises(ValueError):
            StubRuntimeAdapter(auto_complete_after_s=-1)
        with self.assertRaises(ValueError):
            StubRuntimeAdapter(fail_next=-1)


if __name__ == "__main__":
    unittest.main()
