"""CFAP 状态机测试（纯函数，不连数据库）：状态集合 + 转换表逐项核对 + 非法转换拒绝。"""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap.errors import InvalidTransition
from cfap.state_machine import (
    EXECUTION_FINAL_STATUSES,
    EXECUTION_STATUSES,
    EXECUTION_TRANSITIONS,
    TASK_STATUSES,
    TASK_TERMINAL_STATUSES,
    TASK_TRANSITIONS,
    execution_next_statuses,
    is_valid_execution_transition,
    is_valid_task_transition,
    task_next_statuses,
    validate_execution_transition,
    validate_task_transition,
)

# CFAP-02 §4.3 状态转换规则表（测试侧独立硬编码，避免与实现共用同一份数据）
EXPECTED_TASK_TRANSITIONS = {
    ("draft", "pending_review"),
    ("draft", "queued"),
    ("pending_review", "queued"),
    ("pending_review", "rejected"),
    ("queued", "dispatching"),
    ("queued", "cancelled"),
    ("dispatching", "running"),
    ("dispatching", "retry_waiting"),
    ("dispatching", "failed"),
    ("running", "completed"),
    ("running", "failed"),
    ("running", "retry_waiting"),
    ("running", "cancelled"),
    ("running", "awaiting_approval"),
    ("completed", "accepted"),
    ("completed", "awaiting_approval"),
    ("awaiting_approval", "accepted"),
    ("awaiting_approval", "rejected"),
    ("awaiting_approval", "retry_waiting"),
    ("retry_waiting", "queued"),
}

# CFAP-02 §4.4 Execution 状态转换图
EXPECTED_EXECUTION_TRANSITIONS = {
    ("created", "submitted"),
    ("submitted", "running"),
    ("running", "waiting"),
    ("running", "completed"),
    ("running", "failed"),
    ("running", "cancelling"),
    ("running", "interrupted"),
    ("waiting", "running"),
    ("cancelling", "cancelled"),
    ("interrupted", "recovery_pending"),
    ("recovery_pending", "running"),
    ("recovery_pending", "failed"),
}


class TaskStateMachineTests(unittest.TestCase):
    def test_status_set_matches_cfap02(self):
        self.assertEqual(
            set(TASK_STATUSES),
            {
                "draft",
                "pending_review",
                "queued",
                "dispatching",
                "running",
                "awaiting_approval",
                "retry_waiting",
                "completed",
                "accepted",
                "rejected",
                "failed",
                "cancelled",
            },
        )
        self.assertEqual(len(TASK_STATUSES), 12)

    def test_transition_table_matches_cfap02(self):
        actual = {
            (src, dst)
            for src, targets in TASK_TRANSITIONS.items()
            for dst in targets
        }
        self.assertEqual(actual, EXPECTED_TASK_TRANSITIONS)

    def test_every_legal_transition_is_accepted(self):
        for src, dst in EXPECTED_TASK_TRANSITIONS:
            with self.subTest(src=src, dst=dst):
                self.assertTrue(is_valid_task_transition(src, dst))
                self.assertIsNone(validate_task_transition(src, dst))
                self.assertIn(dst, task_next_statuses(src))

    def test_every_illegal_transition_is_rejected(self):
        for src in TASK_STATUSES:
            for dst in TASK_STATUSES:
                if (src, dst) in EXPECTED_TASK_TRANSITIONS:
                    continue
                with self.subTest(src=src, dst=dst):
                    self.assertFalse(is_valid_task_transition(src, dst))
                    with self.assertRaises(InvalidTransition) as ctx:
                        validate_task_transition(src, dst)
                    err = ctx.exception
                    self.assertEqual(err.entity, "task")
                    self.assertEqual(err.from_status, src)
                    self.assertEqual(err.to_status, dst)
                    self.assertIn(src, str(err))
                    self.assertIn(dst, str(err))

    def test_unknown_statuses_rejected(self):
        with self.assertRaises(InvalidTransition):
            validate_task_transition("bogus", "queued")
        with self.assertRaises(InvalidTransition):
            validate_task_transition("draft", "bogus")
        self.assertFalse(is_valid_task_transition("bogus", "queued"))
        self.assertFalse(is_valid_task_transition("draft", "bogus"))
        with self.assertRaises(InvalidTransition):
            task_next_statuses("bogus")

    def test_terminal_statuses_have_no_outgoing_transition(self):
        for status in TASK_TERMINAL_STATUSES:
            self.assertEqual(TASK_TRANSITIONS[status], frozenset())
        for src in TASK_TERMINAL_STATUSES:
            for dst in TASK_STATUSES:
                with self.subTest(src=src, dst=dst):
                    with self.assertRaises(InvalidTransition):
                        validate_task_transition(src, dst)

    def test_self_transitions_rejected(self):
        for status in TASK_STATUSES:
            with self.subTest(status=status):
                self.assertFalse(is_valid_task_transition(status, status))
                with self.assertRaises(InvalidTransition):
                    validate_task_transition(status, status)

    def test_no_backward_transitions(self):
        # 典型回退一律拒绝
        for src, dst in [
            ("queued", "draft"),
            ("dispatching", "queued"),
            ("running", "dispatching"),
            ("completed", "running"),
            ("accepted", "completed"),
            ("failed", "queued"),
            ("cancelled", "queued"),
            ("rejected", "queued"),
        ]:
            with self.subTest(src=src, dst=dst):
                with self.assertRaises(InvalidTransition):
                    validate_task_transition(src, dst)


class ExecutionStateMachineTests(unittest.TestCase):
    def test_status_set_matches_cfap02(self):
        self.assertEqual(
            set(EXECUTION_STATUSES),
            {
                "created",
                "submitted",
                "running",
                "waiting",
                "completed",
                "failed",
                "cancelling",
                "cancelled",
                "interrupted",
                "recovery_pending",
            },
        )
        self.assertEqual(len(EXECUTION_STATUSES), 10)

    def test_transition_table_matches_cfap02(self):
        actual = {
            (src, dst)
            for src, targets in EXECUTION_TRANSITIONS.items()
            for dst in targets
        }
        self.assertEqual(actual, EXPECTED_EXECUTION_TRANSITIONS)

    def test_every_legal_transition_is_accepted(self):
        for src, dst in EXPECTED_EXECUTION_TRANSITIONS:
            with self.subTest(src=src, dst=dst):
                self.assertTrue(is_valid_execution_transition(src, dst))
                self.assertIsNone(validate_execution_transition(src, dst))
                self.assertIn(dst, execution_next_statuses(src))

    def test_every_illegal_transition_is_rejected(self):
        for src in EXECUTION_STATUSES:
            for dst in EXECUTION_STATUSES:
                if (src, dst) in EXPECTED_EXECUTION_TRANSITIONS:
                    continue
                with self.subTest(src=src, dst=dst):
                    self.assertFalse(is_valid_execution_transition(src, dst))
                    with self.assertRaises(InvalidTransition) as ctx:
                        validate_execution_transition(src, dst)
                    err = ctx.exception
                    self.assertEqual(err.entity, "execution")
                    self.assertEqual(err.from_status, src)
                    self.assertEqual(err.to_status, dst)

    def test_final_statuses_have_no_outgoing_transition(self):
        self.assertEqual(set(EXECUTION_FINAL_STATUSES), {"completed", "failed", "cancelled"})
        for status in EXECUTION_FINAL_STATUSES:
            self.assertEqual(EXECUTION_TRANSITIONS[status], frozenset())

    def test_unknown_statuses_rejected(self):
        with self.assertRaises(InvalidTransition):
            validate_execution_transition("bogus", "submitted")
        with self.assertRaises(InvalidTransition):
            validate_execution_transition("created", "bogus")
        self.assertFalse(is_valid_execution_transition("created", "bogus"))
        with self.assertRaises(InvalidTransition):
            execution_next_statuses("bogus")

    def test_created_cannot_skip_to_running_or_completed(self):
        for target in ("running", "completed", "failed", "cancelled", "cancelling"):
            with self.subTest(target=target):
                with self.assertRaises(InvalidTransition):
                    validate_execution_transition("created", target)

    def test_recovery_path(self):
        validate_execution_transition("running", "interrupted")
        validate_execution_transition("interrupted", "recovery_pending")
        validate_execution_transition("recovery_pending", "running")
        validate_execution_transition("recovery_pending", "failed")
        with self.assertRaises(InvalidTransition):
            validate_execution_transition("recovery_pending", "completed")
        with self.assertRaises(InvalidTransition):
            validate_execution_transition("interrupted", "running")


if __name__ == "__main__":
    unittest.main()
