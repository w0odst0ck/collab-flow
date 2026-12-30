"""CFAP 测试公共工具（文件名为 cfap_test_helpers.py，不匹配 test*.py，不会被 discover 收集）。

- DSN 优先读取环境变量 CFAP_DATABASE_URL，未设置时 fallback 到本地开发库
  （仅测试代码允许 fallback；cfap/ 生产代码不硬编码 DSN）。
- 每个测试在一条连接的外层事务里运行，tearDown 回滚：测试之间互不污染，
  也不需要清理/删除任何数据。
"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from cfap import db, migrate
from cfap.execution_manager import ExecutionManager
from cfap.lease_manager import LeaseManager
from cfap.task_manager import TaskManager

# 仅测试代码允许的本地开发库 fallback（CFAP_DATABASE_URL 未设置时使用）
FALLBACK_DSN = "postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap"

_schema_ready = False


def test_dsn() -> str:
    return os.environ.get("CFAP_DATABASE_URL") or FALLBACK_DSN


def ensure_schema() -> None:
    """确保迁移已执行（幂等，每个进程只跑一次）。"""
    global _schema_ready
    if _schema_ready:
        return
    conn = db.connect(test_dsn())
    try:
        migrate.migrate(conn=conn, verbose=False)
    finally:
        conn.close()
    _schema_ready = True


class CfapDBTestCase(unittest.TestCase):
    """数据库测试基类：外层事务 + 每测试独立夹具。"""

    def setUp(self):
        ensure_schema()
        self.conn = db.connect(test_dsn())
        self.conn.execute("BEGIN")
        self._setup_fixtures()

    def tearDown(self):
        try:
            self.conn.rollback()
        finally:
            self.conn.close()

    # ------------------------------------------------------------------ 夹具
    def _setup_fixtures(self):
        run = uuid.uuid4().hex[:10]
        self.run_tag = run
        self.model_id = self._insert_model(f"cfap-test-model-{run}", enabled=True)
        self.disabled_model_id = self._insert_model(f"cfap-test-model-disabled-{run}", enabled=False)
        self.agent_id = self._insert_agent(f"cfap-test-agent-{run}", self.model_id, enabled=True)
        self.agent_no_model_id = self._insert_agent(
            f"cfap-test-agent-nomodel-{run}", None, enabled=True
        )
        self.disabled_agent_id = self._insert_agent(
            f"cfap-test-agent-disabled-{run}", self.model_id, enabled=False
        )
        self.executor_id = self._insert_executor(f"cfap-test-executor-{run}", enabled=True)
        self.disabled_executor_id = self._insert_executor(
            f"cfap-test-executor-disabled-{run}", enabled=False
        )

    def _insert_model(self, name: str, *, enabled: bool):
        return self.conn.execute(
            "INSERT INTO models (name, provider, model_name, currency, input_price, output_price, enabled) "
            "VALUES (%s, 'test-provider', 'test-model', 'USD', 0.01, 0.02, %s) RETURNING id",
            (name, enabled),
        ).fetchone()["id"]

    def _insert_agent(self, name: str, default_model_id, *, enabled: bool):
        return self.conn.execute(
            "INSERT INTO agents (name, agent_type, runtime_type, default_model_id, enabled) "
            "VALUES (%s, 'coding', 'openma', %s, %s) RETURNING id",
            (name, default_model_id, enabled),
        ).fetchone()["id"]

    def _insert_executor(self, name: str, *, enabled: bool):
        return self.conn.execute(
            "INSERT INTO executors (name, executor_type, runtime_type, enabled) "
            "VALUES (%s, 'openma_agent', 'openma', %s) RETURNING id",
            (name, enabled),
        ).fetchone()["id"]

    # ------------------------------------------------------------------ 管理器
    @property
    def tasks(self) -> TaskManager:
        return TaskManager(self.conn)

    @property
    def executions(self) -> ExecutionManager:
        return ExecutionManager(self.conn)

    @property
    def leases(self) -> LeaseManager:
        return LeaseManager(self.conn)

    # ------------------------------------------------------------------ 任务辅助
    def make_task_request(self, **overrides) -> dict:
        request = {
            "title": f"cfap-test-task-{uuid.uuid4().hex[:8]}",
            "description": "cfap test task",
            "task_type": "coding",
            "agent_id": self.agent_id,
            "model_id": self.model_id,
            "executor_id": self.executor_id,
            "priority": 5,
            "budget_limit": "2.5",
            "max_retries": 3,
            "timeout_seconds": 600,
            "approval_policy": {},
            "execution_config": {"workspace": "/tmp/cfap-test"},
            "metadata": {"origin": "unit-test"},
        }
        request.update(overrides)
        return request

    def create_task(self, **overrides):
        return self.tasks.create_task(self.make_task_request(**overrides))

    def create_queued_task(self, **overrides):
        task = self.create_task(**overrides)
        return self.tasks.submit_task(task.id)

    def create_running_task(self, **overrides):
        task = self.create_queued_task(**overrides)
        self.tasks.transition_task(task.id, "dispatching")
        return self.tasks.transition_task(task.id, "running")

    # ------------------------------------------------------------------ 断言辅助
    def assert_db_error(self, exc_type, sql: str, params=()):
        """在保存点内执行 SQL，断言数据库抛出指定异常（异常后事务保持可用）。"""
        with self.assertRaises(exc_type), self.conn.transaction():
            self.conn.execute(sql, params)
