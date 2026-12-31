"""CFAP P5 真实端到端验收（CFAP-05 §8.5 的 16 步）。

默认 **skip**，因为真实执行依赖本机 OpenMA（:8787）+ Ollama（:11434），
单 turn 2–4 分钟。手动执行：

    CFAP_E2E_REAL=1 \
    CFAP_OPENMA_URL=http://127.0.0.1:8787 \
    CFAP_OPENMA_AGENT=agent_P2jXKAhrt0MwxwGdg2yb9 \
    CFAP_OPENMA_ENV=env_Nz5bcrx8sPIcNjJT10Fj0 \
    CFAP_E2E_TIMEOUT=900 \
    ~/venvs/cfap/bin/python -m unittest tests.test_cfap_e2e_real -v

数据库隔离：
- 默认把真实 E2E 数据写入**独立数据库** `cfap_e2e_test`（自动创建 + 迁移，
  不影响 `cfap` 开发库的 578 条既有测试基线）；可用 `CFAP_E2E_DATABASE_URL`
  指定完整 DSN，或用 `CFAP_E2E_DB_NAME` 指定库名。
- 证据 JSON 中的 task_code / execution_code / 用量 / 成本 / 审批 ID 均来自该库。

可选环境变量：
    CFAP_E2E_TIMEOUT      总超时秒（默认 900）
    CFAP_E2E_POLL_INTERVAL 轮询间隔秒（默认 5）
    CFAP_E2E_PREFIX       任务标题前缀（默认 CFAP P5 端到端验收）
    CFAP_E2E_REPORT_JSON  把证据 JSON 写到该路径（如 plan/cfap/P5-e2e-evidence.json）
    CFAP_E2E_DATABASE_URL / CFAP_E2E_DB_NAME   E2E 独立库（默认 cfap_e2e_test）

16 步链路：
 1 创建任务 → 2 配置 Agent（含 OpenMA agent）→ 3 选择模型（带定价）→ 4 配置预算
 → 5 提交任务 → 6 Dispatcher 认领（租约）→ 7 Runtime 执行 Agent（OpenMA session）
 → 8 Agent 调用工具（bash：tool_called 事件）→ 9 Event Worker 接收/处理事件
 → 10 Execution 更新状态 → 11 Task 更新状态 → 12 模型用量记录（model_usages）
 → 13 Cost Ledger 落账（cost_ledger）→ 14 输出产物（execution.output）
 → 15 用户查询结果（Task/Execution/事件/成本）→ 16 人工验收（final_acceptance 审批）
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
import unittest
import urllib.parse
import uuid
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import test_dsn

from cfap import db, migrate
from cfap.approval_manager import ApprovalManager
from cfap.cost_manager import CostManager
from cfap.dispatcher import Dispatcher, DispatcherConfig
from cfap.event_worker import EventWorker
from cfap.execution_manager import ExecutionManager
from cfap.lease_manager import LeaseManager
from cfap.models import jsonable
from cfap.openma_adapter import OpenMAAdapter
from cfap.repo import cost as cost_repo
from cfap.repo import events as events_repo
from cfap.task_manager import TaskManager

E2E_ENABLED = os.environ.get("CFAP_E2E_REAL", "").strip().lower() in {"1", "true", "yes", "on"}

E2E_DB_NAME_DEFAULT = "cfap_e2e_test"
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _e2e_dsn() -> str:
    """真实 E2E 默认使用独立数据库（不污染开发库测试基线）。"""
    explicit = os.environ.get("CFAP_E2E_DATABASE_URL")
    if explicit:
        return explicit
    base = test_dsn()
    parsed = urllib.parse.urlparse(base)
    dbname = os.environ.get("CFAP_E2E_DB_NAME", E2E_DB_NAME_DEFAULT)
    if not _IDENTIFIER_RE.match(dbname):
        raise ValueError(f"CFAP_E2E_DB_NAME 不是合法数据库名: {dbname!r}")
    return urllib.parse.urlunparse(parsed._replace(path="/" + dbname))


def _ensure_e2e_schema(dsn: str) -> None:
    """创建独立 E2E 数据库（如不存在）并执行迁移（幂等）。"""
    parsed = urllib.parse.urlparse(dsn)
    dbname = parsed.path.lstrip("/")
    if not _IDENTIFIER_RE.match(dbname):
        raise ValueError(f"E2E 数据库名非法: {dbname!r}")
    admin_dsn = urllib.parse.urlunparse(parsed._replace(path="/postgres"))
    admin = db.connect(admin_dsn, autocommit=True)
    try:
        row = admin.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (dbname,)
        ).fetchone()
        if row is None:
            admin.execute(f'CREATE DATABASE "{dbname}"')
    finally:
        admin.close()
    conn = db.connect(dsn)
    try:
        migrate.migrate(conn=conn, verbose=False)
    finally:
        conn.close()


def _as_iso(value):
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _output_text(output):
    if isinstance(output, dict):
        text = output.get("text")
        if isinstance(text, str):
            return text
        return json.dumps(output, ensure_ascii=False, default=str)
    if isinstance(output, str):
        return output
    if output is None:
        return ""
    return str(output)


@unittest.skipUnless(
    E2E_ENABLED,
    "真实端到端验收默认跳过：设置 CFAP_E2E_REAL=1（需要 OpenMA :8787 + Ollama）",
)
class RealE2ETests(unittest.TestCase):
    def setUp(self):
        self.dsn = _e2e_dsn()
        _ensure_e2e_schema(self.dsn)
        self.base_url = os.environ.get("CFAP_OPENMA_URL", "http://127.0.0.1:8787")
        self.openma_agent = os.environ.get(
            "CFAP_OPENMA_AGENT", "agent_P2jXKAhrt0MwxwGdg2yb9"
        )
        self.openma_env = os.environ.get(
            "CFAP_OPENMA_ENV", "env_Nz5bcrx8sPIcNjJT10Fj0"
        )
        self.timeout_s = float(os.environ.get("CFAP_E2E_TIMEOUT", "900"))
        self.poll_interval = float(os.environ.get("CFAP_E2E_POLL_INTERVAL", "5"))
        self.title_prefix = os.environ.get(
            "CFAP_E2E_PREFIX", "CFAP P5 端到端验收"
        )
        self.report_json = os.environ.get("CFAP_E2E_REPORT_JSON")
        self.run_tag = uuid.uuid4().hex[:8]
        self.conn = db.connect(self.dsn)
        self.evidence: dict = {
            "run_tag": self.run_tag,
            "e2e_database": urllib.parse.urlparse(self.dsn).path.lstrip("/"),
            "steps": {},
        }

    def tearDown(self):
        if self.report_json:
            path = Path(self.report_json).expanduser()
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(jsonable(self.evidence), ensure_ascii=False, indent=2, default=str),
                encoding="utf-8",
            )
        try:
            self.conn.rollback()
        except Exception:  # noqa: BLE001, S110
            pass
        self.conn.close()

    # ------------------------------------------------------------------ helpers
    def _commit(self):
        try:
            self.conn.commit()
        except Exception:  # noqa: BLE001, S110
            pass

    def _insert_fixtures(self):
        """步骤 2/3/4 的前置：插入 CFAP 的 model / agent / executor 配置（真实提交）。"""
        input_price = Decimal("0.15")
        output_price = Decimal("0.45")
        with self.conn.transaction():
            model_row = self.conn.execute(
                "INSERT INTO models (name, provider, model_name, endpoint, currency, "
                "input_price, output_price, enabled, config) "
                "VALUES (%s, %s, %s, %s, 'USD', %s, %s, TRUE, %s) RETURNING *",
                (
                    f"cfap-p5-e2e-model-{self.run_tag}",
                    "openma-ollama",
                    "qwen3:4b-16k",
                    "http://127.0.0.1:11434",
                    input_price,
                    output_price,
                    json.dumps({"pricing_unit": "per_1m_tokens", "pricing_version": "v1"}),
                ),
            ).fetchone()
            agent_row = self.conn.execute(
                "INSERT INTO agents (name, agent_type, runtime_type, runtime_agent_id, "
                "default_model_id, system_prompt, tool_config, enabled) "
                "VALUES (%s, 'coding', 'openma', %s, %s, %s, %s, TRUE) RETURNING *",
                (
                    f"cfap-p5-e2e-agent-{self.run_tag}",
                    self.openma_agent,
                    model_row["id"],
                    "你是命令行助手。需要执行命令时调用 bash 工具。",
                    json.dumps({"tools": ["bash"]}),
                ),
            ).fetchone()
            executor_row = self.conn.execute(
                "INSERT INTO executors (name, executor_type, runtime_type, config, enabled, "
                "max_concurrency, timeout_seconds) "
                "VALUES (%s, 'openma_agent', 'openma', %s, TRUE, 1, 1800) RETURNING *",
                (
                    f"cfap-p5-e2e-executor-{self.run_tag}",
                    json.dumps({"openma_environment_id": self.openma_env}),
                ),
            ).fetchone()
        self._commit()
        return model_row, agent_row, executor_row

    def _refresh(self, tasks, executions, task_id, execution_id):
        task = tasks.get_task(task_id)
        execution = executions.get_execution(execution_id)
        self._commit()
        return task, execution

    # ------------------------------------------------------------------ test
    def test_real_end_to_end_16_steps(self):
        tasks = TaskManager(self.conn)
        executions = ExecutionManager(self.conn)
        leases = LeaseManager(self.conn)
        costs = CostManager(self.conn)
        approvals = ApprovalManager(self.conn)
        steps = self.evidence["steps"]

        # ---------------- 步骤 2/3/4：Agent / Model / Budget 配置 ----------------
        model_row, agent_row, executor_row = self._insert_fixtures()
        model_id = str(model_row["id"])
        agent_id = str(agent_row["id"])
        executor_id = str(executor_row["id"])
        steps["2_agent"] = {
            "cfap_agent_id": agent_id,
            "cfap_agent_name": agent_row["name"],
            "runtime_type": agent_row["runtime_type"],
            "openma_agent_id": self.openma_agent,
            "openma_environment_id": self.openma_env,
        }
        steps["3_model"] = {
            "cfap_model_id": model_id,
            "cfap_model_name": model_row["name"],
            "provider": model_row["provider"],
            "model_name": model_row["model_name"],
            "endpoint": model_row["endpoint"],
            "input_price": str(model_row["input_price"]),
            "output_price": str(model_row["output_price"]),
            "currency": model_row["currency"],
            "pricing_unit": "per_1m_tokens",
        }
        budget_limit = "5.0"
        steps["4_budget"] = {
            "task_budget_limit": budget_limit,
            "global_budget_env": os.environ.get("CFAP_GLOBAL_BUDGET"),
        }

        # ---------------- 步骤 1/5：创建任务 + 提交任务 ----------------
        request = {
            "title": (
                f"{self.title_prefix}：用 bash 工具执行 echo CFAP_P5_E2E_OK 并原样回复输出"
            ),
            "description": (
                "必须调用 bash 工具执行命令：echo CFAP_P5_E2E_OK 。"
                "然后把命令输出原样作为最终回复，不要自行编造。"
            ),
            "task_type": "coding",
            "agent_id": agent_id,
            "model_id": model_id,
            "executor_id": executor_id,
            "priority": 5,
            "budget_limit": budget_limit,
            "max_retries": 0,
            "timeout_seconds": 1800,
            "approval_policy": {"final_acceptance": True},
            "execution_config": {
                "openma_agent": self.openma_agent,
                "environment_id": self.openma_env,
                "workspace": "/tmp/cfap-p5-e2e",
            },
            "metadata": {"origin": "p5-e2e-real", "run_tag": self.run_tag},
            "request_id": f"cfap-p5-e2e-{self.run_tag}",
            "actor": "p5-e2e",
        }
        task = tasks.create_task(request)
        self.assertEqual(task.status, "draft")
        steps["1_create_task"] = {
            "task_id": str(task.id),
            "task_code": task.task_code,
            "status": task.status,
            "title": task.title,
            "budget_limit": str(task.budget_limit),
            "request_id": task.request_id,
        }
        submitted = tasks.submit_task(task.id, actor="p5-e2e")
        self.assertEqual(submitted.status, "queued")
        steps["5_submit_task"] = {
            "status": submitted.status,
            "task_code": submitted.task_code,
        }
        self._commit()

        # ---------------- 步骤 6/7：Dispatcher 认领 + Runtime 执行 ----------------
        adapter = OpenMAAdapter(self.base_url, timeout_s=30.0)
        self.assertTrue(
            adapter.health_check(),
            f"OpenMA 健康检查失败: {self.base_url}",
        )
        dispatcher = Dispatcher(
            self.conn,
            adapter=adapter,
            owner_id=f"p5-e2e-dispatcher-{self.run_tag}",
            config=DispatcherConfig(
                poll_interval_s=1.0,
                max_concurrency=1,
                max_concurrency_per_agent=1,
                max_concurrency_per_model=1,
                lease_ttl_ms=3_600_000,  # 1h：覆盖本地 Ollama 慢推理
            ),
        )
        dispatch_result = dispatcher.dispatch_once()
        self._commit()
        task_after_dispatch = tasks.get_task(task.id)
        self._commit()
        execution_list = executions.list_executions(task.id)
        self._commit()
        self.assertTrue(
            dispatch_result.claimed and task.id in dispatch_result.claimed,
            f"Dispatcher 未认领任务: result={dispatch_result.summary()} "
            f"task_status={task_after_dispatch.status}",
        )
        self.assertTrue(
            execution_list,
            f"Dispatcher 未创建 Execution: result={dispatch_result.summary()} "
            f"task_status={task_after_dispatch.status}",
        )
        execution = execution_list[0]
        steps["6_dispatcher_claim"] = {
            "owner_id": dispatcher.owner_id,
            "dispatch_result": dispatch_result.counts(),
            "task_status_after_dispatch": task_after_dispatch.status,
            "leases": [
                {
                    "id": str(lease.id),
                    "owner_id": lease.owner_id,
                    "lease_status": lease.lease_status,
                    "acquired_at": _as_iso(lease.acquired_at),
                    "expires_at": _as_iso(lease.expires_at),
                }
                for lease in leases.list_leases(task.id)
            ],
        }
        self._commit()
        self.assertTrue(
            execution.runtime_execution_id,
            f"Execution 未绑定 OpenMA session: {execution!r}",
        )
        steps["7_runtime_execute"] = {
            "execution_id": str(execution.id),
            "execution_code": execution.execution_code,
            "runtime_execution_id": execution.runtime_execution_id,
            "runtime_type": execution.runtime_type,
            "openma_url": self.base_url,
            "openma_agent_id": self.openma_agent,
            "openma_environment_id": self.openma_env,
            "started_at": _as_iso(execution.started_at),
        }

        # ---------------- 轮询：Event Worker + Dispatcher 对账 ----------------
        worker = EventWorker(self.conn, adapter=adapter)
        deadline = time.monotonic() + self.timeout_s
        poll_count = 0
        last_status_log = None
        terminal_statuses = {
            "awaiting_approval",
            "completed",
            "accepted",
            "failed",
            "cancelled",
            "rejected",
        }
        execution_terminal = {"completed", "failed", "cancelled"}
        event_loop_errors: list[str] = []
        while time.monotonic() < deadline:
            poll_count += 1
            try:
                worker.reconcile_events(execution.id)
            except Exception as exc:  # noqa: BLE001 - 轮询期间记录错误并继续
                event_loop_errors.append(f"reconcile_events: {type(exc).__name__}: {exc}")
            self._commit()
            try:
                worker.process_pending(limit=200)
            except Exception as exc:  # noqa: BLE001
                event_loop_errors.append(f"process_pending: {type(exc).__name__}: {exc}")
            self._commit()
            try:
                dispatcher.dispatch_once()
            except Exception as exc:  # noqa: BLE001
                event_loop_errors.append(f"dispatch_once: {type(exc).__name__}: {exc}")
            self._commit()
            task_now, execution_now = self._refresh(
                tasks, executions, task.id, execution.id
            )
            status_line = f"{task_now.status}/{execution_now.status}"
            if status_line != last_status_log:
                print(
                    f"[e2e {self.run_tag}] poll={poll_count} t={poll_count * self.poll_interval:.0f}s "
                    f"task={task_now.status} execution={execution_now.status} "
                    f"session={execution_now.runtime_execution_id}",
                    flush=True,
                )
                last_status_log = status_line
            if (
                task_now.status in terminal_statuses
                or execution_now.status in execution_terminal
            ):
                break
            time.sleep(self.poll_interval)

        # 收尾：把剩余事件拉完并处理
        for _ in range(10):
            try:
                worker.reconcile_events(execution.id)
                pending_result = worker.process_pending(limit=1000)
                self._commit()
            except Exception as exc:  # noqa: BLE001
                event_loop_errors.append(f"settle: {type(exc).__name__}: {exc}")
                self._commit()
                break
            unprocessed = events_repo.list_unprocessed_execution_events(
                self.conn, limit=10, execution_id=execution.id
            )
            self._commit()
            if not unprocessed and not pending_result.get("failed"):
                break
            time.sleep(1)

        task_final, execution_final = self._refresh(
            tasks, executions, task.id, execution.id
        )
        self.evidence["poll_count"] = poll_count
        self.evidence["event_loop_errors"] = event_loop_errors
        self.evidence["task_status_after_execution"] = task_final.status
        self.evidence["execution_status_after_execution"] = execution_final.status

        # ---------------- 步骤 9/10/11：事件与状态 ----------------
        execution_events = executions.get_execution_events(execution.id, limit=500)
        self._commit()
        event_type_counts: dict[str, int] = {}
        for event in execution_events:
            event_type_counts[event.event_type] = event_type_counts.get(event.event_type, 0) + 1
        processed_events = [event for event in execution_events if event.processed]
        steps["9_event_worker"] = {
            "execution_events_total": len(execution_events),
            "processed_events": len(processed_events),
            "unprocessed_events": len(execution_events) - len(processed_events),
            "event_type_counts": event_type_counts,
            "loop_errors": event_loop_errors,
        }
        steps["10_execution_status"] = {
            "status": execution_final.status,
            "started_at": _as_iso(execution_final.started_at),
            "finished_at": _as_iso(execution_final.finished_at),
            "error_code": execution_final.error_code,
            "error_message": execution_final.error_message,
        }
        steps["11_task_status"] = {
            "status": task_final.status,
            "started_at": _as_iso(task_final.started_at),
            "completed_at": _as_iso(task_final.completed_at),
        }

        self.assertEqual(
            execution_final.status,
            "completed",
            f"Execution 未完成（可能失败/超时）: {execution_final.status} "
            f"error={execution_final.error_code}/{execution_final.error_message}; "
            f"task={task_final.status}; events={event_type_counts}; "
            f"errors={event_loop_errors[:5]}",
        )
        self.assertIn(
            task_final.status,
            {"awaiting_approval", "completed"},
            f"Task 状态未推进到验收: {task_final.status}",
        )

        # ---------------- 步骤 8：Agent 调用工具 ----------------
        tool_events = [
            {
                "event_id": str(event.id),
                "event_type": event.event_type,
                "runtime_event_id": event.runtime_event_id,
                "sequence_no": event.sequence_no,
                "payload_type": (event.payload or {}).get("type")
                if isinstance(event.payload, dict)
                else None,
                "payload_name": (event.payload or {}).get("name")
                if isinstance(event.payload, dict)
                else None,
            }
            for event in execution_events
            if event.event_type in {"tool_called", "tool_completed"}
        ]
        tool_called_events = [e for e in tool_events if e["event_type"] == "tool_called"]
        steps["8_agent_tool_call"] = {
            "tool_called_count": len(tool_called_events),
            "tool_completed_count": len(
                [e for e in tool_events if e["event_type"] == "tool_completed"]
            ),
            "events": tool_events,
        }
        self.assertGreater(
            len(tool_called_events),
            0,
            f"未观察到 Agent 工具调用（tool_called）；事件类型={event_type_counts}",
        )

        # ---------------- 步骤 12/13：用量 + Cost Ledger ----------------
        usages = cost_repo.list_model_usages(
            self.conn, execution_id=execution.id, limit=100
        )
        self._commit()
        ledger_entries = cost_repo.list_cost_entries(
            self.conn, execution_id=execution.id, limit=100
        )
        self._commit()
        usage_view = [
            {
                "usage_id": str(usage.id),
                "execution_id": str(usage.execution_id),
                "model_id": str(usage.model_id) if usage.model_id else None,
                "provider": usage.provider,
                "provider_request_id": usage.provider_request_id,
                "input_tokens": usage.input_tokens,
                "output_tokens": usage.output_tokens,
                "cached_input_tokens": usage.cached_input_tokens,
                "usage_source": usage.usage_source,
                "occurred_at": _as_iso(usage.occurred_at),
            }
            for usage in usages
        ]
        ledger_view = [
            {
                "ledger_entry_id": str(entry.id),
                "task_id": str(entry.task_id),
                "execution_id": str(entry.execution_id) if entry.execution_id else None,
                "usage_id": str(entry.usage_id) if entry.usage_id else None,
                "cost_type": entry.cost_type,
                "quantity": str(entry.quantity),
                "unit_price": str(entry.unit_price),
                "amount": str(entry.amount),
                "currency": entry.currency,
                "amount_base": str(entry.amount_base) if entry.amount_base is not None else None,
                "pricing_version": entry.pricing_version,
                "idempotency_key": entry.idempotency_key,
                "created_at": _as_iso(entry.created_at),
            }
            for entry in ledger_entries
        ]
        total_input_tokens = sum(u.input_tokens or 0 for u in usages)
        total_output_tokens = sum(u.output_tokens or 0 for u in usages)
        steps["12_model_usage"] = {
            "usage_count": len(usage_view),
            "input_tokens_total": total_input_tokens,
            "output_tokens_total": total_output_tokens,
            "usages": usage_view,
        }
        steps["13_cost_ledger"] = {
            "ledger_count": len(ledger_view),
            "total_amount": str(
                sum((entry.amount or Decimal(0) for entry in ledger_entries), Decimal(0))
            ),
            "entries": ledger_view,
        }
        self.assertGreater(
            len(usages),
            0,
            "model_usages 未落库：检查 EventWorker 对 span.model_request_end 的 model_usage 解析",
        )
        self.assertGreater(
            total_input_tokens + total_output_tokens,
            0,
            f"模型用量 tokens 为 0: {usage_view}",
        )
        self.assertGreater(
            len(ledger_entries),
            0,
            "cost_ledger 未落账：检查 models.input_price/output_price 与 CostManager.process_usage",
        )
        self.assertGreater(
            sum((entry.amount or Decimal(0) for entry in ledger_entries), Decimal(0)),
            Decimal(0),
            f"cost_ledger 金额为 0: {ledger_view}",
        )

        # ---------------- 步骤 14：输出产物 ----------------
        output = execution_final.output
        output_text = _output_text(output)
        events_blob = json.dumps(
            [event.payload for event in execution_events],
            ensure_ascii=False,
            default=str,
        )
        marker_found = ("CFAP_P5_E2E_OK" in output_text) or ("CFAP_P5_E2E_OK" in events_blob)
        artifacts_rows = self.conn.execute(
            "SELECT count(*) AS c FROM artifacts WHERE task_id = %s", (task.id,)
        ).fetchone()
        self._commit()
        steps["14_output"] = {
            "output": jsonable(output),
            "output_text": output_text,
            "contains_CFAP_P5_E2E_OK": marker_found,
            "artifacts_count": int(artifacts_rows["c"] if artifacts_rows else 0),
            "note": (
                "当前 P1–P4 未实现 artifacts 写入器，执行产物以 executions.output 为准；"
                "artifacts 表计数如实记录"
            ),
        }
        self.assertTrue(
            output_text.strip(),
            f"execution.output 为空: execution={execution_final.status}",
        )

        # ---------------- 步骤 15：用户查询结果 ----------------
        task_events = tasks.get_task_events(task.id, limit=200)
        self._commit()
        task_cost = costs.get_task_cost(task.id)
        self._commit()
        execution_cost = costs.get_execution_cost(execution.id)
        self._commit()
        cost_reconcile = costs.reconcile_execution_cost(execution.id)
        self._commit()
        cost_report = costs.generate_cost_report({"task_id": task.id})
        self._commit()
        openma_session = None
        try:
            openma_session = adapter.get_session(execution_final.runtime_execution_id)
        except Exception as exc:  # noqa: BLE001
            openma_session = {"error": f"{type(exc).__name__}: {exc}"}
        steps["15_user_query"] = {
            "task_code": task_final.task_code,
            "task_status": task_final.status,
            "task_actual_cost": str(task_final.actual_cost),
            "execution_code": execution_final.execution_code,
            "execution_status": execution_final.status,
            "execution_actual_cost": str(execution_final.actual_cost),
            "task_event_types": [event.event_type for event in task_events],
            "execution_event_type_counts": event_type_counts,
            "task_cost": jsonable(task_cost),
            "execution_cost": jsonable(execution_cost),
            "cost_reconcile": jsonable(cost_reconcile),
            "cost_report": jsonable(cost_report),
            "openma_session": jsonable(openma_session),
        }
        self.assertTrue(task_events, "Task 事件列表为空")
        self.assertEqual(cost_reconcile.get("status"), "ok", cost_reconcile)
        self.assertGreater(
            Decimal(str(task_final.actual_cost or 0)),
            Decimal(0),
            f"task.actual_cost 未更新: {task_final.actual_cost}",
        )

        # ---------------- 步骤 16：人工验收（final_acceptance 审批） ----------------
        approval = approvals.create_approval(
            task.id,
            "final_acceptance",
            execution_id=execution.id,
            requested_by="p5-e2e-operator",
        )
        self._commit()
        pending_view = {
            "approval_id": str(approval.id),
            "approval_type": approval.approval_type,
            "status": approval.status,
            "requested_by": approval.requested_by,
            "created_at": _as_iso(approval.created_at),
        }
        approved = approvals.approve(
            approval.id,
            "p5-acceptor",
            reason="P5 端到端验收通过：任务完成、工具已调用、用量与成本已落账",
        )
        self._commit()
        task_accepted = tasks.get_task(task.id)
        self._commit()
        steps["16_manual_acceptance"] = {
            "pending_approval": pending_view,
            "approval_after_approve": {
                "approval_id": str(approved.id),
                "status": approved.status,
                "decision": approved.decision,
                "reviewed_by": approved.reviewed_by,
                "reason": approved.reason,
                "reviewed_at": _as_iso(approved.reviewed_at),
            },
            "task_status_after_approval": task_accepted.status,
            "completed_at": _as_iso(task_accepted.completed_at),
        }
        self.assertEqual(approved.status, "approved")
        self.assertEqual(task_accepted.status, "accepted")

        # 最终证据摘要（报告可直接引用）
        self.evidence.update(
            {
                "task_id": str(task.id),
                "task_code": task_final.task_code,
                "execution_id": str(execution.id),
                "execution_code": execution_final.execution_code,
                "runtime_execution_id": execution_final.runtime_execution_id,
                "output_text": output_text,
                "contains_CFAP_P5_E2E_OK": marker_found,
                "model_usages": usage_view,
                "cost_ledger": ledger_view,
                "approval_id": str(approved.id),
                "final_task_status": task_accepted.status,
                "final_execution_status": execution_final.status,
            }
        )
        print(
            "E2E_EVIDENCE_JSON: "
            + json.dumps(
                jsonable(
                    {
                        "task_code": task_final.task_code,
                        "execution_code": execution_final.execution_code,
                        "runtime_execution_id": execution_final.runtime_execution_id,
                        "output_text": output_text,
                        "contains_CFAP_P5_E2E_OK": marker_found,
                        "usage_count": len(usages),
                        "input_tokens": total_input_tokens,
                        "output_tokens": total_output_tokens,
                        "ledger_count": len(ledger_entries),
                        "cost_total": steps["13_cost_ledger"]["total_amount"],
                        "task_actual_cost": str(task_accepted.actual_cost),
                        "approval_id": str(approved.id),
                        "final_task_status": task_accepted.status,
                    }
                ),
                ensure_ascii=False,
                default=str,
            ),
            flush=True,
        )


if __name__ == "__main__":
    unittest.main()
