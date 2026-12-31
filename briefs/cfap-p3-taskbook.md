# CFAP P3 任务书：模型与执行器管理（ModelRouter + 模型/执行器配置 + 降级）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 必读：
> - `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md` §7（Model Router：接口/路由规则/结果）、§5（Runtime能力）
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §6（P3 清单：6.2 模型接入 / 6.3 模型路由 / 6.4 执行器管理 / 6.5 执行器验收）
> - `plan/cfap/CFAP-02-数据模型与任务状态机设计-V1.0.md`（models/agents/executors 表已有）
> - 现有：`cfap/models.py`（ModelConfig / Agent / Executor）、`cfap/dispatcher.py`（如何选模型/调 adapter）、
>   `cfap/openma_adapter.py`、`cfap/event_worker.py`、`cfap/execution_manager.py`、`cfap/task_manager.py`
> 环境：`~/venvs/cfap/bin/python`（无 requests，用 stdlib）；PostgreSQL `cfap-postgres` 127.0.0.1:55440（**已运行**）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **363 全过**，**不联网**）
> ⚠️ 本段**不改 schema**（001_init.sql 不动）；要新表/新列的话改用已有表 + JSONB（`config`/`execution_config`/`metadata`）。

## 一、背景

P1（控制平面）+ P2（OpenMA Runtime + Event Worker）已通。**P3 = 模型与执行器的管理/路由能力**：
模型注册、健康检查、能力标签、成本配置、上下文限制、用户指定/默认路由、失败降级、切换事件、配置版本；
执行器分类（OpenMA / Ollama 本地 / Stub / Script）+ 独立配置 + 故障识别 + 变更审计。

## 二、要建的东西

### 2.1 `cfap/model_router.py` —— `ModelRouter`（CFAP-03 §7.3 接口名照用）

```python
class ModelRouter:
    def __init__(self, conn, *, adapter=None): ...
    def select_model(self, task) -> dict        # 路由结果 dict（见 7.4）
    def validate_model(self, model_id) -> bool  # 存在/启用
    def get_model_config(self, model_id) -> dict
    def estimate_cost(self, task, model_id) -> dict   # 预估成本（按 tasks.metadata/输入长度粗估即可）
    def fallback_model(self, model_id, error) -> str | None   # 降级候选
    def health_check(self, model_id, *, adapter=None) -> dict  # 模型可用性
```

**路由规则（CFAP-03 §7.2）**：
1. **用户指定优先**：`task.execution_config["model_id"]` 或 `task.model_id` 显式指定 → 用之（`validate_model` 过不了就抛/降级，报告说明）
2. 否则按 `task.task_type` 匹配 `models.config` 里的能力标签（`config.capabilities` 数组，如 `["coding","reasoning"]`）
3. 否则按 **默认模型**（`models.config.is_default=True` 或 `task.agent.default_model_id`）
4. **可用性**：`models.enabled=False` 跳过；`config.health`（若记录）为 unhealthy 时优先选其它（降级）
5. 都没有 → 抛明确错误（`ValidationError` / `NotFoundError`）

**路由结果 dict（CFAP-03 §7.4）**：`{"model_id","provider","model_name","strategy","pricing_version","estimated_cost","reason"}`
（pricing_version 可来自 `config.pricing_version` 或固定 `"v1"`，报告说明）

**模型切换必须产生事件（不能静默切换）**：
`ModelRouter.select_model` / `fallback_model` 一旦换了模型，要写 `task_events`（`event_type="model_switched"`，
`event_data` 含 from/to model_id + reason + actor="model_router"）。

**配置版本**：models.config 里可放 `version`/`updated_at`；修改配置记一条 task_event? 不必——用
`execution_config["model_router"]` 快照在 execution.input_snapshot 里已有。报告说明你怎么落"配置版本"。
（**不做新表**）

### 2.2 模型注册/健康检查（CFAP-05 §6.2 6.3）

新增 `cfap/repo/models.py`（或并入现有 repo）：
- `list_models(conn, *, enabled_only=False)` / `get_model(conn, model_id)` / `upsert_model(conn, ...)`（按 name 幂等）
- `register_model(conn, name, provider=..., model_name=..., endpoint=..., context_limit=..., input_price=..., output_price=..., config={...})`
- `set_model_health(conn, model_id, healthy: bool)` → 写进 `models.config["health"]`（**不改 schema**）+ 记 audit 事件?
  （audit 用 `task_events` 不合适——它需要 task_id。**可用日志/或返回 dict**；报告说明）
- `update_model_config(conn, model_id, patch)`（**config 版本递增**：`config["version"] += 1`，保留 history 列表）
- `disable_model(conn, model_id)` / `enable_model`

**模型能力标签**：`models.config["capabilities"] = ["coding","reasoning",...]`（JSONB，不加密）
**模型成本配置**：`input_price`/`output_price` 已有列；`config.currency`/`config.pricing` 可扩
**上下文限制**：`context_limit` 已有列

### 2.3 执行器管理（CFAP-05 §6.4 6.5）

现有 `executors` 表（type/runtime_type/config/max_concurrency/timeout_seconds/enabled）。
新增 `cfap/repo/executors.py`（或并入）：
- `list_executors(conn, *, enabled_only=False)` / `get_executor` / `register_executor(conn, name, executor_type, runtime_type=..., config={...})`
- `set_executor_enabled(conn, executor_id, enabled)`
- `update_executor_config(conn, executor_id, patch)`（config 版本递增，同 model）
- **执行器变更审计**：改 executors（enabled/config）时记录——**用 `task_events`? 不合适**；可写 `cfap/repo/audit.py` 用
  `agent_sessions`? 不对。**建议**：新增轻量 audit 写 `executors.config["audit_log"] = [ {...}, ... ]`（JSONB 追加，
  不建新表）；或直接用 `logging`（报告说明选哪种，以及为什么）。
- **执行器分类**（CFAP-05 §6.4）：`executor_type` 取值约定 → `openma_agent / ollama_local / stub / script`
  （reasonix 已淘汰，**不得再登记**——给 `register_executor` 一个拒绝 reasonix 的校验）
- **执行器故障识别**：`Dispatcher` 已有失败→retry/fail 路径；本段加 `ExecutorRegistry` 或
  `check_executor(conn, executor_id)`? — 不严格要求，报告说明现状即可

### 2.4 Dispatcher 用 ModelRouter（接进去）

- `Dispatcher` 建 Execution 时（`create_execution` 之前或之中）可调 `ModelRouter.select_model(task)` 取 model_id；
  **不强制改 Dispatcher 主流程**——只要 `ModelRouter` 能独立用 + 测试覆盖即可；
  但 CFAP-05 §6.3/§6.5 要求「模型路由」生效 → **建议**：Dispatcher 在 `_claim_queued` 建 Execution 时若
  `task.model_id is None` 且 `task.execution_config.get("model_id")` 也没有 → 调 `select_model` 填 model_id
  （失败则按 `ValidationError` 走既有失败路径）。**改这里要保证既有 363 测试全过**。

### 2.5 测试（新增）

`tests/test_cfap_model_router.py`：
- 用户指定 model_id 优先；指定但 disabled → 降级（fallback_model）或明确异常
- task_type 能力匹配（`capabilities` 含 "coding" 的模型被选中）
- 默认模型（is_default / agent.default_model_id）
- 全部 unavailable → 明确异常
- 路由结果 dict 字段齐全（CFAP-03 §7.4 的 7 个键）
- **模型切换写 task_event**（`model_switched`）
- estimate_cost 返回 dict（不炸）
- 模型注册/健康检查/config 版本递增/disable 测试
`tests/test_cfap_executors.py`：
- 注册 openma_agent / ollama_local / stub / script 成功；**reasonix 被拒**
- executor config 版本递增 + 审计记录
- enabled/disable 切换
- 故障识别（enabled=False 或 config 里标记）
（测试**不联网**）

## 三、红线

1. 只改 `cfap/`（新增 model_router.py、repo/models.py、repo/executors.py 等）+ 新增/改测试
2. **不改** `scripts/`、`001_init.sql`（**schema 不动**）、既有非 cfap 测试
3. 不引入新依赖；测试不联网；不启 cron / 常驻进程
4. 不 commit/push；不碰 git
5. 原有 363 个 cfap 测试**不得出现新的失败**；新增测试必须全过
6. 任何"路由/降级"必须留事件（不能静默切模型）

## 四、交付报告

1. 新增/改动文件清单（路径 + 行数）
2. 测试结果（多少条、过/败）
3. CFAP-05 §6.2 / §6.3 / §6.4 / §6.5 逐项对照（做了什么/没做/为什么）
4. 关键设计选择（路由优先级、降级策略、配置版本怎么存、执行器审计落哪、reasonix 怎么拒）
5. 已知限制
