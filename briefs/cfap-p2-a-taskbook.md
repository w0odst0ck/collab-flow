# CFAP P2-A 任务书：OpenMA Adapter（真 Runtime 接入）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 必读：
> - `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md` §5（RuntimeAdapter 接口 / OpenMA Adapter / 能力探测）
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §5（P2 清单：5.2 5.3 5.5 5.6）
> - `plan/cfap/P0-技术验证记录.md`（OpenMA 实测：contextWindow 16384、lease TTL、事件名）
> - `cfap/runtime_adapter.py`（P1-B 的 RuntimeAdapter 抽象 + StubRuntimeAdapter）
> - `cfap/dispatcher.py`（Dispatcher 怎么调 adapter：`_build_start_request` / `_query_runtime` / `_apply_runtime_result`（按 `runtime["status"]` 判定））
> - `skills/openma-selfhost/SKILL.md`（本机 OpenMA 部署与 API 调用速查）

## 一、背景

P1-A/P1-B 已交付控制平面（PostgreSQL + 状态机 + Task/Execution/Lease Manager + 常驻 Dispatcher + StubRuntimeAdapter）。
**P2 = 把 Stub 换成真 OpenMA**，让 CFAP 的任务真正被 OpenMA 执行。

**本段范围（P2-A）**：`OpenMAAdapter`（RuntimeAdapter 实现）+ Dispatcher CLI 接 `--adapter openma` +
`agent_sessions` 映射 + 真库端到端演练。
**不在本段**：EventWorker 独立组件（P2-B）、Cost Manager / Budget Guard 重做（P3/P4）。

## 二、环境（已就绪）

- PostgreSQL 容器 `cfap-postgres` 127.0.0.1:55440，`CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
- **OpenMA 已运行**：`http://localhost:8787`（`AUTH_DISABLED=1`，无鉴权）
  - 健康检查 `GET /health` → `{"status":"ok",...}`
  - 已有资源（可直接演练用）：
    - environment `env_Nz5bcrx8sPIcNjJT10Fj0`（name `e-sb-docker`）
    - agent `agent_P2jXKAhrt0MwxwGdg2yb9`（name `p0-tool`，model `qwen3:4b-16k`，tools 含 bash）
    - model card `qwen3:4b-16k`（`pi_config.contextWindow=16384` —— **必须 ≥16384**，否则 Pi 报 `stop_reason=length`）
  - 若 8787 不通：`curl -s http://localhost:8787/health` 空 → 需要先起 OpenMA（见 SKILL.md §四之二 的启动命令，**不要自己乱起别的服务**，报告里写明即可）
- Python：`~/venvs/cfap/bin/python`（3.12；**无 requests**，用标准库 `urllib.request`）
- 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 240 全过）

## 三、OpenMA API 事实（已核实源码 + P0 实测，照此实现）

> 源码：`~/opt/openma/packages/managed-agents-api/src/routes/`、`packages/http-routes/src/`
> **关键事实：OpenMA 没有独立的 "execution" 资源。一次执行 = 一个 session 的一个 turn。**

| 动作 | 请求 | 响应 |
|---|---|---|
| 健康 | `GET /health` | `{"status":"ok","runtime":"node",...}` |
| 建 session | `POST /v1/sessions` body `{"agent": "<agent_id>", "environment_id": "<env_id>", "title"?: str, "metadata"?: {k:str}}` | 201，session 对象（含 `id` 如 `session_xxx`、`status`、`usage`） |
| 发消息（= 提交执行） | `POST /v1/sessions/{sid}/events` body `{"events":[{"type":"user.message","content":[{"type":"text","text":"..."}]}]}` | 200 `{"data":[...]}`；**支持 header `Idempotency-Key`** |
| 查 session | `GET /v1/sessions/{sid}` | `{"id","status":"rescheduling|running|idle|terminated","usage":{"input_tokens","output_tokens"},"agent":{...},"environment_id",...}` |
| 查事件 | `GET /v1/sessions/{sid}/events` | `{"data":[event...],"next_page"}`；`order`、`limit`、`page` 可传 |
| 取消/中断 | `POST /v1/sessions/{sid}/events` body `{"events":[{"type":"user.interrupt"}]}` | 200（**P0 未实测此条，属推理；如真库演练失败就当「能力未知」记录，不要伪造）** |
| 列 session | `GET /v1/sessions` | `{"data":[...]}`（可带 `include_archived`） |
| 建 env | `POST /v1/environments` body `{"name":..., "config":{"type":"cloud"}}` | 201 |
| 建 agent | `POST /v1/agents` body `{"name","model","system","tools":[...]}` | 201 |
| 建 model card | `POST /v1/oma/model_cards` | 201 |

**事件类型（P0 实测，session events）**：
`user.message` → `session.status_running` → `span.model_request_start` → `agent.thinking` →
`agent.tool_use{name,input}` → `user.tool_result` → `agent.tool_result` →
`agent.message{content:[{type:"text",text}]}` → `span.model_request_end{model_usage:{input_tokens,output_tokens,is_error}}` →
`session.usage{usage:{input_tokens,output_tokens}}` → `session.status_idle{stop_reason:{type:"end_turn"}}`
失败：`session.error{error:{type,message,retry_status:{type:"retrying"|"exhausted"}}}`

**判定「一次执行」的结果**（适配器要自己从 session 状态 + 事件推导）：
- `session.status == "running"` / `"rescheduling"` → running
- `session.status == "idle"` 且最后是 `session.status_idle.stop_reason.type=="end_turn"` → completed；
  output 取**最后一条 `agent.message` 的文本**
- `session.error` 且 `retry_status.type=="exhausted"` → failed（error_code 如 `OPENMA_SESSION_ERROR`）
- `session.status == "terminated"` → failed（或 cancelled，按有无 user.interrupt 判定；拿不准就按 failed）
- 无 `runtime_execution_id`/还没发过 message → 交给 Dispatcher 的 existing 逻辑

## 四、要建的东西

### 4.1 `cfap/openma_adapter.py` —— `OpenMAAdapter(RuntimeAdapter)`

必须实现 RuntimeAdapter 的 6 个方法 + 可选（list_events/get_usage）：

```python
class OpenMAAdapter(RuntimeAdapter):
    def __init__(self, base_url="http://localhost:8787", *, timeout_s=30,
                 default_agent_id=None, default_environment_id=None,
                 transport=None, ...): ...
```

- **transport 可注入**（默认 urllib）→ 单测用 fake transport（**不联网**），"真"路径走 HTTP
- `health_check() -> bool`：GET /health，超时/异常返回 False
- `create_session(request) -> {"runtime_session_id": ..., ...}`：
  - request 里含 task/execution 信息（见 Dispatcher `_build_start_request`：字段有 task_id/task_code/execution_id/execution_code/idempotency_key/agent_id/model_id/executor_id/title/description/task_type/timeout_seconds/execution_config/metadata/input_snapshot）
  - **取 OpenMA agent / env**：`request["execution_config"].get("openma_agent")` → 否则 `default_agent_id`；
    `execution_config.get("environment_id")` → 否则 `default_environment_id`。缺则抛 `ValidationError`（写清缺哪个）
  - **幂等**：建 session 时把 `metadata={"cfap_execution_id": str(execution_id), "cfap_task_id": str(task_id)}` 写进去；
    `create_session` 先 `GET /v1/sessions` 列表按 metadata 找已有 → 有就复用（防「已接受但响应丢失」重复建）。
    （列表可能被分页，简单做：扫第一页 + `include_archived=true` 也看；找不到就新建）
  - `title` 用 `request.get("title")`（截断到 64 字？看 OpenMA 有无长度限制——不知道就只传原值）
- `start_execution(request) -> {"runtime_execution_id": ...}`：
  - `request` 里要带 runtime_session_id（Dispatcher 不会给——**所以 adapter 要自己记住**，
    `create_session` 返回的 session id 存到内部 dict：`{execution_id: session_id}`，或从 request 参数取）
  - **实现选择自己定**：把 `runtime_session_id` 也放进 `start_execution(request)` 的 request 字段（改 Dispatcher `_build_start_request` 带上 execution 已存的 runtime_execution_id）；
  - 向 session 发 `user.message`（content 取 request 的 title/description，拼一句话即可，例如 `title + "\n" + description`；空就 `title`）
  - 返回 `{"runtime_execution_id": <session_id>}` —— **runtime_execution_id 就用 session_id**（一 execution 一 session，
    `agent_sessions` 表有 `execution_id`→`runtime_session_id` 的映射）
  - 给 `POST events` 带 `Idempotency-Key: request["idempotency_key"]`（如果 OpenMA 支持）
- `get_execution(runtime_execution_id) -> {"status": "running|completed|failed|cancelled", "output":..., "error":..., "error_code":...}`：
  - GET session（拿 status）+ GET events（找 agent.message / session.status_idle / session.error）
  - 按 §三「判定」推导 status
  - 返回 dict 里**必须**含 `status`（Dispatcher `_apply_runtime_result` 只认它）
- `get_session(runtime_session_id) -> dict`
- `cancel_execution(runtime_execution_id) -> dict`：发 `user.interrupt` 事件；失败返回错误 dict（不要炸）
- `list_events(runtime_execution_id, cursor=None) -> list`（事件原始 dict 列表）
- `get_usage(runtime_execution_id) -> dict`：从 `session.usage` 事件（或 session.usage 字段）读 input_tokens/output_tokens
  → `{"input_tokens":..., "output_tokens":..., "usage_source":"runtime_reported"}`
- **`capabilities() -> dict`（CFAP-03 §5.4 RuntimeCapabilities）**：固定 dict 字段：
  `session_create=True, execution_submit=True, execution_cancel=?（真实测过才 True，没测就 False）, execution_query=True,
   event_stream=True, event_polling=True, usage_reporting=True, execution_resume=False, workspace_persistence=None, sandbox_support=True`
  （P0 已验的照填；未验的写 False/None，**不许编**）
- **错误转换**：HTTP 错误（4xx/5xx）、连接错误、超时 → 抛 `cfap.errors` 里的类型（如 `RuntimeUnavailable` 新建一个 →
  需要加进 `cfap/errors.py`）或返回失败 dict，按 Dispatcher 既有处理。**别把 urllib 异常裸抛上去**。

### 4.2 `agent_sessions` 映射（cfap/repo/agent_sessions.py + 或写进 adapter）

CFAP-02 §3.4 的 `agent_sessions` 表已存在但**没 repo**。补一个最小 repo：
`insert_agent_session(conn, *, task_id, execution_id, agent_id, runtime_session_id, session_status="active", ...)` +
`get_agent_session_by_execution(conn, execution_id)`。
由 Dispatcher（或 adapter 回调）在 start 成功后写入映射。
**不要求**与 adapter 强耦合——Dispatcher 在 `_start_execution` 成功拿到 runtime_execution_id 之后调用即可（可注入回调或直接在 Dispatcher 里 import）。

### 4.3 Dispatcher CLI 接 `--adapter openma`

`cfap/dispatcher.py` 的 `_build_parser()` 里 `--adapter` 现在 `choices=["stub"]` → 加 `"openma"`：
- `--adapter openma`：构造 `OpenMAAdapter(...)`，新增参数：
  `--openma-url`（默认 `http://localhost:8787`，或 env `CFAP_OPENMA_URL`）、
  `--openma-agent`（默认 None）、`--openma-env`（默认 None）
- 保留 `--adapter stub` 默认行为

### 4.4 测试

`tests/test_cfap_openma_adapter.py`：
- 用 **fake transport**（不联网）测：create_session（含 metadata 幂等复用）、start_execution（发 user.message、Idempotency-Key）、
  get_execution 的 4 种判定（running/idle→completed/failed/terminated）、cancel_execution、list_events、get_usage
- `capabilities()` 字段齐全（CFAP-03 §5.4 的 10 个字段名）
- 错误转换（HTTPError → 预期异常；连接失败 → health_check False）
- **不联网**：所有测试用 fake transport

`tests/test_cfap_dispatcher.py` 可加：`--adapter openma` 的 parser 选项测试（不启动真 HTTP）。

## 五、真库端到端演练（必须做，输出贴进报告）

用 `~/venvs/cfap/bin/python - <<'EOF'` 直接在真库 + 真 OpenMA 跑：
1. 用已有 env `env_Nz5bcrx8sPIcNjJT10Fj0`、agent `agent_P2jXKAhrt0MwxwGdg2yb9`
2. `TaskManager.create_task(... execution_config={"openma_agent": "agent_P2jXKAhrt0MwxwGdg2yb9", "environment_id": "env_Nz5bcrx8sPIcNjJT10Fj0"})` + `submit_task`
3. `Dispatcher(conn, adapter=OpenMAAdapter(default_agent_id=..., default_environment_id=...), owner_id="p2-drill")` → `dispatch_once()`
4. 等 OpenMA 跑完（**本地 Ollama CPU 推理单 turn 2-4 分钟**，要轮询 `dispatch_once()` 直到 task terminal，或隔 30-60s 调一次；**别设太短超时**）
5. 看 `task.status` → `completed`，`execution.status` → `completed`，`output` 有内容
6. 把这个 task 的 task_code 和结果贴出来

**注意**：
- 演练用的 task 留在库里无害（训练/演练痕迹），**不要删**；命名 `p2-drill-*`
- Ollama 冷加载模型可能要 140s+（P0 记录）；超时参数给足（task.timeout_seconds 可设 600）

## 六、红线

1. 只改 `cfap/`（新 openma_adapter.py、dispatcher.py 小改、errors.py、repo/agent_sessions.py）+ 新增测试文件
2. **不改** `scripts/`、既有非 cfap 测试、`001_init.sql`（schema 不动）
3. 不引入新依赖（**无 requests**，用 `urllib.request`）
4. 不 commit/push；不碰 git
5. 不伪造能力（capabilities 未验的写 False/None）
6. 不硬编码 DSN / OpenMA agent id 到代码默认（走参数或 env；测试里可写常量）
7. 不联网（测试）；真库演练允许访问 localhost:8787 与 localhost:11434

## 七、交付报告

1. 新增/改动文件清单（路径 + 行数）
2. 测试结果（多少条、过/败）
3. 真库演练输出（task_code、task.status、execution.status、output 摘要）
4. CFAP-05 §5.2 P2 checklist 逐项对照（哪项做了 / 哪项没做 / 为什么）
5. 偏差与取舍（特别是：runtime_execution_id 用什么值、幂等怎么查已有 session、cancel 是否实测、capabilities 取值依据）
