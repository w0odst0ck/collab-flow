# CFAP P1-B 任务书：Dispatcher 常驻进程 + Runtime Adapter 抽象 + 并发/超时/重试/恢复

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 先读（必读）：
> - `plan/cfap/CFAP-03-核心模块与接口集成设计-V1.0.md` §4（Dispatcher）、§5（RuntimeAdapter 抽象接口）
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §4.5（调度改造）、§4.6（P1 验收清单）
> - `plan/cfap/CFAP-02-数据模型与任务状态机设计-V1.0.md` §4（状态机）、§5（租约）
> - 现有代码：`cfap/`（P1-A 产物：db/models/state_machine/task_manager/execution_manager/lease_manager/repo）
> - 现有测试：`tests/test_cfap_*.py`（166 个，全过）与 `tests/cfap_test_helpers.py`（测试基类 CfapDBTestCase）

## 一、背景

P1-A 已交付：PostgreSQL 13 表 + 状态机 + TaskManager / ExecutionManager / LeaseManager + 仓储层。
P1-B 要让**队列真正跑起来**：常驻 Dispatcher 消费 `queued` 任务 → 认领租约 → 建 Execution → 调 Runtime → 跟踪状态 →
超时/重试/恢复。**P2 才接 OpenMA**，本段用 `StubRuntimeAdapter`（内存假执行器）跑通调度闭环。

## 二、环境

- PostgreSQL：容器 `cfap-postgres`（**已运行**，127.0.0.1:55440），DSN `postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
  - **代码不得硬编码 DSN**（读 `CFAP_DATABASE_URL`），测试可用 fallback（见 tests/cfap_test_helpers.py 既有约定）
  - 启动检查：`docker ps | grep cfap-postgres`；没起 → `docker start cfap-postgres` 再等 ~15s
- Python：`~/venvs/cfap/bin/python`（3.12，psycopg 3.3.11）
- 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`
- 基线：现有 166 个 cfap 测试全过；**不得引入新的失败**

## 三、要建的东西

### 3.1 `cfap/runtime_adapter.py`（CFAP-03 §5.2 抽象）

按 CFAP-03 §5.2 定义 `RuntimeAdapter(ABC)`：
```python
class RuntimeAdapter(ABC):
    @abstractmethod
    def health_check(self) -> bool: ...
    @abstractmethod
    def create_session(self, request) -> dict: ...
    @abstractmethod
    def start_execution(self, request) -> dict: ...      # 返回 {"runtime_execution_id": ...}
    @abstractmethod
    def get_execution(self, runtime_execution_id) -> dict: ...   # {"status": ..., "output": ..., "error": ...}
    @abstractmethod
    def get_session(self, runtime_session_id) -> dict: ...
    @abstractmethod
    def cancel_execution(self, runtime_execution_id) -> dict: ...
```
（按 CFAP-03 §5 其余方法可选：get_events / get_usage —— 如需自定义，写进报告）

**`StubRuntimeAdapter(RuntimeAdapter)`**：内存假执行器，供 P1 测试与本地演练：
- `start_execution` 生成 `runtime_execution_id`（如 `stub-{uuid}`），记内存表
- 可配置「行为」参数（构造器参数即可）：`auto_complete_after_s` / `fail_next` / `pending_forever` / `raise_on_start` 等，
  便于测超时、失败、重试、恢复
- `get_execution` 按状态返回；`cancel_execution` 置 cancelled

### 3.2 `cfap/dispatcher.py`（CFAP-03 §4）

```python
class Dispatcher:
    def __init__(self, conn, *, adapter, owner_id: str, config: DispatcherConfig): ...
    def dispatch_once(self) -> DispatchResult:     # 一轮：认领→执行→跟踪→对账→超时
    def claim_task(self, task_id) -> TaskLease | None
    def release_lease(self, task_id)
    def renew_lease(self, task_id)
    def handle_timeout(self, execution_id) -> Execution
    def reconcile_execution(self, execution_id) -> Execution
    def start(self)  # 常驻循环入口（可被 stop() 打断）
    def stop(self)
```
(`DispatchResult` 自定义 dataclass：本轮 claimed / started / completed / failed / timed_out / reconciled 数量或列表)

**`DispatcherConfig`**（dataclass，全部给合理默认值，可从 env 或参数覆盖）：
- `poll_interval_s`（默认 1.0）
- `max_concurrency`（全局并发上限，默认 2）
- `max_concurrency_per_agent`（默认 1）
- `max_concurrency_per_model`（默认 2）
- `lease_ttl_ms`（默认 60000）
- `dry_run`（默认 False：只认领不启动 —— 便于观测）

**调度一轮的顺序（必须遵循）**：
1. **过期租约回收**：`LeaseManager.expire_stale()`（只改租约状态）
2. **reconcile**：检查 `dispatching`/`running` 的任务：
   - 有 active lease 且属于自己 → 看 Execution 状态（调 adapter.get_execution）
     - runtime 已完成 → `execution manager` 更新 completed + Task → completed（或 awaiting_approval）
     - runtime 失败 → Execution failed + Task → retry_waiting（或 failed，见 3.4）
     - runtime 仍在跑 → 检查超时（见 3.4）
   - 无 active lease（租约过期/丢失）→ **先对账**（CFAP-03 §4.5）：查该 Task 是否有非终态 Execution
     - 有 → 按 runtime 状态判定：已成功→落 completed；未提交/失败→可重新认领（**不得仅凭租约过期就新建 Execution**）
     - 无 → 任务回到可认领（`queued` 或 `retry_waiting` → `queued`）
3. **认领可运行任务**：取 `queued` 任务，按优先级排序（`priority DESC, created_at ASC`），受并发上限约束
   - 先 `LeaseManager.acquire(task_id, owner_id)`（被 `LeaseHeld` 挤掉就跳过）
   - `TaskManager.transition_task(task_id, "dispatching", lease_token=token, require_lease=True)`
   - **提交前先查该 Task 是否已有非终态 Execution → 有则接管（不新建）**（防重复执行）
   - 建 Execution（`ExecutionManager.create_execution(...)`，幂等键稳定）
   - 调 `adapter.start_execution(...)` → 更新 Execution `submitted`（再 `running`），记 `runtime_execution_id`
   - Task → `running`（lease_token 校验）
4. **超时**：对每个非终态 Execution，`started_at + timeout_seconds`（task.timeout_seconds 优先；无则 executor.timeout_seconds；再无则不判超时）→ `handle_timeout()`
5. **concurrency guard**：本轮结算「全局 / per-agent / per-model」占用，超限不认领新任务

**3.4 重试语义**：
- 失败时任务若 `retry_count < max_retries` → Task `retry_waiting`，否则 `failed`
- `retry_waiting → queued` 的时机：**指数退避**，由 task_events 中最近一次 `retry_waiting` 事件时间计算
  （不需要改 schema —— 从 `task_events` 读时间即可）。backoff 参数进 `DispatcherConfig`（如 base=5s, factor=2, cap=300s）
- 超时也走这条重试路径（error_code 如 `TIMEOUT`）

**3.5 常驻循环**：
- `start()`：循环 `dispatch_once()`，每轮 sleep `poll_interval_s`；收到 `stop()` 或 SIGTERM/SIGINT 时优雅退出（当前轮做完）
- **禁止 cron**；这是常驻进程（CFAP-01 §3.3 / CFAP-05 §4.5「引入 Dispatcher 常驻进程」）
- 单实例安全：多实例靠 `task_leases` 唯一索引 + lease_token 校验，不依赖文件锁

### 3.6 CLI 入口

`cfap/__main__.py` 或 `cfap/cli.py`（选一个，报告里写）：
- `python -m cfap.dispatcher --once`：跑一轮后退出（打印 DispatchResult 摘要）
- `python -m cfap.dispatcher`：常驻（`--poll 1 --max-concurrency 2 --lease-ttl-ms 60000 --owner-id ...`）
- `--health-check`：调 adapter.health_check() 打印结果

（`owner_id` 默认用 `f"dispatcher:{uuid4().hex[:8]}"` 或 hostname+pid；**不要硬编码用户名/路径**）

### 3.7 测试（必须新增）

`tests/test_cfap_dispatcher.py`（重点，覆盖下面全部验收点）+ 需要时 `tests/test_cfap_runtime_adapter.py`：

- 认领：queued 任务被认领 → 状态 dispatching → running；execution 被建且 submitted/running
- 优先级：多个 queued 取优先级高的先
- 并发上限：全局 max_concurrency 生效（第 3 个任务本轮不认领）；per-agent / per-model 上限生效
- 幂等：重复 dispatch_once 不产生第二个 Execution；重复提交（同 idempotency_key）不重复创建
- 租约：认领拿到 token；token 被 `LeaseLost` 后续操作拒绝；租约过期后可被重新认领
- 超时：Stub 永不完成 → 超过 timeout_seconds → handle_timeout → execution failed + task retry_waiting/failed
- 失败重试：stub raise → execution failed → task retry_waiting（retry_count<max_retries）→ 退避到期 → queued
- 恢复：模拟 Dispatcher 重启（新 Dispatcher，owner_id 不同）→ 已 running 的旧任务能被识别/接管，不重复建 Execution
- 租约过期对账：租约过期但 Execution 已在 runtime 成功 → reconcile 落 completed
- 回归保护：`retry_waiting` 任务未到退避时间不被认领

`tests/run_cfap_smoke.sh` 可加一节 dispatcher 冒烟（可选）。

## 四、红线

1. **不改** `scripts/flow-core.py`、`scripts/flow-task-core.py` 等既有 Flow 代码
2. **不改**已通过的 166 个 cfap 测试（可以加新测试文件；如必须改既有测试，报告里说明为什么）
3. 不引入新第三方依赖（psycopg 已有）；不装包
4. 不硬编码 DSN / 密码 / 用户名 / 绝对路径（用 env 或默认值）
5. 不改 schema（**不需要改 001_init.sql**；如确需改，报告里单列说明）
6. 不碰 git（不 commit、不 push）
7. 不联网、不启 cron、不写 systemd unit
8. 不用文件锁做 Dispatcher 互斥（必须用 task_leases）
9. 并发/超时要真做，不能只打日志

## 五、验收（跑通过并写进报告）

- [ ] `~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q` 全过（含原有 166 + 新增）
- [ ] `python -m cfap.dispatcher --once` 在真库上跑一轮不报错（无任务时输出 0 claimed）
- [ ] 真库端到端演练：建 agent/model/executor → create_task → submit_task → dispatcher --once →
      task running（或 completed，取决于 Stub 行为）；再 submit 第二个任务看优先级/并发
- [ ] CFAP-05 §4.6 checklist 逐项对照（多任务排队 / 优先级 / 重启恢复 / 重复提交不重复 / 租约过期对账）

## 六、交付报告

1. 新增/改动文件清单（路径 + 行数）
2. 测试结果（新增几个测试类/方法，通过数）
3. 真库演练输出（`--once` 的打印）
4. 与 CFAP-03 §4 / CFAP-05 §4.5 的对应表（哪条要求 → 哪段代码）
5. 任何偏差 / 取舍 / 不确定点（如重试退避时间源、reconcile 的具体判定）
