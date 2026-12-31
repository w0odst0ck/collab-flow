# CFAP P5 任务书：系统集成与上线（Docker Compose + 监控 + 备份 + 最终端到端验收）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 必读：
> - `plan/cfap/CFAP-05-开发实施与项目验收手册-V1.0.md` §8（P5 清单：8.2 部署 / 8.3 监控与日志 /
>   8.4 备份与恢复 / 8.5 最终系统验收 16 步）
> - `plan/cfap/CFAP-04-部署运维安全与故障恢复设计-V1.0.md`（部署架构、安全、故障恢复）
> - `plan/cfap/CFAP-01-系统架构与技术选型设计-V1.0.md` §8（部署架构：Docker Compose / 目录结构）
> - 现有：`cfap/`（P1-P4 全部模块）；`tests/run_cfap_smoke.sh`；`config/`（pricing.yaml 等）
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL `cfap-postgres`（127.0.0.1:55440）；OpenMA :8787；OpenSandbox :8095
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **578 全过**，不联网）

## 一、背景

P1-P4 已完成：控制平面（PostgreSQL + 状态机 + Task/Execution/Lease Manager + Dispatcher）、
Runtime（OpenMAAdapter + EventWorker）、模型/执行器（ModelRouter）、治理（BudgetGuard/CostManager/ApprovalManager）。
**P5 = 部署交付**：Docker Compose、env 模板、健康检查、启停脚本、日志、备份恢复脚本、**最终端到端 16 步验收**。

## 二、要建的东西

### 2.1 部署（CFAP-05 §8.2 9 项）

目录（CFAP-01 §8.2）：
```
deploy/
  compose.yaml            # Docker Compose（cfap-api? / cfap-dispatcher / cfap-event-worker / cfap-postgres / ...）
  .env.example            # 环境变量模板（**不含密钥**，占位）
  scripts/
    start.sh stop.sh status.sh health.sh
  README.md               # 部署说明（怎么起、怎么验、目录说明）
```

**范围务实**：
- `compose.yaml` 用 **docker compose** 起：`cfap-postgres`（+ 可选 cfap-dispatcher 容器）。
  OpenMA 是外部 Node 服务（本机 `~/opt/openma`），**不要求容器化**——在 compose 里注释说明/或 profile 分离即可。
  **不要为了 P5 重写 OpenMA 部署**。
- 关键：**别破坏现有的 cfap-postgres 容器**（它跑着 55440，数据在里面）。`compose.yaml` 里的 postgres 端口/卷
  要与现有一致或用新端口——**用新的 compose project 名 + 不做破坏性操作**（不要 stop/rm 现有容器）。
  实际上：**只需要 compose 文件存在、语法能校验（`docker compose -f ... config -q`）** + 说明怎么用它起一套新的。
  **不要真的 docker compose up**（会冲突/耗资源）——文档说明即可。
- `deploy/.env.example`：CFAP_DATABASE_URL、CFAP_OPENMA_URL、CFAP_OPENMA_AGENT、CFAP_OPENMA_ENV、
  CFAP_DISPATCHER_*（poll/max-concurrency/lease）、CFAP_GLOBAL_BUDGET、CFAP_APPROVAL_TIMEOUT_SECONDS 等
  （**占位值，无真密钥**）
- `health.sh`：检查 PG 连通（psycopg 或 docker exec 也行）/ OpenMA /health / OpenSandbox /health / 服务状态
  → 打印 ✅❌ 汇总，exit code 反映是否全绿
- `status.sh` / `start.sh` / `stop.sh`：朴素但可用（启动 = 起容器 + 起 dispatcher；停止 = 优雅停）

### 2.2 监控与日志（§8.3 12 项）

- **日志**：`cfap/logging.py` 或 `cfap/observability.py` —— 统一 logger 配置（`CFAP_LOG_LEVEL`、格式、
  文件/控制台）；各模块已有 `logger = logging.getLogger(__name__)`（先确认有没有，没有的补）
- **监控指标查询**：`cfap/monitoring.py`（或并入）——`collect_health()` / `collect_metrics()`:
  - 服务健康：PG / OpenMA / OpenSandbox（用 adapter.health_check）
  - 任务积压：queued 数 / running 数 / 状态分布（SQL）
  - 成本：今日/本周成本汇总（用 CostManager）
  - 磁盘：数据目录/备份目录用量（shutil.disk_usage）
  - 关键故障：最近失败事件 / 失败任务数
  - 返回 dict（JSON 可序列化）
- **告警**：`check_alerts()` → 返回告警列表（如积压 > N、失败率 > X、成本超阈值、磁盘 < 阈值）——
  **不启外部推送**（cron/飞书都不要），只返回 dict / 日志

### 2.3 备份与恢复（§8.4 9 项）

`deploy/scripts/backup.sh` + `restore.sh`（或 `cfap/backup.py`）：
- **PostgreSQL 定时备份**：`pg_dump`（用 `docker exec cfap-postgres pg_dump` 或 psycopg copy）→ 文件到
  `backups/`（**gitignore**）；文件名带时间戳
- **OpenMA 数据备份**：`~/opt/openma/apps/main-node/data/oma.db`（sqlite）拷贝——**只读**，不锁库也行
  （或 `sqlite3 .backup` 若可用；否则 cp + 提示）
- **配置文件备份**：`config/`、`deploy/.env.example`（不含密钥）等
- **执行产物备份**：`artifacts` 表里的 storage_uri 所指（现在可能没有真产物，脚本要能跳过）
- **恢复脚本**：`restore.sh <backup-file>` → 恢复到指定库（**默认不要动 55440 现库**；演示只做 `--dry-run`/说明）
- **演练**：写个 `tests/test_cfap_backup_restore.py` 或脚本演示（**不真动生产库**；
  可用容器内临时库 `CREATE DATABASE cfap_restore_test` → restore → 验证 → drop）

### 2.4 最终系统验收（§8.5 的 16 步）——**这是 P5 的重头**

必须完成**一次真实端到端任务**（用真 OpenMA `:8787` + 真 Ollama）：

1. 创建任务 2. 配置 Agent 3. 选择模型 4. 配置预算 5. 提交任务 6. Dispatcher 认领 7. Runtime 执行 Agent
8. Agent 调用工具 9. Event Worker 接收事件 10. Execution 更新状态 11. Task 更新状态 12. 模型用量记录
13. Cost Ledger 落账 14. 输出产物 15. 用户查询结果 16. 完成人工验收

**实现形式**：写 `tests/test_cfap_e2e_real.py`（或 `scripts/cfap-e2e-real.py`）+ 一份验收报告
`plan/cfap/P5-最终验收记录.md`，**真跑一次**（不是 fake）：
- 用已有 OpenMA agent `agent_P2jXKAhrt0MwxwGdg2yb9`（p0-tool，tools 含 bash）和 env `env_Nz5bcrx8sPIcNjJT10Fj0`
- 建 task（**带 budget_limit**；execution_config 带 openma_agent/environment_id）→ submit → Dispatcher(adapter=OpenMAAdapter)
  → dispatch_once → 等（Ollama 本地推理：**单 turn 2-4 分钟**，要轮询；超时设 600s+）
  → EventWorker.process_pending / reconcile → 看 execution completed / task completed
  → 检查 model_usages / cost_ledger 有没有落账（**若 usage 未落，要在报告里写清是哪个环节没接上**）
  → 输出（execution.output）
  → 人工验收：用 ApprovalManager 建 final_acceptance 审批 → approve → task accepted
- **把 task_code、execution_code、output、用量、成本、审批 id 都写进验收报告**

**若 OpenMA / OpenSandbox 没起**：先起（见 `skills/openma-selfhost/SKILL.md`），
起不来就写进报告（**别伪造**），能用 Stub 做的部分用 Stub。

### 2.5 测试（新增）

`tests/test_cfap_monitoring.py` / `tests/test_cfap_backup_restore.py` / `tests/test_cfap_e2e_real.py`（可选，真环境依赖可 skip）。
**不联网**（除 e2e_real 走 localhost）。

## 三、红线

1. 只改 `cfap/`、`deploy/`（新目录）、`tests/`、`plan/cfap/`
2. **不改** `scripts/`、`001_init.sql`（schema 不动）、既有非 cfap 测试
3. **不要 stop/rm 现有 cfap-postgres 容器**（数据在里面）；compose 文件只写不跑
4. 不引入新依赖；不启 cron / systemd / 常驻进程（**部署脚本可以写，但别真装 cron**）
5. 不 commit/push；不碰 git
6. 原有 578 个 cfap 测试**不得出现新的失败**；新增测试要过
7. 密钥/密码不进仓（.env.example 用占位）

## 四、交付报告

1. 新增/改动文件清单（路径 + 行数）
2. 测试结果（多少条、过/败）
3. CFAP-05 §8.2 / §8.3 / §8.4 逐项对照（9+12+9）
4. **§8.5 的 16 步逐项**：每步做了什么 + 证据（task_code/execution_code/输出/用量/成本/审批）
5. 没做到的部分 + 原因（别伪造）
