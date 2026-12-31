# CFAP 部署与运维说明（P5）

> 对应 CFAP-01 §8、CFAP-04（部署 / 监控 / 备份）、CFAP-05 §8.2–§8.4。

## 1. 部署范围

| 组件 | 部署方式 | 说明 |
|---|---|---|
| PostgreSQL（控制平面） | Docker 容器 `cfap-postgres` / Compose | 现有本机实例 `127.0.0.1:55440`，数据在容器卷中 |
| Dispatcher | 宿主机进程（start.sh）或 Compose 容器 | `python -m cfap.dispatcher --adapter openma` |
| OpenMA | **外部** Node 服务（`~/opt/openma`，`:8787`） | 不在本仓库容器化，按 `skills/openma-selfhost/SKILL.md` 启动 |
| Ollama | **外部** 本机服务（`:11434`） | 由 OpenMA Model Card 的 `base_url` 调用，CFAP 不直接调用 |
| OpenSandbox | **外部** 本机服务（`:8095`） | 健康检查纳入 `health.sh`，OpenMA 沙箱执行使用 |
| 备份 | `deploy/scripts/backup.sh` / `restore.sh` | 不安装 cron；由外部调度器按需调用 |

## 2. 目录结构

```text
cfap/                        控制平面源码（P1–P4 + P5 observability/monitoring/backup）
config/                      定价等配置（config/pricing.yaml 等）
deploy/
  compose.yaml               独立 Compose 项目（project: cfap-deploy，端口 55450，不碰 55440）
  Dockerfile                 Dispatcher 镜像（安装 psycopg 运行时依赖）
  docker-entrypoint.sh       容器入口：构造 DSN → migrate → dispatcher
  requirements.txt           容器运行依赖（psycopg）
  .env.example               环境变量模板（仅占位值，无密钥）
  .gitignore                 忽略 deploy/.env / logs/ / run/ / backups/
  README.md                  本文件
  scripts/
    common.sh                公共变量 / .env 加载 / 容器与进程探测
    start.sh                 确保 PG 容器 → 迁移 → 后台启动 Dispatcher
    stop.sh                  优雅停止 Dispatcher（可选 --with-postgres，不删容器/卷）
    status.sh                查看容器 / Dispatcher / 端口 / 最近日志
    health.sh                健康检查（PG / OpenMA / OpenSandbox / Ollama / Dispatcher）
    backup.sh                PostgreSQL + OpenMA + 配置 + 产物备份
    restore.sh               恢复脚本（默认只 dry-run，需 --execute 才真正恢复）
  logs/                      运行日志（gitignore；当前为空目录，start.sh 写入 dispatcher.log）
  run/                       PID 文件（gitignore）
backups/                     备份输出根目录（gitignore，仅保留 backups/.gitignore）
tests/                       unittest（test_cfap_*.py）
```

数据目录规划：
- PostgreSQL 数据：容器卷（现有 `cfap-postgres` 的卷；compose 新环境用 `cfap-deploy_pgdata`）
- 运行日志：`deploy/logs/`（可配 `CFAP_LOG_FILE`；容器内输出到 stdout）
- 备份：`backups/`（`CFAP_BACKUP_DIR` 可覆盖）
- 数据目录：`data/`（默认，监控磁盘用量；当前项目未使用持久化文件存储，预留）
- OpenMA 原生数据：`~/opt/openma/apps/main-node/data/oma.db`（SQLite，只读备份）

## 3. 首次配置

```bash
cp deploy/.env.example deploy/.env
chmod 600 deploy/.env
# 编辑 deploy/.env：把 CHANGE_ME_* 替换为真实值（口令/密钥绝不入仓）
```

当前开发环境（已有 `cfap-postgres`，端口 55440）可以只设置：

```bash
export CFAP_DATABASE_URL='postgresql://cfap:<真实口令>@127.0.0.1:55440/cfap'
```

环境变量分组：
- 基础：`CFAP_ENV`、`CFAP_LOG_LEVEL`、`CFAP_LOG_FORMAT`（text/json）、`CFAP_LOG_FILE`
- 数据库：`CFAP_DATABASE_URL`、`CFAP_PG_CONTAINER/USER/DB/PORT/HOST_PORT/PASSWORD`
- Runtime：`CFAP_OPENMA_URL`、`CFAP_OPENMA_AGENT`、`CFAP_OPENMA_ENV`
- 模型：`OLLAMA_BASE_URL`、`CFAP_DEFAULT_MODEL`、`CFAP_DEFAULT_CURRENCY`
- Sandbox：`CFAP_SANDBOX_URL`
- Dispatcher：`CFAP_DISPATCHER_POLL_INTERVAL_S`、`CFAP_DISPATCHER_MAX_CONCURRENCY`、
  `CFAP_DISPATCHER_MAX_CONCURRENCY_PER_AGENT/MODEL`、`CFAP_DISPATCHER_LEASE_TTL_MS`、
  `CFAP_DISPATCHER_DRY_RUN`、退避参数
- 治理：`CFAP_GLOBAL_BUDGET`、`CFAP_COST_ALERT_EXECUTION`、`CFAP_APPROVAL_TIMEOUT_SECONDS`
- 监控告警阈值：`CFAP_ALERT_*`
- 备份：`CFAP_BACKUP_DIR`、`CFAP_OPENMA_DB`、`CFAP_BACKUP_KEEP_DAYS`（提示用）

密钥管理要求（CFAP-04 §4.3）：
- `deploy/.env` 权限 `600`，不提交 Git（`deploy/.gitignore` 已忽略）
- `.env.example` 只放占位值
- 日志统一脱敏（`cfap.observability.redact`）：password / secret / api_key / *_token / DSN 口令 / Bearer
- 不同环境使用不同密钥；支持轮换与撤销

## 4. 启动 / 停止 / 状态 / 健康检查

```bash
# 启动：确保 PG 运行 → 迁移 → 后台启动 Dispatcher
deploy/scripts/start.sh

# 状态
deploy/scripts/status.sh

# 健康检查（✅/❌ 汇总；退出码 0 = 必需项全绿）
deploy/scripts/health.sh
deploy/scripts/health.sh --no-dispatcher     # 不要求 Dispatcher 在跑
deploy/scripts/health.sh --strict-ollama     # Ollama 不可用也计失败

# 优雅停止（默认只停 Dispatcher，不动 PostgreSQL）
deploy/scripts/stop.sh
deploy/scripts/stop.sh --with-postgres       # 额外 docker stop（不 rm、不删卷；未标记 io.cfap=1 的容器需确认）
deploy/scripts/stop.sh --force               # 超时后 SIGKILL（不推荐：运行中 Agent 不能视为已取消）
```

> 安全护栏：`start.sh` 创建的容器带 `io.cfap=1` 标签；`stop.sh --with-postgres`
> 对未标记容器（可能是共享/既有容器）会要求交互确认（或 `CFAP_STOP_FOREIGN_POSTGRES=YES`）。
> `dispatcher_pid` 会校验 `/proc/<pid>/cmdline` 与脚本 `--once/--health-check` 排除项，
> 不会误杀被复用 PID 的无关进程，也不接受 PID 文件中的 `0`。

启动顺序（CFAP-04 §3.3）：PostgreSQL → 等待健康 → 迁移 → OpenMA（外部）→ Dispatcher。
停止顺序（CFAP-04 §3.4）：停止 Dispatcher 领取新任务 → 等待当前轮结束 → 停 Event Worker/API →
（可选）停 OpenMA/PostgreSQL。

> 注意：`start.sh` 复用现有 `cfap-postgres` 容器，不会 `stop`/`rm` 或重建数据卷。

## 5. Docker Compose（可选：一套独立环境）

`deploy/compose.yaml` 只负责起一套**新的**部署（project 名 `cfap-deploy`）：
- `cfap-postgres`：`postgres:18-alpine`，映射 `127.0.0.1:55450:5432`，卷 `cfap-deploy_pgdata`
  （PG18 数据卷挂在 `/var/lib/postgresql`，不是 `.../data`）
- `cfap-dispatcher`：镜像由 `deploy/Dockerfile` 构建（安装 psycopg），只读挂载仓库源码；
  `docker-entrypoint.sh` 用容器专用变量 `CFAP_DISPATCHER_DATABASE_URL`（或 `CFAP_PG_*`
  构造 DSN）先执行 `python -m cfap.migrate`，再把 `CFAP_OPENMA_AGENT`/`CFAP_OPENMA_ENV`
  显式转成 `--openma-agent`/`--openma-env` 后启动 Dispatcher
- 容器访问宿主机 OpenMA 使用独立变量 `CFAP_OPENMA_CONTAINER_URL`（默认
  `http://host.docker.internal:8787`），不会复用宿主 `.env` 的 `CFAP_OPENMA_URL=127.0.0.1`

```bash
# 只校验语法（不会启动/修改任何容器）
docker compose -f deploy/compose.yaml config -q

# 如确需另起一套（会创建新容器/新卷/新端口，不影响现有 cfap-postgres:55440）
cp deploy/.env.example deploy/.env   # 替换占位口令
docker compose -f deploy/compose.yaml --env-file deploy/.env up -d

# 停止新环境（不要加 -v，避免删除新卷数据）
docker compose -f deploy/compose.yaml down
```

说明：
- 本文件**不设置** `container_name`，因此不会与现有 `cfap-postgres` 冲突；端口用 55450。
- **不要**对本文件执行 `docker compose down -v`，也不要对现有 `cfap-postgres` 执行 stop/rm。
- OpenMA / Ollama / OpenSandbox 是外部服务，不容器化；容器内通过
  `host.docker.internal`（`extra_hosts: host-gateway`）访问宿主机 `:8787`。
- `cfap-event-worker` 容器块当前为注释预留（P1–P4 的 EventWorker 由调用方/对账循环驱动，
  暂无独立常驻 CLI）；启用前请先确认入口。

## 6. 监控与日志

统一日志配置（`cfap/observability.py`）：
- 环境变量：`CFAP_LOG_LEVEL`（DEBUG/INFO/WARNING/ERROR）、`CFAP_LOG_FORMAT`（text/json）、
  `CFAP_LOG_FILE`
- 日志通道（service 字段）：`cfap-dispatcher`、`cfap-runtime`、`cfap-event-worker`、
  `cfap-model`、`cfap-cost`、`cfap-security`、`cfap-api`（预留）、`cfap-backup`、`cfap-monitoring`
- JSON 格式统一字段：`timestamp / level / service / logger / event / message` +
  可选 `request_id / task_id / execution_id`
- API 日志：仓库当前没有独立 HTTP API 进程（CFAP API 尚未实现），
  `cfap.observability.log_api_request()` 已预留为 API 层统一入口，不伪造不存在的请求日志。
- Security 日志：审批请求/决定通过 `cfap.security` 记录（`log_security_event`）。

监控与告警（`cfap/monitoring.py`）：
```bash
export CFAP_DATABASE_URL='postgresql://cfap:<口令>@127.0.0.1:55440/cfap'

python -m cfap.monitoring health     # ✅/❌ 健康清单（退出码只反映必需服务；Ollama 可选）
python -m cfap.monitoring metrics    # 任务积压/状态分布/成本/磁盘/失败事件
python -m cfap.monitoring alerts     # 告警列表（有 critical 告警退出码 1；可选服务为 warning）
python -m cfap.monitoring all        # health + metrics + alerts（JSON）
```

> `health.sh` 与 `cfap.monitoring` 判定规则一致：任意 2xx + 明确 `status ∈ {ok,healthy,up}`，
> curl 使用 `--noproxy` 绕过本机回环代理；`--json` 输出对控制字符/引号/反斜杠做了 JSON 转义。

指标内容：
- 服务健康：PostgreSQL（SELECT 1）/ OpenMA（`OpenMAAdapter.health_check`）/ OpenSandbox `/health`（+ Ollama `/api/tags`）
- 任务积压：`queued`、`running`、状态分布（SQL `GROUP BY status`）
- 执行与事件：执行状态分布、未处理事件数、最近失败事件 / 失败任务（24h）
- 租约与审批：active / stale 租约数、pending 审批数
- 成本：今日 / 本周汇总（`CostManager.generate_cost_report`，UTC 口径）
- 磁盘：`CFAP_DATA_DIR`、`CFAP_BACKUP_DIR` 的 `shutil.disk_usage`（不存在时取最近存在父目录）

告警（只返回 list[dict] + 写 warning/error 日志，**不做外部推送**）：
`service_unavailable:*`、`task_backlog_high`、`task_failure_rate_high`、
`execution_failure_rate_high`、`daily_cost_exceeded`、`disk_usage_high:*`、`stale_leases`、
`unprocessed_events_high`、`recent_failures`。阈值通过 `CFAP_ALERT_*` 配置。

## 7. 备份与恢复

```bash
# 完整备份 → backups/{postgres,openma,config,artifacts,manifests}/
deploy/scripts/backup.sh
# 或只备份部分分量
deploy/scripts/backup.sh --components postgres,config

# 查看备份清单
ls -la backups/manifests/; cat backups/manifests/manifest_<时间戳>.json

# 恢复演练（默认 dry-run；--execute 才真正写库；默认拒绝覆盖当前生产库）
deploy/scripts/restore.sh backups/postgres/cfap_<ts>.sql --target-db cfap_restore_test
deploy/scripts/restore.sh backups/postgres/cfap_<ts>.sql --target-db cfap_restore_test --execute
# 生产恢复：需要 --execute --force，并需交互确认（或 CFAP_RESTORE_CONFIRM=YES）；
# 执行前必须先 stop.sh 停掉 Dispatcher
deploy/scripts/stop.sh
deploy/scripts/restore.sh backups/postgres/cfap_<ts>.sql --target-db cfap --execute --force
# 清理演练临时库
~/venvs/cfap/bin/python -m cfap.backup drop-database cfap_restore_test

# OpenMA SQLite 恢复（默认拒绝覆盖原库）
deploy/scripts/restore.sh backups/openma/oma_<ts>.db --openma-target /tmp/oma_restore.db --execute
```

恢复安全护栏：
- `--target-db` 与 `--openma-target` 不能同时给出；`--dry-run` 与 `--execute` 不能混用；
  `--force` 仅可与 `--execute` 一起使用（dry-run 预览不需要、也不接受 `--force`）。
- 生产库保护以 `CFAP_PG_DB`（脚本解析出的 `$PG_DB`）为准、大小写不敏感；
  `restore_postgres(force=True)` 才会在显式 `--force` 下删除/重建生产库。
- `--execute` 恢复前要求 Dispatcher 已停止；恢复参数会打印 `[cfap]` 计划行。
- 目标库探测失败（psql 返回非 0）按失败处理（`stage=inspect_target`），不会当作 0 张表继续覆盖。

备份说明：
- `backup.sh` 以 `umask 077` 运行并把备份目录收紧为 700；若备份目录位于仓库内会自动确保
  `.gitignore` 存在；stdout 清单同时落盘到 `deploy/logs/backup_manifest_*.json`；
  脚本会校验清单 `status == ok` 且关键分量（默认 `postgres,openma`，可用
  `CFAP_BACKUP_REQUIRED_COMPONENTS` 调整）状态为 `ok`，否则以非 0 退出。
- PostgreSQL：`docker exec cfap-postgres pg_dump -U cfap -d cfap --no-owner --no-privileges --format=plain`
  （宿主机有 `pg_dump` 且 docker 不可用时回退 DSN 方式）。只读，不停止容器。
- OpenMA：`~/opt/openma/apps/main-node/data/oma.db` → 通过 Python `sqlite3.backup()` 只读在线备份
  （失败回退 `shutil.copy2`），不锁业务库。
- 配置：`config/`、`deploy/.env.example`、`deploy/compose.yaml`、`deploy/README.md`
  → tar.gz；**不包含** `deploy/.env` 等真实密钥文件。
- 执行产物：读取 `artifacts.storage_uri`，复制存在的本地文件（`file://` 或绝对路径）；
  无产物时 `status=skipped, reason=no_artifacts`。
- 保留策略：`CFAP_BACKUP_KEEP_DAYS`（默认 14）仅作提示，脚本不自动删除备份；
  建议外部调度器每日执行 `backup.sh` 并将备份复制到异机/离线位置（CFAP-04 §8.2）。
- 定时备份：本仓库**不安装 cron/systemd**；生产由外部调度器调用 `deploy/scripts/backup.sh`。

恢复演练与验收报告见 `plan/cfap/P5-最终验收记录.md`（§备份与恢复演练）。

## 8. 测试

```bash
export CFAP_DATABASE_URL='postgresql://cfap:<口令>@127.0.0.1:55440/cfap'
~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q
# 完整冒烟（起 PG → 迁移 → 测试 → Dispatcher dry-run）
tests/run_cfap_smoke.sh
# 真实端到端（OpenMA :8787 + Ollama，耗时数分钟；默认 skip）
CFAP_E2E_REAL=1 CFAP_E2E_TIMEOUT=900 ~/venvs/cfap/bin/python -m unittest tests.test_cfap_e2e_real -v
# 说明：真实 E2E 默认写入独立数据库 cfap_e2e_test（自动创建 + 迁移），
#       不会污染 cfap 开发库的测试基线；可用 CFAP_E2E_DATABASE_URL / CFAP_E2E_DB_NAME 覆盖。
```

演练记录与证据：`plan/cfap/P5-最终验收记录.md`、`plan/cfap/P5-备份恢复演练记录.md`、`plan/cfap/P5-e2e-evidence.json`；真实 E2E 完整数据归档在独立库 `cfap_p5_e2e_archive`（或 `backups/postgres/cfap_20261231_093825.sql`）。

## 9. 故障排查

| 现象 | 检查 |
|---|---|
| `health.sh` PostgreSQL ❌ | 容器是否运行：`deploy/scripts/status.sh`；`CFAP_DATABASE_URL` 是否设置 |
| OpenMA ❌ | `curl -s http://127.0.0.1:8787/health`；按 `skills/openma-selfhost/SKILL.md` 启动 |
| OpenSandbox ❌ | `curl -s http://127.0.0.1:8095/health`；检查 `~/venvs/opensandbox` server |
| 本机服务走代理连不上 | `cfap.openma_adapter` / `cfap.monitoring` 对 localhost/127.0.0.1 已绕过 `HTTP_PROXY`；`health.sh` 用 curl |
| Dispatcher ❌ | 看 `deploy/logs/dispatcher.log`；确认 `deploy/.env` 与 `CFAP_DATABASE_URL` |
| 备份 PostgreSQL 失败 | `docker ps` 中是否有 `cfap-postgres`；`docker exec cfap-postgres pg_isready` |
| 恢复被拒绝 | 默认拒绝覆盖 `cfap` 库与已有表的库；演练请用 `--target-db cfap_restore_test` |

## 10. 安全要点（CFAP-04 §13）

- 仓储外注入密钥；`.env` 权限 600 且不入仓
- 日志脱敏（`cfap.observability.redact`）覆盖 DSN 口令 / Bearer / api_key / password
- OpenMA 本机 `AUTH_DISABLED=1` 仅限本机验证；生产应启用鉴权并限制网络访问
- 恢复脚本默认 dry-run、默认拒绝覆盖生产库；临时库演练后及时 drop
- 备份文件包含业务数据，需限制目录权限并定期异机/离线保存
