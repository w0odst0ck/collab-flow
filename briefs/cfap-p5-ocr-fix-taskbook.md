# CFAP P5 ocr 修复任务书（high 11 + medium 48 = 59 条必须清零）

> 项目根目录 `/home/l/.openclaw/workspace/projects/collab-flow`
> 上一轮 dsh 已交付 P5（deploy/ + monitoring/observability/backup + 38 测试 + 真实 16 步 E2E）。
> OCR 审出 110 条：**high 11 + medium 48 + low 51**。**本任务只修 high/medium 共 59 条**（low 已存档，不动）。
> **完整 findings 原文在 `memory/ocr-cfap-p5-high-medium.md`（762 行）——逐条读，不要只看标题。**
> 环境：`~/venvs/cfap/bin/python`；PostgreSQL `cfap-postgres`（127.0.0.1:55440）
> `CFAP_DATABASE_URL=postgresql://cfap:cfap_local_dev@127.0.0.1:55440/cfap`
> 测试：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q`（基线 **616，skipped=1**，不联网）

## 怎么修

- 先 `grep -n "HIGH\|MEDIUM" memory/ocr-cfap-p5-high-medium.md` 列出全部 59 条，再按文件分组逐条修
- 每条：读原文 → 确认是否属实 → 修（或写明「不修/为什么」）→ 记录到对账表
- **high 必须真修**（11 条都在 deploy/ 脚本和 backup/监控的安全护栏上，是上线阻断项）
- medium 48 条尽量都修；确实不该修的写清理由

## 关键 high 提示（完整原文见 findings）

| 编号 | 位置 | 要点 |
|---|---|---|
| H-99/100 | deploy/compose.yaml | 容器配置问题（看原文：52 / 66-68 行） |
| H-101 | cfap/monitoring.py:700-705 | 看原文 |
| H-102 | deploy/compose.yaml:72-79 | `CFAP_OPENMA_AGENT`/`CFAP_OPENMA_ENV` 注入但 Dispatcher 从不读 → 容器里起不来对 |
| H-103 | cfap/backup.py:749-750 | 「目标已有表就拒绝」「探测失败 = 当成 0 张表」→ 绕过了拒绝（危险） |
| H-104 | cfap/backup.py:702-703 | 护栏比 `DEFAULT_PG_DB` 硬编码，实际库名可配（compose/.env）→ 拦不住真库 |
| H-105 | deploy/scripts/restore.sh:91-94 | 同上（shell 侧依赖硬编码护栏） |
| H-106 | deploy/scripts/restore.sh:96-99 | `--execute` 恢复前没有 Dispatcher 互锁（有长跑写者却在 restore） |
| H-107 | deploy/scripts/health.sh:96 | 健康判定用 substring（`"ok"`）→ `{"ok":false}` 也判 ✅ |
| H-108 | deploy/scripts/start.sh:39 | **PG18 卷挂 `/var/lib/postgresql/data` 是错的**（应 `/var/lib/postgresql`，见 memory/2026-12-30.md） |
| H-109 | deploy/scripts/common.sh:76 | `dispatcher_pid` 接受 `0` → `stop.sh` 里 `kill -TERM 0` 会杀**整个进程组**（危险） |

## 红线

1. 只改 `cfap/`、`deploy/`、`tests/`、`plan/cfap/`
2. 不改 `scripts/`、`001_init.sql`（schema 不动）、既有非 cfap 测试
3. 不引入新依赖；测试不联网
4. 不 commit/push；不碰 git
5. **不要 stop/rm 现有 cfap-postgres 容器**；不要 `docker compose up`
6. 修完重跑：`~/venvs/cfap/bin/python -m unittest discover tests -p "test_cfap_*.py" -q` → **616 全过（skipped=1）**，无新增失败
7. 补测试（新修的护栏尤其要测）

## 交付报告

1. 逐条对账表：59 条 → 已修/未修+理由（编号照 findings 的 [n]）
2. 测试结果
3. 取舍
