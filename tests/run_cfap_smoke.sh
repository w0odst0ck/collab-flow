#!/usr/bin/env bash
# CFAP P1 冒烟脚本：起 PostgreSQL（已起则跳过）→ 执行迁移 → 跑 CFAP 测试。
#
# 用法：
#   tests/run_cfap_smoke.sh            # 只跑 CFAP P1 新增测试（test_cfap_*.py）
#   tests/run_cfap_smoke.sh --all      # 跑完整 tests/ 发现（含既有测试）
#
# 环境变量：
#   CFAP_DATABASE_URL   PostgreSQL DSN（未设置时使用本地开发库 fallback）
#   CFAP_PYTHON         python 解释器（默认 ~/venvs/cfap/bin/python）
#   CFAP_PG_CONTAINER   docker 容器名（默认 cfap-postgres）
#   CFAP_PG_PORT        容器映射端口（默认 55440）

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${CFAP_PYTHON:-$HOME/venvs/cfap/bin/python}"
CONTAINER="${CFAP_PG_CONTAINER:-cfap-postgres}"
PG_PORT="${CFAP_PG_PORT:-55440}"

# 仅测试脚本允许 fallback 到本地开发库 DSN；cfap/ 生产代码只从环境变量读取
export CFAP_DATABASE_URL="${CFAP_DATABASE_URL:-postgresql://cfap:cfap_local_dev@127.0.0.1:${PG_PORT}/cfap}"

RUN_ALL=0
for arg in "$@"; do
    case "$arg" in
        --all) RUN_ALL=1 ;;
        -h|--help)
            sed -n '2,15p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "[cfap-smoke] 未知参数: $arg" >&2
            exit 2
            ;;
    esac
done

cd "$ROOT"

if [[ ! -x "$PY" ]]; then
    echo "[cfap-smoke] 找不到 python 解释器: $PY（可用 CFAP_PYTHON 指定）" >&2
    exit 1
fi

echo "[cfap-smoke] 1/4 检查 PostgreSQL 容器 ${CONTAINER}（端口 ${PG_PORT}）"
if command -v docker >/dev/null 2>&1; then
    if docker ps --format '{{.Names}}' 2>/dev/null | grep -qx "$CONTAINER"; then
        echo "  容器已在运行，跳过启动"
    else
        if docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$CONTAINER"; then
            echo "  容器存在但未运行，docker start"
            docker start "$CONTAINER" >/dev/null
        else
            echo "  容器不存在，docker run 创建 postgres:18-alpine"
            docker run -d --name "$CONTAINER" \
                -e POSTGRES_USER=cfap \
                -e POSTGRES_PASSWORD=cfap_local_dev \
                -e POSTGRES_DB=cfap \
                -p "127.0.0.1:${PG_PORT}:5432" \
                postgres:18-alpine >/dev/null
        fi
    fi
else
    echo "  未找到 docker，直接使用 CFAP_DATABASE_URL 指定的 PostgreSQL"
fi

echo "  等待数据库可连接..."
ready=0
for _ in $(seq 1 30); do
    if "$PY" -c "from cfap import db; c = db.connect(); c.close()" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 1
done
if [[ "$ready" -ne 1 ]]; then
    echo "[cfap-smoke] 无法连接 PostgreSQL（请检查环境变量 CFAP_DATABASE_URL 指向的主机/端口 ${PG_PORT} 与容器 ${CONTAINER} 状态；DSN 含口令，不回显）" >&2
    exit 1
fi
echo "  数据库可连接"

echo "[cfap-smoke] 2/4 执行迁移（幂等，可重复执行）"
"$PY" -m cfap.migrate

echo "[cfap-smoke] 3/4 运行测试"
if [[ "$RUN_ALL" -eq 1 ]]; then
    "$PY" -m unittest discover tests -q
else
    "$PY" -m unittest discover -s tests -p 'test_cfap_*.py' -q
fi

echo "[cfap-smoke] 4/4 Dispatcher CLI 冒烟（--once --dry-run）"
"$PY" -m cfap.dispatcher --once --dry-run --owner-id cfap-smoke

echo "[cfap-smoke] 全部通过"
