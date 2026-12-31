#!/usr/bin/env bash
# 查看 CFAP 本机部署状态（容器 / Dispatcher / 端口 / 最近日志）。
#
# 用法：deploy/scripts/status.sh
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

# 解析 URL -> "host port"（支持 http/https、省略端口、IPv6 方括号）
parse_url() {
    local raw="$1" scheme="http" rest hostport host port remainder
    if [[ "$raw" == *://* ]]; then
        scheme="${raw%%://*}"
        rest="${raw#*://}"
    else
        rest="$raw"
    fi
    scheme="${scheme,,}"
    hostport="${rest%%/*}"
    if [[ "$hostport" == \[* ]]; then
        host="${hostport%%]*}"
        host="${host#\[}"
        remainder="${hostport#*]}"
        if [[ "$remainder" == :* ]]; then
            port="${remainder#:}"
        fi
    else
        host="${hostport%%:*}"
        if [[ "$hostport" == *:* ]]; then
            port="${hostport##*:}"
        fi
    fi
    if [[ -z "${port:-}" ]]; then
        if [[ "$scheme" == "https" ]]; then
            port=443
        else
            port=80
        fi
    fi
    printf '%s %s\n' "$host" "$port"
}

echo "== CFAP 状态 =="

# PostgreSQL 容器
if ! command -v docker >/dev/null 2>&1; then
    echo "⚠️  未找到 docker，跳过容器状态检查"
elif ! docker_available; then
    echo "⚠️  无法连接 Docker daemon（docker CLI 存在但 daemon 不可用）；无法判断容器 $PG_CONTAINER 状态"
else
    if container_running; then
        state="$(docker inspect -f '{{.State.Status}}' "$PG_CONTAINER" 2>/dev/null || echo running)"
        started="$(docker inspect -f '{{.State.StartedAt}}' "$PG_CONTAINER" 2>/dev/null || echo '?')"
        echo "✅ PostgreSQL 容器: $PG_CONTAINER（$state，started=$started，配置端口 127.0.0.1:$PG_PORT）"
    elif container_exists; then
        state="$(docker inspect -f '{{.State.Status}}' "$PG_CONTAINER" 2>/dev/null || echo unknown)"
        echo "❌ PostgreSQL 容器: $PG_CONTAINER 未运行（status=$state）"
    else
        echo "❌ PostgreSQL 容器: $PG_CONTAINER 不存在"
    fi
fi

# PostgreSQL 端口 / 就绪（容器 running != 端口监听 / DB 可用）
if tcp_probe 127.0.0.1 "$PG_PORT"; then
    echo "✅ PostgreSQL 端口: 127.0.0.1:$PG_PORT 可连接"
else
    echo "❌ PostgreSQL 端口: 127.0.0.1:$PG_PORT 不可连接"
fi
if command -v docker >/dev/null 2>&1 && docker_available && container_running; then
    if docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1; then
        echo "✅ PostgreSQL 就绪: pg_isready -U $PG_USER -d $PG_DB 通过"
    else
        echo "❌ PostgreSQL 未就绪: pg_isready -U $PG_USER -d $PG_DB 失败"
    fi
fi

# Dispatcher
pid="$(dispatcher_pid || true)"
if [[ -n "$pid" ]]; then
    echo "✅ Dispatcher: 运行中（pid=$pid）"
else
    echo "❌ Dispatcher: 未运行"
fi

# 端口监听
for pair in "OpenMA:$OPENMA_URL" "OpenSandbox:$SANDBOX_URL" "Ollama:$OLLAMA_URL"; do
    name="${pair%%:*}"
    url="${pair#*:}"
    host_port="$(parse_url "$url")"
    host="${host_port%% *}"
    port="${host_port##* }"
    if tcp_probe "$host" "$port"; then
        echo "✅ $name 端口: $host:$port 可连接"
    else
        echo "❌ $name 端口: $host:$port 不可连接"
    fi
done

# 最近日志
if [[ -f "$LOG_FILE" ]]; then
    echo "-- Dispatcher 日志最近 5 行（$LOG_FILE）--"
    tail -n 5 "$LOG_FILE" || true
else
    echo "-- 暂无 Dispatcher 日志（$LOG_FILE）--"
fi
