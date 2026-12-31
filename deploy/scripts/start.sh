#!/usr/bin/env bash
# 启动 CFAP 本机部署：确保 PostgreSQL 容器运行 → 执行迁移 → 后台启动 Dispatcher。
#
# 用法：
#   deploy/scripts/start.sh
#
# 说明（务实范围）：
# - 复用现有 cfap-postgres 容器（存在则 docker start，不存在才创建，端口 55440）；
#   **不会** stop / rm 任何现有容器。
# - 启动 Dispatcher：`python -m cfap.dispatcher --adapter openma ...`，
#   后台运行，PID 写入 deploy/run/dispatcher.pid，日志追加到 deploy/logs/dispatcher.log。
# - 需要环境变量 CFAP_DATABASE_URL（或 deploy/.env）；新建容器时还需要 CFAP_PG_PASSWORD。
# - OpenMA 是外部服务（本机 ~/opt/openma :8787），本脚本不负责启动它。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

ensure_python
require_cmd docker
require_cmd flock

# 1) 确保 PostgreSQL 容器运行（绝不 rm / 不覆盖数据卷）
if container_running; then
    echo "[cfap] PostgreSQL 容器 $PG_CONTAINER 已在运行"
elif container_exists; then
    echo "[cfap] 启动已存在的容器 $PG_CONTAINER（保留原数据卷）"
    docker start "$PG_CONTAINER" >/dev/null
else
    # 已有 Compose 管理的 cfap-postgres 时拒绝再创建一个本地容器（避免双实例/错库）
    compose_container="$(compose_pg_container || true)"
    if [[ -n "$compose_container" && "$compose_container" != "$PG_CONTAINER" ]]; then
        echo "[cfap] 检测到 Compose 管理的 PostgreSQL 容器: $compose_container" >&2
        echo "[cfap] 拒绝创建重复的本地容器 $PG_CONTAINER（会导致两套环境数据分叉）" >&2
        echo "[cfap] 请改用 docker compose -f deploy/compose.yaml 管理该环境，" >&2
        echo "[cfap] 或显式设置 CFAP_PG_CONTAINER=$compose_container 与 CFAP_PG_PORT=55450" >&2
        exit 1
    fi
    if [[ -z "${CFAP_PG_PASSWORD:-}" || "${CFAP_PG_PASSWORD}" == CHANGE_ME* ]]; then
        echo "[cfap] 需要创建新容器：请在 deploy/.env 或环境变量设置 CFAP_PG_PASSWORD" >&2
        exit 1
    fi
    echo "[cfap] 创建容器 $PG_CONTAINER（镜像 ${CFAP_PG_IMAGE:-postgres:18-alpine}，端口 $PG_PORT）"
    # PG18 数据卷必须挂 /var/lib/postgresql（不能挂 .../data，否则 entrypoint 报错）
    docker run -d --name "$PG_CONTAINER" \
        --label io.cfap=1 \
        -e "POSTGRES_USER=$PG_USER" \
        -e "POSTGRES_PASSWORD=$CFAP_PG_PASSWORD" \
        -e "POSTGRES_DB=$PG_DB" \
        -p "127.0.0.1:${PG_PORT}:5432" \
        -v "${CFAP_PG_VOLUME:-cfap_pgdata}:/var/lib/postgresql" \
        "${CFAP_PG_IMAGE:-postgres:18-alpine}" >/dev/null
fi

# 1.5) 校验容器的实际端口映射 / 用户 / 库与当前配置一致
mapped="$(docker port "$PG_CONTAINER" 5432 2>/dev/null | head -n 1 || true)"
if [[ -z "$mapped" ]]; then
    echo "[cfap] 无法读取容器 $PG_CONTAINER 的 5432 端口映射（实际：无）；请检查容器配置" >&2
    exit 1
fi
case "$mapped" in
    *":$PG_PORT") ;;
    *)
        echo "[cfap] 容器 $PG_CONTAINER 未映射 127.0.0.1:$PG_PORT（实际：$mapped）；请设置 CFAP_PG_PORT 与之一致" >&2
        exit 1
        ;;
esac
container_env="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$PG_CONTAINER" 2>/dev/null || true)"
container_user="$(printf '%s\n' "$container_env" | sed -n 's/^POSTGRES_USER=//p' | head -n 1)"
container_db="$(printf '%s\n' "$container_env" | sed -n 's/^POSTGRES_DB=//p' | head -n 1)"
if [[ -n "$container_user" && "$container_user" != "$PG_USER" ]]; then
    echo "[cfap] 容器 $PG_CONTAINER 的 POSTGRES_USER=$container_user 与 PG_USER=$PG_USER 不一致；请设置 CFAP_PG_USER=$container_user" >&2
    exit 1
fi
if [[ -n "$container_db" && "$container_db" != "$PG_DB" ]]; then
    echo "[cfap] 容器 $PG_CONTAINER 的 POSTGRES_DB=$container_db 与 PG_DB=$PG_DB 不一致；请设置 CFAP_PG_DB=$container_db" >&2
    exit 1
fi

# 2) 等待数据库就绪（探测真实消费路径：容器内 TCP + 宿主机 127.0.0.1:$PG_PORT）
ready=0
for _ in $(seq 1 60); do
    if docker exec "$PG_CONTAINER" pg_isready -h 127.0.0.1 -p 5432 -U "$PG_USER" -d "$PG_DB" >/dev/null 2>&1 \
        && tcp_probe 127.0.0.1 "$PG_PORT"; then
        ready=1
        break
    fi
    sleep 1
done
if [[ "$ready" -ne 1 ]]; then
    echo "[cfap] PostgreSQL 未就绪（容器 $PG_CONTAINER，端口 127.0.0.1:$PG_PORT）" >&2
    exit 1
fi
echo "[cfap] PostgreSQL 就绪（容器 $PG_CONTAINER，127.0.0.1:$PG_PORT/$PG_DB）"

# 3) 数据库连接串：未显式设置时按本机参数拼接（需要 CFAP_PG_PASSWORD）
if [[ -z "${CFAP_DATABASE_URL:-}" ]]; then
    if [[ -z "${CFAP_PG_PASSWORD:-}" || "${CFAP_PG_PASSWORD}" == CHANGE_ME* ]]; then
        echo "[cfap] CFAP_DATABASE_URL 未设置，且没有可用的 CFAP_PG_PASSWORD；请配置 deploy/.env" >&2
        exit 1
    fi
    if [[ ! "$PG_USER" =~ ^[A-Za-z_][A-Za-z0-9_]*$ || ! "$PG_DB" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
        echo "[cfap] PG_USER/PG_DB 含非法标识符字符（user=$PG_USER, db=$PG_DB）" >&2
        exit 1
    fi
    if [[ ! "$PG_PORT" =~ ^[0-9]+$ ]]; then
        echo "[cfap] PG_PORT 非法: $PG_PORT" >&2
        exit 1
    fi
    # 口令可能含 @ : / # % 等字符，必须 percent-encode 后再拼 DSN
    encoded_pw="$("$PY" -c 'import sys,urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$CFAP_PG_PASSWORD")"
    export CFAP_DATABASE_URL="postgresql://${PG_USER}:${encoded_pw}@127.0.0.1:${PG_PORT}/${PG_DB}"
fi

# 4) 执行数据库迁移（幂等）
echo "[cfap] 执行数据库迁移（幂等）"
cd "$ROOT"
"$PY" -m cfap.migrate

# 5) 启动 Dispatcher（已有进程则跳过）
mkdir -p "$LOG_DIR" "$RUN_DIR"
# 互斥：避免两个 start.sh 同时判定“未运行”而各起一个 Dispatcher
exec 9>"$RUN_DIR/start.lock"
if ! flock -n 9; then
    echo "[cfap] 另一个 start.sh 正在执行（锁 $RUN_DIR/start.lock），退出" >&2
    exit 1
fi
existing_pid="$(dispatcher_pid || true)"
if [[ -n "$existing_pid" ]]; then
    echo "[cfap] Dispatcher 已在运行（pid=$existing_pid），跳过启动"
else
    args=(
        -m cfap.dispatcher
        --adapter openma
        --openma-url "$OPENMA_URL"
    )
    [[ -n "${CFAP_OPENMA_AGENT:-}" ]] && args+=(--openma-agent "$CFAP_OPENMA_AGENT")
    [[ -n "${CFAP_OPENMA_ENV:-}" ]] && args+=(--openma-env "$CFAP_OPENMA_ENV")
    echo "[cfap] 启动 Dispatcher（日志 $LOG_FILE）"
    # 9>&- ：不把 start.lock 的 fd 继承给长期运行的 Dispatcher，否则锁永不释放
    nohup "$PY" "${args[@]}" >>"$LOG_FILE" 2>&1 9>&- &
    dispatcher_pid_started=$!
    echo "$dispatcher_pid_started" >"$PID_FILE"
    # 轮询几秒确认没有立即崩溃（zombie 视为已死；单次 1s 采样太脆弱）
    startup_ok=1
    for _ in $(seq 1 10); do
        sleep 0.5
        if ! pid_alive "$dispatcher_pid_started"; then
            startup_ok=0
            break
        fi
    done
    if (( startup_ok == 0 )); then
        echo "[cfap] Dispatcher 启动失败（进程已退出），请查看日志: $LOG_FILE" >&2
        tail -n 20 "$LOG_FILE" >&2 || true
        rm -f "$PID_FILE"
        exit 1
    fi
    echo "[cfap] Dispatcher 已启动（pid=$dispatcher_pid_started）"
fi

echo "[cfap] 启动完成。可执行 deploy/scripts/health.sh 验证健康状态。"
