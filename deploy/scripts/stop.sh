#!/usr/bin/env bash
# 优雅停止 CFAP 本机部署。
#
# 用法：
#   deploy/scripts/stop.sh                  # 仅优雅停止 Dispatcher（默认不动 PostgreSQL）
#   deploy/scripts/stop.sh --with-postgres  # 额外优雅停止 cfap-postgres 容器（不删除、不删卷）
#   deploy/scripts/stop.sh --force          # 等待超时后强制 SIGKILL Dispatcher
#
# 说明：默认不停止 PostgreSQL 容器，避免影响现有数据与服务（红线：不 stop/rm 现有容器）。
#       关闭容器也不会删除数据卷；重新启动：deploy/scripts/start.sh。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

WITH_POSTGRES=0
FORCE=0
for arg in "$@"; do
    case "$arg" in
        --with-postgres) WITH_POSTGRES=1 ;;
        --force) FORCE=1 ;;
        -h|--help)
            sed -n '2,12p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "[cfap] 未知参数: $arg" >&2
            exit 2
            ;;
    esac
done

STOP_TIMEOUT="${CFAP_STOP_TIMEOUT:-30}"

stop_one() {
    local pid="$1"
    echo "[cfap] 发送 SIGTERM 优雅停止 Dispatcher（pid=$pid，等待上限 ${STOP_TIMEOUT}s）"
    if ! kill -TERM "$pid" 2>/dev/null; then
        if pid_alive "$pid"; then
            echo "[cfap] 无法向 pid=$pid 发送 SIGTERM（权限不足或进程不可信号），中止" >&2
            return 1
        fi
        return 0
    fi
    local waited=0
    while pid_alive "$pid"; do
        if (( waited >= STOP_TIMEOUT )); then
            if (( FORCE == 1 )); then
                echo "[cfap] 超时未退出，--force 发送 SIGKILL（注意：运行中的 Agent 不能视为已成功取消）" >&2
                if ! kill -KILL "$pid" 2>/dev/null; then
                    if pid_alive "$pid"; then
                        echo "[cfap] 无法向 pid=$pid 发送 SIGKILL（权限不足或进程不可信号）" >&2
                        return 1
                    fi
                    return 0
                fi
                local kill_waited=0
                while pid_alive "$pid"; do
                    if (( kill_waited >= 5 )); then
                        echo "[cfap] pid=$pid 在 SIGKILL 后仍未退出（可能处于不可中断状态），保留 PID 文件" >&2
                        return 1
                    fi
                    sleep 1
                    kill_waited=$((kill_waited + 1))
                done
                return 0
            else
                echo "[cfap] Dispatcher（pid=$pid）在 ${STOP_TIMEOUT}s 内未退出；如确认强制停止请加 --force" >&2
                return 1
            fi
        fi
        sleep 1
        waited=$((waited + 1))
    done
    return 0
}

declare -a pids=()
mapfile -t pids < <(list_dispatcher_pids || true)
if (( ${#pids[@]} > 0 )); then
    if (( ${#pids[@]} > 1 )); then
        echo "[cfap] 警告: 发现 ${#pids[@]} 个 Dispatcher 实例（pid: ${pids[*]}），将全部停止" >&2
    fi
    stop_failed=0
    for pid in "${pids[@]}"; do
        if ! stop_one "$pid"; then
            stop_failed=1
        fi
    done
    if (( stop_failed == 1 )); then
        echo "[cfap] 存在未能停止的 Dispatcher，保留 PID 文件以便排查" >&2
        exit 1
    fi
    rm -f "$PID_FILE"
    echo "[cfap] Dispatcher 已停止"
else
    echo "[cfap] Dispatcher 未运行"
    rm -f "$PID_FILE"
fi

if (( WITH_POSTGRES == 1 )); then
    if container_running; then
        label="$(docker inspect -f '{{index .Config.Labels "io.cfap"}}' "$PG_CONTAINER" 2>/dev/null || true)"
        if [[ "$label" != "1" && "${CFAP_STOP_FOREIGN_POSTGRES:-}" != "YES" ]]; then
            echo "[cfap] 警告: 容器 $PG_CONTAINER 未标记 io.cfap=1，可能是共享/既有容器，停止会影响其他使用方" >&2
            if [[ -t 0 ]]; then
                read -r -p "[cfap] 输入 YES 确认执行 docker stop $PG_CONTAINER: " answer
                if [[ "$answer" != "YES" ]]; then
                    echo "[cfap] 已取消停止容器" >&2
                    exit 1
                fi
            else
                echo "[cfap] 非交互环境如需停止请设置 CFAP_STOP_FOREIGN_POSTGRES=YES" >&2
                exit 1
            fi
        fi
        echo "[cfap] 优雅停止容器 $PG_CONTAINER（docker stop，不删除容器与数据卷）"
        docker stop "$PG_CONTAINER" >/dev/null
        echo "[cfap] 容器 $PG_CONTAINER 已停止"
    else
        echo "[cfap] 容器 $PG_CONTAINER 未运行"
    fi
else
    echo "[cfap] 保留 PostgreSQL 容器运行（默认行为；如需停止加 --with-postgres）"
fi
