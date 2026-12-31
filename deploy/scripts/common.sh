#!/usr/bin/env bash
# 公共变量与函数（被 deploy/scripts/*.sh source，不单独执行）
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ROOT="$(cd "$DEPLOY_DIR/.." && pwd)"

# 读取 deploy/.env（不执行其中的 shell 代码）：
# - 支持 `export KEY=value`；key/value 两侧空白会被裁剪
# - 只导出调用方尚未设置的变量（已存在的环境变量优先）
# - 同一文件内重复 key 按 dotenv 惯例 last-wins
# - 非空、非注释、格式非法的行向 stderr 输出警告（不打印值，避免泄露口令）
load_env() {
    local env_file="$DEPLOY_DIR/.env"
    [[ -f "$env_file" ]] || return 0
    local line key val line_no=0
    local -A seen_keys=()
    while IFS= read -r line || [[ -n "$line" ]]; do
        line_no=$((line_no + 1))
        line="${line%$'\r'}"
        [[ -z "$line" || "$line" =~ ^[[:space:]]*# ]] && continue
        if [[ "$line" != *=* ]]; then
            echo "[cfap] 警告: 忽略无效的 .env 行（第 ${line_no} 行，缺少 '='）" >&2
            continue
        fi
        key="${line%%=*}"
        val="${line#*=}"
        # 裁剪 key 两侧空白，并去掉可选的前导 `export `
        key="${key#"${key%%[![:space:]]*}"}"
        key="${key%"${key##*[![:space:]]}"}"
        if [[ "$key" =~ ^export[[:space:]]+ ]]; then
            key="${key#export}"
            key="${key#"${key%%[![:space:]]*}"}"
        fi
        key="${key//[[:space:]]/}"
        if [[ ! "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
            echo "[cfap] 警告: 忽略无效的 .env 行（第 ${line_no} 行，变量名非法）" >&2
            continue
        fi
        # 裁剪 val 两侧空白
        val="${val#"${val%%[![:space:]]*}"}"
        val="${val%"${val##*[![:space:]]}"}"
        # 去掉值两侧成对引号
        if [[ "$val" == \"*\" || "$val" == \'*\' ]]; then
            val="${val:1:${#val}-2}"
        fi
        if [[ -z "${!key+x}" || -n "${seen_keys[$key]:-}" ]]; then
            export "$key=$val"
            seen_keys["$key"]=1
        fi
    done < "$env_file"
}

load_env

export ROOT DEPLOY_DIR SCRIPT_DIR
# 已由环境 / .env 显式设置的值优先（CFAP_* 仍高于无前缀变量）
export PY="${CFAP_PYTHON:-${PY:-$HOME/venvs/cfap/bin/python}}"
export PG_CONTAINER="${CFAP_PG_CONTAINER:-${PG_CONTAINER:-cfap-postgres}}"
export PG_USER="${CFAP_PG_USER:-${PG_USER:-cfap}}"
export PG_DB="${CFAP_PG_DB:-${PG_DB:-cfap}}"
export PG_PORT="${CFAP_PG_PORT:-${PG_PORT:-55440}}"
export OPENMA_URL="${CFAP_OPENMA_URL:-${OPENMA_URL:-http://127.0.0.1:8787}}"
export SANDBOX_URL="${CFAP_SANDBOX_URL:-${SANDBOX_URL:-http://127.0.0.1:8095}}"
export OLLAMA_URL="${OLLAMA_BASE_URL:-${OLLAMA_URL:-http://127.0.0.1:11434}}"
export LOG_DIR="${LOG_DIR:-$DEPLOY_DIR/logs}"
export RUN_DIR="${RUN_DIR:-$DEPLOY_DIR/run}"
export PID_FILE="${PID_FILE:-$RUN_DIR/dispatcher.pid}"
export LOG_FILE="${LOG_FILE:-$LOG_DIR/dispatcher.log}"
export BACKUP_DIR="${CFAP_BACKUP_DIR:-${BACKUP_DIR:-$ROOT/backups}}"
export HEALTH_TIMEOUT="${CFAP_HEALTH_TIMEOUT:-${HEALTH_TIMEOUT:-5}}"

ensure_python() {
    if [[ ! -x "$PY" ]]; then
        echo "[cfap] 找不到 python 解释器: $PY（可用 CFAP_PYTHON 指定）" >&2
        exit 1
    fi
}

require_cmd() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "[cfap] 缺少命令: $1" >&2
        exit 1
    fi
}

abs_path() {
    local path="$1"
    "$PY" -c 'import os,sys; print(os.path.abspath(os.path.expanduser(sys.argv[1])))' "$path"
}

docker_available() {
    command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1
}

container_running() {
    docker ps --format '{{.Names}}' 2>/dev/null | grep -qx "$PG_CONTAINER"
}

container_exists() {
    docker ps -a --format '{{.Names}}' 2>/dev/null | grep -qx "$PG_CONTAINER"
}

# 探测由 deploy/compose.yaml 管理的 PostgreSQL 容器（project: cfap-deploy）
compose_pg_container() {
    docker ps -a \
        --filter 'label=com.docker.compose.project=cfap-deploy' \
        --filter 'label=com.docker.compose.service=cfap-postgres' \
        --format '{{.Names}}' 2>/dev/null | head -n 1
}

# 带超时的 TCP 探测（/dev/tcp 本身没有超时，避免 status.sh 卡住数分钟）
tcp_probe() {
    local host="$1" port="$2"
    [[ -n "$host" && "$port" =~ ^[0-9]+$ ]] || return 1
    timeout "$HEALTH_TIMEOUT" bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$host" "$port" 2>/dev/null
}

# 进程是否存活（把 zombie 视为已死，避免 kill -0 误判）
pid_alive() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    (( 10#$pid > 1 )) || return 1
    [[ -d "/proc/$pid" ]] || return 1
    local stat rest
    stat="$(cat "/proc/$pid/stat" 2>/dev/null || true)"
    if [[ -n "$stat" ]]; then
        rest="${stat##*) }"
        [[ "${rest%% *}" == "Z" ]] && return 1
        return 0
    fi
    kill -0 "$pid" 2>/dev/null
}

# 校验 PID 确实是常驻 Dispatcher（python -m cfap.dispatcher，排除 --once/--health-check）
_pid_is_dispatcher() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    (( 10#$pid > 1 )) || return 1
    pid_alive "$pid" || return 1
    local -a argv=()
    mapfile -d '' -t argv < "/proc/$pid/cmdline" 2>/dev/null || return 1
    (( ${#argv[@]} >= 3 )) || return 1
    local exe="${argv[0]##*/}"
    [[ "$exe" == python* ]] || return 1
    local i=1 has_m=0 module=""
    while (( i < ${#argv[@]} )); do
        case "${argv[$i]}" in
            --once|--health-check) return 1 ;;
            -m)
                has_m=1
                i=$((i + 1))
                module="${argv[$i]:-}"
                ;;
        esac
        i=$((i + 1))
    done
    (( has_m == 1 )) || return 1
    [[ "$module" == "cfap.dispatcher" ]]
}

# 列出全部 Dispatcher 常驻进程 PID（PID 文件优先 + pgrep 发现，逐个校验身份）
list_dispatcher_pids() {
    local pid
    local -A seen=()
    if [[ -f "$PID_FILE" ]]; then
        pid="$(tr -d '[:space:]' < "$PID_FILE" 2>/dev/null || true)"
        if _pid_is_dispatcher "$pid"; then
            echo "$pid"
            seen["$pid"]=1
        fi
    fi
    while IFS= read -r pid; do
        [[ -n "$pid" ]] || continue
        [[ "$pid" == "$$" ]] && continue
        [[ -n "${seen[$pid]:-}" ]] && continue
        if _pid_is_dispatcher "$pid"; then
            echo "$pid"
            seen["$pid"]=1
        fi
    done < <(pgrep -u "$(id -u)" -f 'cfap\.dispatcher' 2>/dev/null || true)
}

dispatcher_pid() {
    local pid
    pid="$(list_dispatcher_pids | head -n 1 || true)"
    [[ -n "$pid" ]] || return 1
    echo "$pid"
}
