#!/usr/bin/env bash
# CFAP 健康检查：PostgreSQL / OpenMA / OpenSandbox / Ollama / Dispatcher。
#
# 用法：
#   deploy/scripts/health.sh
#   deploy/scripts/health.sh --no-dispatcher      # 不把 Dispatcher 计入失败
#   deploy/scripts/health.sh --strict-ollama      # Ollama 不可用也计入失败
#   deploy/scripts/health.sh --json               # 输出 JSON（供其他程序消费）
#
# 退出码：0 = 全部必需检查通过；1 = 至少一项必需检查失败。
# 说明：HTTP 检查使用 curl（显式 --noproxy 绕过本机回环代理，与 cfap.monitoring 一致）；
#       判定规则与 cfap/monitoring.py::collect_health 对齐：任意 2xx + 明确健康状态值。
#       PG 优先 psycopg，未设置 CFAP_DATABASE_URL 时回退 docker exec pg_isready。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

INCLUDE_DISPATCHER=1
STRICT_OLLAMA=0
JSON=0
ensure_python
for arg in "$@"; do
    case "$arg" in
        --no-dispatcher) INCLUDE_DISPATCHER=0 ;;
        --strict-ollama) STRICT_OLLAMA=1 ;;
        --json) JSON=1 ;;
        -h|--help)
            sed -n '2,13p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "[cfap] 未知参数: $arg" >&2
            exit 2
            ;;
    esac
done

FAIL=0
WARN=0
declare -a RESULTS=()

# 清洗 detail：控制字符替换为空格，按字符截断（避免按字节截断 UTF-8）
sanitize_detail() {
    local limit="${2:-300}"
    printf '%s' "$1" | "$PY" -c '
import sys
limit = int(sys.argv[1])
s = sys.stdin.read().replace("\r", " ").replace("\n", " ").replace("\t", " ")
print(s[:limit], end="")
' "$limit"
}

# 保留尾部（traceback / 异常消息在最后一行），并转成单行
tail_detail() {
    local limit="${2:-200}"
    printf '%s' "$1" | "$PY" -c '
import sys
limit = int(sys.argv[1])
s = " ".join(sys.stdin.read().splitlines()).replace("\t", " ")
print(s[-limit:] if len(s) > limit else s, end="")
' "$limit"
}

json_escape() {
    printf '%s' "$1" | "$PY" -c '
import json, sys
print(json.dumps(sys.stdin.read(), ensure_ascii=False)[1:-1], end="")
'
}

strip_trailing_slash() {
    local u="$1"
    while [[ "$u" == */ ]]; do
        u="${u%/}"
    done
    printf '%s' "$u"
}

# 判定响应体是否符合健康规则（stdin: body；参数: status|ollama）
body_matches() {
    local mode="$1"
    "$PY" -c '
import json, sys
mode = sys.argv[1]
try:
    payload = json.loads(sys.stdin.read())
except Exception:
    print("响应不是合法 JSON")
    raise SystemExit(1)
if not isinstance(payload, dict):
    print("响应不是 JSON 对象")
    raise SystemExit(1)
if mode == "ollama":
    models = payload.get("models")
    if isinstance(models, list):
        print(f"models={len(models)}")
        raise SystemExit(0)
    print("缺少 models 列表")
    raise SystemExit(1)
status = payload.get("status")
if isinstance(status, str) and status.strip().lower() in {"ok", "healthy", "up"}:
    print(f"status={status.strip().lower()}")
    raise SystemExit(0)
print(f"status={status!r}")
raise SystemExit(1)
' "$mode"
}

record() {
    # record <mark> <name> <detail> <required:1|0>
    local mark="$1" name="$2" detail="$3" required="$4"
    detail="$(sanitize_detail "$detail" 300)"
    RESULTS+=("${mark}|${name}|${detail}")
    if [[ "$mark" == "❌" ]]; then
        if [[ "$required" == "1" ]]; then
            FAIL=$((FAIL + 1))
        else
            WARN=$((WARN + 1))
        fi
    elif [[ "$mark" == "⚠️" ]]; then
        WARN=$((WARN + 1))
    fi
}

# 1) PostgreSQL
PG_DETAIL=""
if [[ -n "${CFAP_DATABASE_URL:-}" ]]; then
    if pg_out="$(cd "$ROOT" && "$PY" - <<'PY' 2>&1
from cfap import db
conn = db.connect()
try:
    row = conn.execute("SELECT 1 AS ok").fetchone()
    value = row["ok"] if isinstance(row, dict) else row[0]
    if value == 1 or value is True:
        print("SELECT 1 成功")
    else:
        print(f"SELECT 1 返回异常: {row!r}")
        raise SystemExit(1)
finally:
    conn.close()
PY
)"; then
        PG_DETAIL="$pg_out"
        record "✅" "PostgreSQL" "$PG_DETAIL" 1
    else
        record "❌" "PostgreSQL" "$(tail_detail "$pg_out" 200)" 1
    fi
elif command -v docker >/dev/null 2>&1 && container_running; then
    if pg_out="$(docker exec "$PG_CONTAINER" pg_isready -U "$PG_USER" -d "$PG_DB" 2>&1)"; then
        record "✅" "PostgreSQL" "docker exec pg_isready: $pg_out" 1
    else
        record "❌" "PostgreSQL" "docker exec pg_isready 失败: $(tail_detail "$pg_out" 160)" 1
    fi
else
    record "❌" "PostgreSQL" "CFAP_DATABASE_URL 未设置且无法通过 docker exec 检查" 1
fi

# HTTP 健康检查辅助：probe <name> <url> <mode:status|ollama> <required>
probe() {
    local name="$1" url="$2" mode="$3" required="$4"
    local out code body check_out
    if ! out="$(curl -sS --noproxy 'localhost,127.0.0.1,::1' -m "$HEALTH_TIMEOUT" -w $'\n%{http_code}' "$url" 2>&1)"; then
        record "❌" "$name" "${url} 请求失败: $(tail_detail "$out" 160)" "$required"
        return
    fi
    code="${out##*$'\n'}"
    body="${out%$'\n'*}"
    if [[ ! "$code" =~ ^2[0-9][0-9]$ ]]; then
        record "❌" "$name" "${url} HTTP $code 响应不符合预期: $(tail_detail "$body" 120)" "$required"
        return
    fi
    if check_out="$(printf '%s' "$body" | body_matches "$mode" 2>&1)"; then
        record "✅" "$name" "${url} HTTP $code（${check_out}）" "$required"
    else
        record "❌" "$name" "${url} HTTP $code 响应不符合预期: ${check_out}" "$required"
    fi
}

OPENMA_BASE="$(strip_trailing_slash "$OPENMA_URL")"
SANDBOX_BASE="$(strip_trailing_slash "$SANDBOX_URL")"
OLLAMA_BASE="$(strip_trailing_slash "$OLLAMA_URL")"

# 2) OpenMA
probe "OpenMA" "$OPENMA_BASE/health" status 1
# 3) OpenSandbox
probe "OpenSandbox" "$SANDBOX_BASE/health" status 1
# 4) Ollama（默认只警告；--strict-ollama 才计入失败）
if ! out_ollama="$(curl -sS --noproxy 'localhost,127.0.0.1,::1' -m "$HEALTH_TIMEOUT" -w $'\n%{http_code}' "$OLLAMA_BASE/api/tags" 2>&1)"; then
    if (( STRICT_OLLAMA == 1 )); then
        record "❌" "Ollama" "$OLLAMA_BASE 请求失败" 1
    else
        record "⚠️" "Ollama" "$OLLAMA_BASE 请求失败（可选，未计入失败）" 0
    fi
else
    code="${out_ollama##*$'\n'}"
    body="${out_ollama%$'\n'*}"
    if [[ "$code" =~ ^2[0-9][0-9]$ ]] && printf '%s' "$body" | body_matches ollama >/dev/null 2>&1; then
        record "✅" "Ollama" "HTTP $code（模型列表可读）" 1
    elif (( STRICT_OLLAMA == 1 )); then
        record "❌" "Ollama" "HTTP $code 响应异常" 1
    else
        record "⚠️" "Ollama" "HTTP $code 响应异常（可选，未计入失败）" 0
    fi
fi

# 5) Dispatcher 进程状态
if (( INCLUDE_DISPATCHER == 1 )); then
    pid="$(dispatcher_pid || true)"
    if [[ -n "$pid" ]]; then
        record "✅" "Dispatcher" "运行中（pid=$pid）" 1
    else
        record "❌" "Dispatcher" "未运行（可用 deploy/scripts/start.sh 启动）" 1
    fi
fi

if (( JSON == 1 )); then
    printf '{"fail":%d,"warn":%d,"results":[' "$FAIL" "$WARN"
    first=1
    for row in "${RESULTS[@]}"; do
        mark="${row%%|*}"; rest="${row#*|}"; name="${rest%%|*}"; detail="${rest#*|}"
        [[ "$first" == 0 ]] && printf ','
        first=0
        printf '{"mark":"%s","name":"%s","detail":"%s"}' \
            "$(json_escape "$mark")" "$(json_escape "$name")" "$(json_escape "$detail")"
    done
    printf ']}\n'
else
    echo "== CFAP 健康检查 =="
    for row in "${RESULTS[@]}"; do
        mark="${row%%|*}"; rest="${row#*|}"; name="${rest%%|*}"; detail="${rest#*|}"
        printf '%s %s: %s\n' "$mark" "$name" "$detail"
    done
    if (( FAIL == 0 )); then
        echo ""
        echo "汇总: ✅ 必需检查全部通过（失败 0，警告 $WARN）"
    else
        echo ""
        echo "汇总: ❌ 必需检查失败 $FAIL 项（警告 $WARN）"
    fi
fi

if (( FAIL > 0 )); then
    exit 1
fi
exit 0
