#!/usr/bin/env bash
# CFAP 恢复脚本（CFAP-05 §8.4）。
#
# 安全默认：只做 --dry-run 计划输出；必须显式 --execute 才会真正恢复；
#           默认拒绝覆盖当前生产库（需 --execute --force），避免误动现库。
#
# 用法：
#   deploy/scripts/restore.sh <backup.sql> --target-db cfap_restore_test            # 演练计划（dry-run）
#   deploy/scripts/restore.sh <backup.sql> --target-db cfap_restore_test --execute  # 恢复到临时库
#   deploy/scripts/restore.sh <oma.db> --openma-target /tmp/oma_restore.db --execute
#   deploy/scripts/restore.sh <backup.sql> --target-db cfap --execute --force       # 生产恢复（需谨慎）
#
# 说明：--execute 前必须已停止 Dispatcher（长跑写者）；--execute --force 需交互确认
#       或设置 CFAP_RESTORE_CONFIRM=YES；--force 仅可与 --execute 一起使用。
# 演练结束后可清理临时库：
#   python -m cfap.backup drop-database cfap_restore_test
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

usage() {
    sed -n '2,16p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

if [[ $# -lt 1 ]]; then
    usage
    exit 2
fi

backup_file="$1"
shift

target_db=""
openma_target=""
dry_run=1
force=0
saw_execute=0
saw_dry_run=0
while [[ $# -gt 0 ]]; do
    arg="$1"
    case "$arg" in
        --target-db)
            [[ $# -ge 2 ]] || { echo "[cfap] --target-db 需要参数" >&2; exit 2; }
            target_db="$2"
            shift 2
            ;;
        --target-db=*)
            target_db="${arg#*=}"
            shift
            ;;
        --openma-target)
            [[ $# -ge 2 ]] || { echo "[cfap] --openma-target 需要参数" >&2; exit 2; }
            openma_target="$2"
            shift 2
            ;;
        --openma-target=*)
            openma_target="${arg#*=}"
            shift
            ;;
        --execute)
            if (( saw_dry_run == 1 )); then
                echo "[cfap] --execute 与 --dry-run 不能同时使用" >&2
                exit 2
            fi
            saw_execute=1
            dry_run=0
            shift
            ;;
        --dry-run)
            if (( saw_execute == 1 )); then
                echo "[cfap] --dry-run 与 --execute 不能同时使用" >&2
                exit 2
            fi
            saw_dry_run=1
            dry_run=1
            shift
            ;;
        --force)
            force=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "[cfap] 未知参数: $arg" >&2
            exit 2
            ;;
    esac
done

# 恢复目标必须二选一，不能同时给出（否则会静默丢弃其中一个）
if [[ -n "$target_db" && -n "$openma_target" ]]; then
    echo "[cfap] --target-db 与 --openma-target 不能同时使用（请明确只指定一种恢复目标）" >&2
    exit 2
fi
if [[ -z "$target_db" && -z "$openma_target" ]]; then
    echo "[cfap] 需要 --target-db <db>（PostgreSQL）或 --openma-target <path>（OpenMA SQLite）" >&2
    exit 2
fi
# --force 仅对 --execute 有意义；dry-run 预览不应要求危险开关
if (( force == 1 && saw_execute == 0 )); then
    echo "[cfap] --force 仅可与 --execute 一起使用（dry-run 计划请勿加 --force）" >&2
    exit 2
fi

ensure_python
# 在 cd "$ROOT" 前按调用者 CWD 将相对路径转绝对路径
backup_file="$(abs_path "$backup_file")"
if [[ -n "$openma_target" ]]; then
    openma_target="$(abs_path "$openma_target")"
fi
cd "$ROOT"

# shell 侧生产库护栏：与 common.sh 解析出的 PG_DB 比较（大小写不敏感）
if [[ -z "$openma_target" && "${target_db,,}" == "${PG_DB,,}" ]]; then
    if [[ "$dry_run" == 1 ]]; then
        echo "[cfap] 注意: 目标是当前生产库 ${PG_DB}；dry-run 仅预览，真正执行需 --execute --force" >&2
    elif [[ "$force" != 1 ]]; then
        echo "[cfap] 拒绝覆盖生产库 ${PG_DB}（大小写不敏感）；如确需恢复请显式 --execute --force" >&2
        exit 2
    fi
fi

# 破坏性恢复前：确认 Dispatcher 已停止（长跑写者会覆盖/丢弃恢复结果）
if [[ "$dry_run" == 0 ]]; then
    running_pids="$(list_dispatcher_pids | tr '\n' ' ' || true)"
    if [[ -n "${running_pids// /}" ]]; then
        echo "[cfap] 检测到 Dispatcher 正在运行（pid: $running_pids）" >&2
        echo "[cfap] 恢复会与在途写入冲突；请先执行 deploy/scripts/stop.sh 再重试" >&2
        exit 1
    fi
fi

# 不可逆操作：打印解析后的参数，--execute --force 需显式确认
if [[ -n "$openma_target" ]]; then
    target_desc="OpenMA SQLite: $openma_target"
else
    target_desc="PostgreSQL: $target_db"
fi
dry_run_label=$([[ "$dry_run" == 1 ]] && echo 1 || echo 0)
echo "[cfap] 恢复计划: backup_file=$backup_file target=$target_desc dry_run=$dry_run_label force=$force"

if [[ "$dry_run" == 0 && "$force" == 1 ]]; then
    if [[ "${CFAP_RESTORE_CONFIRM:-}" != "YES" ]]; then
        if [[ ! -t 0 ]]; then
            echo "[cfap] --execute --force 需要确认：非交互环境请设置 CFAP_RESTORE_CONFIRM=YES" >&2
            exit 2
        fi
        read -r -p "[cfap] 将覆盖/删除目标（$target_desc），输入 YES 继续: " answer
        if [[ "$answer" != "YES" ]]; then
            echo "[cfap] 已取消恢复" >&2
            exit 2
        fi
    fi
fi

if [[ -n "$openma_target" ]]; then
    args=( -m cfap.backup restore-openma "$backup_file" --target "$openma_target" )
    [[ "$dry_run" == 1 ]] && args+=(--dry-run)
    [[ "$force" == 1 ]] && args+=(--force)
    "$PY" "${args[@]}"
    exit 0
fi

args=( -m cfap.backup restore-postgres "$backup_file" --target-db "$target_db" \
       --pg-container "$PG_CONTAINER" --pg-user "$PG_USER" )
[[ "$dry_run" == 1 ]] && args+=(--dry-run)
[[ "$force" == 1 ]] && args+=(--force)
CFAP_PG_DB="$PG_DB" "$PY" "${args[@]}"
