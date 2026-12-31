#!/usr/bin/env bash
# CFAP 备份脚本（CFAP-05 §8.4）：PostgreSQL + OpenMA SQLite + 配置 + 执行产物。
#
# 用法：
#   deploy/scripts/backup.sh
#   deploy/scripts/backup.sh --components postgres,config
#   deploy/scripts/backup.sh --backup-dir backups
#   deploy/scripts/backup.sh --timestamp 20261231_120000
#
# 输出：backups/{postgres,openma,config,artifacts,manifests}/，JSON 清单写到 stdout
#       （同时落盘到 deploy/logs/backup_manifest_*.json，供 cron 场景排查）。
# 说明：
# - PostgreSQL 通过 `docker exec cfap-postgres pg_dump`（纯 SQL 文件，可 psql 恢复）；
#   不会 stop/rm 容器，也不修改数据。
# - OpenMA SQLite 只读在线备份（`sqlite3.backup`，失败回退 copy2）。
# - 配置文件备份不含真实 `.env` 密钥文件。
# - 不安装 cron；需要定时请由外部调度器调用本脚本（CFAP-04 §8.2 建议每日）。
# - 退出码：Python 失败/清单 status != ok/关键分量（默认 postgres,openma）未成功 -> 非 0。
#   可用 CFAP_BACKUP_REQUIRED_COMPONENTS 调整必须成功的分量列表（如 postgres,config）。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "$SCRIPT_DIR/common.sh"

ensure_python

# 备份产物含整库 SQL 与业务数据，显式收紧权限（目录 700 / 文件 600）
umask 077

# 解析调用方是否自带 --backup-dir（脚本默认值不得覆盖调用方显式参数）
caller_backup_dir=""
args_in=("$@")
idx=0
while (( idx < ${#args_in[@]} )); do
    case "${args_in[$idx]}" in
        --backup-dir)
            if (( idx + 1 < ${#args_in[@]} )); then
                caller_backup_dir="${args_in[$((idx + 1))]}"
            fi
            idx=$((idx + 2))
            continue
            ;;
        --backup-dir=*)
            caller_backup_dir="${args_in[$idx]#*=}"
            ;;
    esac
    idx=$((idx + 1))
done
if [[ -n "$caller_backup_dir" ]]; then
    effective_backup_dir="$caller_backup_dir"
else
    effective_backup_dir="$BACKUP_DIR"
fi

mkdir -p "$effective_backup_dir"
chmod 700 "$effective_backup_dir" 2>/dev/null || true
effective_backup_dir_abs="$(abs_path "$effective_backup_dir")"
ROOT_ABS="$(abs_path "$ROOT")"

# 若备份目录位于仓库工作树内，确保其自带 .gitignore（避免整库转储被 git add -A 带入）
case "$effective_backup_dir_abs" in
    "$ROOT_ABS"/*)
        if [[ ! -f "$effective_backup_dir_abs/.gitignore" ]]; then
            printf '*\n!.gitignore\n' >"$effective_backup_dir_abs/.gitignore"
        fi
        ;;
esac

mkdir -p "$LOG_DIR"
cd "$ROOT"

# 未指定 --backup-dir 时才补默认；转发布置层解析出的 PG 参数（避免写错库）
args=( -m cfap.backup backup )
if [[ -z "$caller_backup_dir" ]]; then
    args+=( --backup-dir "$BACKUP_DIR" )
fi
args+=( --pg-container "$PG_CONTAINER" --pg-user "$PG_USER" --pg-db "$PG_DB" )
args+=( "$@" )

manifest_out="$LOG_DIR/backup_manifest_$(date -u +%Y%m%d_%H%M%S)_$$.json"
"$PY" "${args[@]}" | tee "$manifest_out"

# 校验清单关键分量：skipped / partial 不算成功（否则“什么都没备到”也会退出 0）
required_components="${CFAP_BACKUP_REQUIRED_COMPONENTS:-postgres,openma}"
"$PY" - "$manifest_out" "$required_components" <<'PY'
import json
import sys

path, required_raw = sys.argv[1], sys.argv[2]
try:
    with open(path, encoding="utf-8") as fh:
        manifest = json.load(fh)
except Exception as exc:  # noqa: BLE001
    print(f"[cfap] 备份清单无法解析: {exc}", file=sys.stderr)
    raise SystemExit(1)
status = manifest.get("status")
if status != "ok":
    print(f"[cfap] 备份状态异常: {status}", file=sys.stderr)
    raise SystemExit(1)
components = manifest.get("components") or {}
problems = []
for name in [c.strip() for c in required_raw.split(",") if c.strip()]:
    if name not in components:
        continue
    comp = components.get(name) or {}
    comp_status = comp.get("status")
    if comp_status != "ok":
        detail = comp.get("reason") or comp.get("error") or ""
        problems.append(f"{name}={comp_status} {detail}".strip())
if not any((comp or {}).get("status") == "ok" for comp in components.values()):
    problems.append("没有任何分量成功备份")
if problems:
    for problem in problems:
        print(f"[cfap] 备份校验失败: {problem}", file=sys.stderr)
    raise SystemExit(1)
PY
