#!/bin/sh
# CFAP Dispatcher 容器入口：
# 1) 用容器内变量构造 DSN（不接受宿主 deploy/.env 里指向 127.0.0.1 的 CFAP_DATABASE_URL）
# 2) 执行幂等迁移（全新数据卷首次启动时建表；避免 Dispatcher 崩溃重启循环）
# 3) 将 CFAP_OPENMA_AGENT / CFAP_OPENMA_ENV 显式传给 Dispatcher，然后 exec 启动
set -eu

if [ -z "${CFAP_DATABASE_URL:-}" ]; then
    if [ -z "${CFAP_PG_PASSWORD:-}" ]; then
        echo "[cfap] 容器缺少 CFAP_PG_PASSWORD，无法构造数据库连接串" >&2
        exit 1
    fi
    case "${CFAP_PG_PASSWORD}" in
        CHANGE_ME*)
            echo "[cfap] CFAP_PG_PASSWORD 仍是占位值（CHANGE_ME_*），请在 deploy/.env 替换为真实口令" >&2
            exit 1
            ;;
    esac
    encoded_pw="$(python -c 'import sys,urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$CFAP_PG_PASSWORD")"
    db_host="${CFAP_DB_HOST:-cfap-postgres}"
    db_port="${CFAP_DB_PORT:-5432}"
    db_user="${CFAP_PG_USER:-cfap}"
    db_name="${CFAP_PG_DB:-cfap}"
    export CFAP_DATABASE_URL="postgresql://${db_user}:${encoded_pw}@${db_host}:${db_port}/${db_name}"
fi

echo "[cfap] 执行数据库迁移（幂等）"
python -m cfap.migrate

# 若调用方显式提供 command 参数则直接执行（迁移已先完成）
if [ "$#" -gt 0 ]; then
    exec "$@"
fi

adapter_url="${CFAP_OPENMA_URL:-http://host.docker.internal:8787}"
set -- python -m cfap.dispatcher --adapter openma --openma-url "$adapter_url"
if [ -n "${CFAP_OPENMA_AGENT:-}" ]; then
    set -- "$@" --openma-agent "$CFAP_OPENMA_AGENT"
fi
if [ -n "${CFAP_OPENMA_ENV:-}" ]; then
    set -- "$@" --openma-env "$CFAP_OPENMA_ENV"
fi
exec "$@"
