"""CFAP 备份与恢复（CFAP-04 §8 / CFAP-05 §8.4）。

备份对象（CFAP-04 §8.1）：
- CFAP PostgreSQL：`pg_dump`（默认通过 `docker exec <container> pg_dump`，可用宿主机
  `pg_dump` 回退）→ `backups/postgres/cfap_<时间戳>.sql`（纯 SQL，便于 psql 恢复）
- OpenMA 原生持久化数据：`~/opt/openma/apps/main-node/data/oma.db`（SQLite）→
  `backups/openma/oma_<时间戳>.db`（只读在线备份，不锁业务库）
- 配置文件：`config/`、`deploy/.env.example`、`deploy/compose.yaml`、`deploy/README.md`
  → `backups/config/config_<时间戳>.tar.gz`（**不含密钥文件** `.env`）
- 执行产物：`artifacts` 表 `storage_uri` 指向的本地文件 → `backups/artifacts/<时间戳>/`
  （当前无产物时跳过并记录原因）
- 清单：`backups/manifests/manifest_<时间戳>.json`（每个分量的状态 / 大小 / 路径）

恢复（默认不动 55440 生产库）：
- `restore_postgres(backup_file, target_db=...)`：默认拒绝覆盖 `cfap` 现值库；
  支持 `--dry-run`；目标库不存在时自动 `CREATE DATABASE`；恢复到临时库演练后
  可 `drop_database()` 清理。
- `restore_openma_sqlite(backup_file, target_path=...)`：恢复 OpenMA SQLite 文件。

CLI：
    python -m cfap.backup backup
    python -m cfap.backup backup --backup-dir backups
    python -m cfap.backup restore-postgres backups/postgres/cfap_xxx.sql --target-db cfap_restore_test --dry-run
    python -m cfap.backup restore-openma backups/openma/oma_xxx.db --target /tmp/oma_restore.db --dry-run

所有函数返回 JSON 可序列化 dict；失败通过 `status` / `error` 字段体现。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import urllib.parse
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import db
from .models import jsonable
from .observability import configure_logging, redact_text

__all__ = [
    "DEFAULT_BACKUP_DIR",
    "DEFAULT_OPENMA_DB",
    "DEFAULT_PG_CONTAINER",
    "DEFAULT_PG_DB",
    "DEFAULT_PG_USER",
    "BackupError",
    "backup_artifacts",
    "backup_configs",
    "backup_openma_sqlite",
    "backup_postgres",
    "drop_database",
    "main",
    "restore_openma_sqlite",
    "restore_postgres",
    "run_backup",
    "timestamp",
]

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BACKUP_DIR = PROJECT_ROOT / "backups"
DEFAULT_OPENMA_DB = Path("~/opt/openma/apps/main-node/data/oma.db").expanduser()

DEFAULT_PG_CONTAINER = "cfap-postgres"
DEFAULT_PG_USER = "cfap"
DEFAULT_PG_DB = "cfap"

ENV_BACKUP_DIR = "CFAP_BACKUP_DIR"
ENV_PG_CONTAINER = "CFAP_PG_CONTAINER"
ENV_PG_USER = "CFAP_PG_USER"
ENV_PG_DB = "CFAP_PG_DB"
ENV_OPENMA_DB = "CFAP_OPENMA_DB"
ENV_DATABASE_URL = db.ENV_DATABASE_URL

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_KEY_TABLES: tuple[str, ...] = (
    "tasks",
    "executions",
    "execution_events",
    "task_events",
    "task_leases",
    "model_usages",
    "cost_ledger",
    "approvals",
    "artifacts",
    "agent_sessions",
    "agents",
    "models",
    "executors",
    "schema_migrations",
)


class BackupError(RuntimeError):
    """备份/恢复参数或安全校验失败。"""


def timestamp(now: datetime | None = None) -> str:
    current = now or db.utcnow()
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    return current.astimezone(UTC).strftime("%Y%m%d_%H%M%S")


def _now_iso() -> str:
    return db.utcnow().astimezone(UTC).isoformat()


def _env(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def _resolve_command(
    args: list[str],
    *,
    input_text: str | None = None,
    timeout: float = 300.0,
    runner=None,
) -> tuple[int, str, str]:
    """执行外部命令（`runner` 可注入以便测试）。返回 (returncode, stdout, stderr)。"""
    if runner is not None:
        result = runner(args, input_text, timeout)
        if isinstance(result, tuple) and len(result) == 3:
            code, out, err = result
            return int(code), str(out or ""), str(err or "")
        raise TypeError(f"runner 返回值非法: {result!r}")
    try:
        completed = subprocess.run(
            args,
            input=input_text,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except FileNotFoundError as exc:
        return 127, "", f"命令不存在: {args[0]} ({exc})"
    except subprocess.TimeoutExpired:
        return 124, "", f"命令超时({timeout}s): {' '.join(args[:3])}"
    return completed.returncode, completed.stdout, completed.stderr


def _validate_identifier(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise BackupError(f"{field} 必须是非空字符串")
    name = value.strip()
    if not _IDENTIFIER_RE.match(name) or len(name) > 63:
        raise BackupError(f"{field} 不是合法 PostgreSQL 标识符: {value!r}")
    return name


def _redact_error(text: str) -> str:
    return redact_text(str(text or ""))[:1000]


# ---------------------------------------------------------------------------
# 备份分量
# ---------------------------------------------------------------------------


def backup_postgres(
    backup_dir: str | os.PathLike[str],
    *,
    container: str | None = None,
    user: str | None = None,
    database: str | None = None,
    dsn: str | None = None,
    timestamp_str: str | None = None,
    runner=None,
    timeout: float = 300.0,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """PostgreSQL 全量备份（pg_dump，纯 SQL 文件）。"""
    env = _env(environ)
    container = container or env.get(ENV_PG_CONTAINER) or DEFAULT_PG_CONTAINER
    user = user or env.get(ENV_PG_USER) or DEFAULT_PG_USER
    database = database or env.get(ENV_PG_DB) or DEFAULT_PG_DB
    ts = timestamp_str or timestamp()
    out_dir = Path(backup_dir).expanduser() / "postgres"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"cfap_{ts}.sql"

    dump_flags = ["--no-owner", "--no-privileges", "--format=plain"]
    code, stdout, stderr = _resolve_command(
        [
            "docker",
            "exec",
            container,
            "pg_dump",
            "-U",
            user,
            "-d",
            database,
            *dump_flags,
        ],
        timeout=timeout,
        runner=runner,
    )
    method = "docker exec pg_dump"
    if code != 0:
        error = _redact_error(stderr or stdout)
        # 回退：宿主机 pg_dump + DSN（仅当 docker 不可用且 DSN 已设置）
        dsn_value = dsn or env.get(ENV_DATABASE_URL)
        if code == 127 and dsn_value and shutil.which("pg_dump"):
            code, stdout, stderr = _resolve_command(
                ["pg_dump", f"--dbname={dsn_value}", *dump_flags],
                timeout=timeout,
                runner=runner,
            )
            method = "host pg_dump"
            error = _redact_error(stderr or stdout)
            dsn_value = None  # 避免错误信息重复带出 DSN
        if code != 0:
            return {
                "component": "postgres",
                "status": "failed",
                "method": method,
                "container": container,
                "database": database,
                "timestamp": ts,
                "error": error,
            }
    if not stdout.strip():
        return {
            "component": "postgres",
            "status": "failed",
            "method": method,
            "container": container,
            "database": database,
            "timestamp": ts,
            "error": "pg_dump 输出为空",
        }
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    tmp_path.write_text(stdout, encoding="utf-8")
    tmp_path.replace(out_path)
    return {
        "component": "postgres",
        "status": "ok",
        "method": method,
        "container": container,
        "database": database,
        "timestamp": ts,
        "path": str(out_path),
        "bytes": out_path.stat().st_size,
    }


def backup_openma_sqlite(
    backup_dir: str | os.PathLike[str],
    *,
    source: str | os.PathLike[str] | None = None,
    timestamp_str: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """OpenMA SQLite 只读在线备份（sqlite3 backup API；失败回退文件拷贝）。"""
    env = _env(environ)
    raw_source = source or env.get(ENV_OPENMA_DB) or DEFAULT_OPENMA_DB
    source_path = Path(raw_source).expanduser()
    ts = timestamp_str or timestamp()
    out_dir = Path(backup_dir).expanduser() / "openma"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"oma_{ts}.db"
    if not source_path.is_file():
        return {
            "component": "openma",
            "status": "skipped",
            "reason": "source_not_found",
            "source": str(source_path),
            "timestamp": ts,
        }
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    method = "sqlite3.backup"
    try:
        src = sqlite3.connect(f"file:{source_path}?mode=ro", uri=True)
        try:
            dst = sqlite3.connect(str(tmp_path))
            try:
                src.backup(dst)
            finally:
                dst.close()
        finally:
            src.close()
    except Exception:  # noqa: BLE001 - 在线备份失败回退只读拷贝
        method = "copy2"
        try:
            shutil.copy2(source_path, tmp_path)
        except Exception as exc:  # noqa: BLE001
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            return {
                "component": "openma",
                "status": "failed",
                "source": str(source_path),
                "timestamp": ts,
                "error": f"{type(exc).__name__}: {exc}",
            }
    tmp_path.replace(out_path)
    return {
        "component": "openma",
        "status": "ok",
        "method": method,
        "source": str(source_path),
        "timestamp": ts,
        "path": str(out_path),
        "bytes": out_path.stat().st_size,
    }


def backup_configs(
    backup_dir: str | os.PathLike[str],
    *,
    project_root: str | os.PathLike[str] | None = None,
    timestamp_str: str | None = None,
) -> dict:
    """配置文件备份（config/ + deploy 配置说明，不含真实 .env 密钥）。"""
    root = Path(project_root).expanduser() if project_root else PROJECT_ROOT
    ts = timestamp_str or timestamp()
    out_dir = Path(backup_dir).expanduser() / "config"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"config_{ts}.tar.gz"
    candidates = [
        root / "config",
        root / "deploy" / ".env.example",
        root / "deploy" / "compose.yaml",
        root / "deploy" / "README.md",
    ]
    files: list[str] = []
    missing: list[str] = []
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    try:
        with tarfile.open(tmp_path, "w:gz") as archive:
            for candidate in candidates:
                if candidate.is_dir():
                    for child in sorted(candidate.rglob("*")):
                        if child.is_file() and child.name != ".env":
                            archive.add(child, arcname=str(child.relative_to(root)))
                            files.append(str(child.relative_to(root)))
                elif candidate.is_file():
                    if candidate.name == ".env":
                        continue
                    archive.add(candidate, arcname=str(candidate.relative_to(root)))
                    files.append(str(candidate.relative_to(root)))
                else:
                    missing.append(str(candidate.relative_to(root)))
    except Exception as exc:  # noqa: BLE001
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        return {
            "component": "config",
            "status": "failed",
            "timestamp": ts,
            "error": f"{type(exc).__name__}: {exc}",
        }
    if not files:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        return {
            "component": "config",
            "status": "skipped",
            "reason": "no_config_files",
            "timestamp": ts,
            "missing": missing,
        }
    tmp_path.replace(out_path)
    return {
        "component": "config",
        "status": "ok",
        "timestamp": ts,
        "path": str(out_path),
        "bytes": out_path.stat().st_size,
        "files": files,
        "missing": missing,
    }


def _artifact_local_path(storage_uri: Any) -> tuple[Path | None, str | None]:
    """把 artifacts.storage_uri 解析为本地路径；不支持的外部 URI 返回原因。"""
    if not isinstance(storage_uri, str) or not storage_uri.strip():
        return None, "empty_storage_uri"
    uri = storage_uri.strip()
    parsed = urllib.parse.urlparse(uri)
    if parsed.scheme in ("", None):
        return Path(uri).expanduser(), None
    if parsed.scheme == "file":
        return Path(urllib.parse.unquote(parsed.path)), None
    return None, f"unsupported_uri_scheme:{parsed.scheme}"


def backup_artifacts(
    backup_dir: str | os.PathLike[str],
    *,
    conn=None,
    dsn: str | None = None,
    timestamp_str: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """执行产物备份：读取 artifacts.storage_uri 并复制存在的本地文件。"""
    env = _env(environ)
    ts = timestamp_str or timestamp()
    out_dir = Path(backup_dir).expanduser() / "artifacts" / ts
    own_conn = False
    try:
        if conn is None:
            target = dsn or env.get(ENV_DATABASE_URL)
            if not target:
                return {
                    "component": "artifacts",
                    "status": "skipped",
                    "reason": "database_not_configured",
                    "timestamp": ts,
                }
            try:
                conn = db.connect(target)
                own_conn = True
            except Exception as exc:  # noqa: BLE001
                return {
                    "component": "artifacts",
                    "status": "skipped",
                    "reason": f"database_unavailable: {type(exc).__name__}: {exc}",
                    "timestamp": ts,
                }
        rows = conn.execute(
            "SELECT id, task_id, execution_id, name, storage_uri, checksum, size_bytes "
            "FROM artifacts ORDER BY created_at ASC, id ASC"
        ).fetchall()
    except Exception as exc:  # noqa: BLE001 - 表不存在等情况按跳过记录
        return {
            "component": "artifacts",
            "status": "skipped",
            "reason": f"query_failed: {type(exc).__name__}: {exc}",
            "timestamp": ts,
        }
    finally:
        if own_conn and conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001, S110
                pass

    if not rows:
        return {
            "component": "artifacts",
            "status": "skipped",
            "reason": "no_artifacts",
            "count": 0,
            "timestamp": ts,
        }

    copied: list[dict] = []
    skipped: list[dict] = []
    for row in rows:
        artifact_id = str(row["id"])
        uri = row["storage_uri"]
        local_path, reason = _artifact_local_path(uri)
        if local_path is None:
            skipped.append(
                {
                    "artifact_id": artifact_id,
                    "storage_uri": uri,
                    "reason": reason,
                }
            )
            continue
        if not local_path.is_file():
            skipped.append(
                {
                    "artifact_id": artifact_id,
                    "storage_uri": uri,
                    "reason": "file_not_found",
                    "source": str(local_path),
                }
            )
            continue
        dest = out_dir / artifact_id / local_path.name
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(local_path, dest)
            size = dest.stat().st_size
        except OSError as exc:
            # 单个产物复制失败不得中断整次备份（否则 manifest 不会写出）
            skipped.append(
                {
                    "artifact_id": artifact_id,
                    "storage_uri": uri,
                    "reason": f"copy_failed: {type(exc).__name__}: {exc}",
                    "source": str(local_path),
                }
            )
            continue
        copied.append(
            {
                "artifact_id": artifact_id,
                "source": str(local_path),
                "path": str(dest),
                "bytes": size,
            }
        )
    if copied and skipped:
        status = "partial"
    elif copied:
        status = "ok"
    else:
        status = "skipped"
    return {
        "component": "artifacts",
        "status": status,
        "timestamp": ts,
        "count": len(rows),
        "copied": copied,
        "skipped": skipped,
    }


def run_backup(
    backup_dir: str | os.PathLike[str] | None = None,
    *,
    components: tuple[str, ...] | list[str] | None = None,
    project_root: str | os.PathLike[str] | None = None,
    container: str | None = None,
    user: str | None = None,
    database: str | None = None,
    dsn: str | None = None,
    openma_db: str | os.PathLike[str] | None = None,
    conn=None,
    runner=None,
    timestamp_str: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """执行一次完整备份，写 manifest，返回 manifest dict。"""
    env = _env(environ)
    root = Path(project_root).expanduser() if project_root else PROJECT_ROOT
    backup_root = (
        Path(backup_dir).expanduser()
        if backup_dir
        else Path(env.get(ENV_BACKUP_DIR) or (root / "backups")).expanduser()
    )
    backup_root.mkdir(parents=True, exist_ok=True)
    ts = timestamp_str or timestamp()
    selected = list(components) if components is not None else [
        "postgres",
        "openma",
        "config",
        "artifacts",
    ]
    if not selected:
        raise BackupError("未选择任何备份分量（--components 不能为空）")
    started_at = _now_iso()
    results: dict[str, dict] = {}
    for component in selected:
        if component == "postgres":
            results[component] = backup_postgres(
                backup_root,
                container=container,
                user=user,
                database=database,
                dsn=dsn,
                timestamp_str=ts,
                runner=runner,
                environ=env,
            )
        elif component == "openma":
            results[component] = backup_openma_sqlite(
                backup_root,
                source=openma_db,
                timestamp_str=ts,
                environ=env,
            )
        elif component == "config":
            results[component] = backup_configs(
                backup_root, project_root=root, timestamp_str=ts
            )
        elif component == "artifacts":
            results[component] = backup_artifacts(
                backup_root, conn=conn, dsn=dsn, timestamp_str=ts, environ=env
            )
        else:
            results[component] = {
                "component": component,
                "status": "failed",
                "error": f"未知备份分量: {component}",
            }
    statuses = {name: result.get("status") for name, result in results.items()}
    failed = [name for name, status in statuses.items() if status == "failed"]
    partial = [name for name, status in statuses.items() if status == "partial"]
    skipped = [name for name, status in statuses.items() if status == "skipped"]
    if failed:
        overall_status = "failed"
    elif partial:
        overall_status = "partial"
    else:
        overall_status = "ok"
    manifest = {
        "timestamp": ts,
        "backup_dir": str(backup_root),
        "started_at": started_at,
        "finished_at": _now_iso(),
        "status": overall_status,
        "failed_components": failed,
        "partial_components": partial,
        "skipped_components": skipped,
        "components": results,
    }
    manifest_dir = backup_root / "manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = manifest_dir / f"manifest_{ts}.json"
    manifest_path.write_text(
        json.dumps(jsonable(manifest), ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    manifest["manifest_path"] = str(manifest_path)
    return jsonable(manifest)


# ---------------------------------------------------------------------------
# 恢复
# ---------------------------------------------------------------------------


def _psql(
    container: str,
    user: str,
    database: str,
    sql: str,
    *,
    runner=None,
    timeout: float = 300.0,
) -> tuple[int, str, str]:
    return _resolve_command(
        [
            "docker",
            "exec",
            container,
            "psql",
            "-U",
            user,
            "-d",
            database,
            "-v",
            "ON_ERROR_STOP=1",
            "-tAc",
            sql,
        ],
        timeout=timeout,
        runner=runner,
    )


def _protected_database(env: Mapping[str, str]) -> str:
    """解析受保护的生产库名（与 backup 侧同源：CFAP_PG_DB / 默认 cfap）。"""
    return str(env.get(ENV_PG_DB) or DEFAULT_PG_DB)


def drop_database(
    target_db: str,
    *,
    container: str | None = None,
    user: str | None = None,
    runner=None,
    force: bool = False,
    environ: Mapping[str, str] | None = None,
) -> dict:
    """删除演练用临时数据库（默认保护生产库；`WITH (FORCE)` 清理连接）。"""
    env = _env(environ)
    container = container or env.get(ENV_PG_CONTAINER) or DEFAULT_PG_CONTAINER
    user = user or env.get(ENV_PG_USER) or DEFAULT_PG_USER
    target = _validate_identifier(target_db, "target_db")
    protected = _protected_database(env)
    if target.lower() == protected.lower() and not force:
        raise BackupError(
            f"拒绝删除 cfap 生产库（保护库: {protected}）；如确需删除请显式 --force"
        )
    code, out, err = _psql(
        container,
        user,
        "postgres",
        f'DROP DATABASE IF EXISTS "{target}" WITH (FORCE)',
        runner=runner,
    )
    if code != 0:
        return {
            "operation": "drop_database",
            "status": "failed",
            "target_db": target,
            "error": _redact_error(err or out),
        }
    return {"operation": "drop_database", "status": "ok", "target_db": target}


def restore_postgres(
    backup_file: str | os.PathLike[str],
    *,
    target_db: str,
    container: str | None = None,
    user: str | None = None,
    dry_run: bool = False,
    force: bool = False,
    create_if_missing: bool = True,
    runner=None,
    environ: Mapping[str, str] | None = None,
    timeout: float = 600.0,
) -> dict:
    """把 PostgreSQL SQL 备份恢复到指定数据库。

    安全约束：
    - 默认拒绝恢复覆盖 `cfap` 现值库（需显式 `force=True` / `--force`）。
    - 目标库已存在表且未 `force` 时拒绝覆盖。
    - `dry_run=True` 只返回执行计划，不产生任何写入。
    """
    env = _env(environ)
    container = container or env.get(ENV_PG_CONTAINER) or DEFAULT_PG_CONTAINER
    user = user or env.get(ENV_PG_USER) or DEFAULT_PG_USER
    target = _validate_identifier(target_db, "target_db")
    path = Path(backup_file).expanduser()
    if not path.is_file():
        raise BackupError(f"备份文件不存在: {path}")
    if path.stat().st_size <= 0:
        raise BackupError(f"备份文件为空: {path}")
    protected = _protected_database(env)
    plan = {
        "operation": "restore_postgres",
        "backup_file": str(path),
        "bytes": path.stat().st_size,
        "target_db": target,
        "container": container,
        "user": user,
        "dry_run": bool(dry_run),
        "steps": [
            f"检查目标库 {target} 是否存在；不存在则 CREATE DATABASE \"{target}\"",
            f"docker exec {container} psql -U {user} -d {target} -v ON_ERROR_STOP=1（导入 {path.name}）",
            "校验恢复后的 public 表数量与关键表行数",
        ],
    }
    if dry_run:
        # 只读计划：允许预览生产库恢复，不需要 --force
        plan["status"] = "dry_run"
        plan["requires_force"] = target.lower() == protected.lower()
        return plan

    if target.lower() == protected.lower() and not force:
        raise BackupError(
            f"拒绝默认覆盖 cfap 生产库（保护库: {protected}；默认不动 55440 现库）；"
            "如确需恢复请显式 --force"
        )

    # 1) 检查目标库是否存在 / 是否已有表
    code, out, err = _psql(
        container,
        user,
        "postgres",
        f"SELECT 1 FROM pg_database WHERE datname = '{target}'",
        runner=runner,
    )
    if code != 0:
        return {
            **{k: v for k, v in plan.items() if k != "steps"},
            "status": "failed",
            "stage": "check_database",
            "error": _redact_error(err or out),
        }
    exists = out.strip().splitlines()[:1] == ["1"] if out.strip() else False
    if exists:
        code, out, err = _psql(
            container,
            user,
            target,
            "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'",
            runner=runner,
        )
        if code != 0:
            # 探测失败 != 0 张表：必须显式失败，绝不能在未知状态下继续导入覆盖
            return {
                **{k: v for k, v in plan.items() if k != "steps"},
                "status": "failed",
                "stage": "inspect_target",
                "error": _redact_error(err or out),
            }
        try:
            table_count = int(out.strip().splitlines()[0]) if out.strip() else 0
        except (IndexError, ValueError):
            return {
                **{k: v for k, v in plan.items() if k != "steps"},
                "status": "failed",
                "stage": "inspect_target",
                "error": f"无法解析目标库 {target} 的表数量: {out!r}",
            }
        if table_count > 0 and not force:
            raise BackupError(
                f"目标库 {target} 已存在 {table_count} 张表，拒绝覆盖（先清理目标库或显式 --force）"
            )
        if table_count > 0 and force:
            dropped = drop_database(
                target,
                container=container,
                user=user,
                runner=runner,
                force=True,
                environ=env,
            )
            if dropped["status"] != "ok":
                return {**plan, "status": "failed", "stage": "drop_existing", **dropped}
            exists = False
    if not exists:
        if not create_if_missing:
            raise BackupError(f"目标库不存在且 create_if_missing=False: {target}")
        code, out, err = _psql(
            container,
            user,
            "postgres",
            f'CREATE DATABASE "{target}"',
            runner=runner,
        )
        if code != 0:
            return {
                "operation": "restore_postgres",
                "status": "failed",
                "stage": "create_database",
                "target_db": target,
                "error": _redact_error(err or out),
            }

    # 2) 导入 SQL
    sql_text = path.read_text(encoding="utf-8")
    code, out, err = _resolve_command(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-U",
            user,
            "-d",
            target,
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            "-",
        ],
        input_text=sql_text,
        timeout=timeout,
        runner=runner,
    )
    if code != 0:
        return {
            "operation": "restore_postgres",
            "status": "failed",
            "stage": "restore",
            "target_db": target,
            "backup_file": str(path),
            "error": _redact_error(err or out),
        }

    # 3) 校验关键表
    table_counts: dict[str, int | None] = {}
    code, out, err = _psql(
        container,
        user,
        target,
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'",
        runner=runner,
    )
    total_tables = int(out.strip().splitlines()[0]) if code == 0 and out.strip() else 0
    for table in _KEY_TABLES:
        code, out, err = _psql(
            container,
            user,
            target,
            f'SELECT count(*) FROM "{table}"',
            runner=runner,
        )
        table_counts[table] = (
            int(out.strip().splitlines()[0]) if code == 0 and out.strip() else None
        )
    ok = total_tables > 0 and all(count is not None for count in table_counts.values())
    return {
        "operation": "restore_postgres",
        "status": "ok" if ok else "partial",
        "target_db": target,
        "backup_file": str(path),
        "table_count": total_tables,
        "key_table_counts": table_counts,
        "verified": ok,
    }


def restore_openma_sqlite(
    backup_file: str | os.PathLike[str],
    *,
    target_path: str | os.PathLike[str],
    dry_run: bool = False,
    force: bool = False,
) -> dict:
    """把 OpenMA SQLite 备份恢复到目标文件（默认拒绝覆盖原库）。"""
    source = Path(backup_file).expanduser()
    target = Path(target_path).expanduser()
    if not source.is_file():
        raise BackupError(f"备份文件不存在: {source}")
    if source.stat().st_size <= 0:
        raise BackupError(f"备份文件为空: {source}")
    if target.exists() and not force:
        raise BackupError(f"目标文件已存在，拒绝覆盖: {target}（如需覆盖请显式 --force）")
    plan = {
        "operation": "restore_openma_sqlite",
        "backup_file": str(source),
        "target_path": str(target),
        "bytes": source.stat().st_size,
        "dry_run": bool(dry_run),
        "steps": [
            f"复制 {source.name} → {target}",
            "打开目标 SQLite 并校验 user 表数量",
        ],
    }
    if dry_run:
        plan["status"] = "dry_run"
        return plan
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(target.suffix + ".tmp")
    shutil.copy2(source, tmp_path)
    tmp_path.replace(target)
    tables: list[str] = []
    try:
        conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True)
        try:
            tables = [
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
                )
            ]
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {
            **plan,
            "status": "partial",
            "error": f"恢复后打开失败: {type(exc).__name__}: {exc}",
        }
    return {
        "operation": "restore_openma_sqlite",
        "status": "ok",
        "backup_file": str(source),
        "target_path": str(target),
        "bytes": target.stat().st_size,
        "table_count": len(tables),
        "tables": tables,
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cfap.backup",
        description="CFAP 备份与恢复（PostgreSQL / OpenMA SQLite / 配置 / 产物）",
    )
    sub = parser.add_subparsers(dest="command")

    backup_p = sub.add_parser("backup", help="执行一次完整备份")
    backup_p.add_argument("--backup-dir", default=None, help="备份根目录（默认 backups/）")
    backup_p.add_argument(
        "--components",
        default="postgres,openma,config,artifacts",
        help="逗号分隔的备份分量（默认全部）",
    )
    backup_p.add_argument("--pg-container", default=None)
    backup_p.add_argument("--pg-user", default=None)
    backup_p.add_argument("--pg-db", default=None)
    backup_p.add_argument("--openma-db", default=None)
    backup_p.add_argument("--timestamp", default=None, help="指定时间戳（默认当前 UTC 时间）")

    restore_pg = sub.add_parser("restore-postgres", help="恢复 PostgreSQL SQL 备份到指定库")
    restore_pg.add_argument("backup_file", help="pg_dump 生成的 .sql 文件")
    restore_pg.add_argument("--target-db", required=True, help="目标数据库名（默认不动 cfap 库）")
    restore_pg.add_argument("--pg-container", default=None)
    restore_pg.add_argument("--pg-user", default=None)
    restore_pg.add_argument("--dry-run", action="store_true", help="只打印恢复计划")
    restore_pg.add_argument("--force", action="store_true", help="允许覆盖已存在表/生产库")

    restore_oma = sub.add_parser("restore-openma", help="恢复 OpenMA SQLite 备份")
    restore_oma.add_argument("backup_file", help="OpenMA oma.db 备份文件")
    restore_oma.add_argument("--target", required=True, help="恢复目标文件路径")
    restore_oma.add_argument("--dry-run", action="store_true")
    restore_oma.add_argument("--force", action="store_true")

    drop_p = sub.add_parser("drop-database", help="删除演练用临时数据库（不允许 cfap 库）")
    drop_p.add_argument("target_db")
    drop_p.add_argument("--pg-container", default=None)
    drop_p.add_argument("--pg-user", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    configure_logging()
    if not args.command:
        _build_parser().print_help()
        return 2
    try:
        if args.command == "backup":
            components = [item.strip() for item in args.components.split(",") if item.strip()]
            manifest = run_backup(
                args.backup_dir,
                components=components,
                container=args.pg_container,
                user=args.pg_user,
                database=args.pg_db,
                openma_db=args.openma_db,
                timestamp_str=args.timestamp,
            )
            print(json.dumps(manifest, ensure_ascii=False, indent=2, default=str))
            return 0 if manifest.get("status") == "ok" else 1
        if args.command == "restore-postgres":
            result = restore_postgres(
                args.backup_file,
                target_db=args.target_db,
                container=args.pg_container,
                user=args.pg_user,
                dry_run=args.dry_run,
                force=args.force,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
            return 0 if result.get("status") in {"ok", "dry_run"} else 1
        if args.command == "restore-openma":
            result = restore_openma_sqlite(
                args.backup_file,
                target_path=args.target,
                dry_run=args.dry_run,
                force=args.force,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
            return 0 if result.get("status") in {"ok", "dry_run"} else 1
        if args.command == "drop-database":
            result = drop_database(
                args.target_db, container=args.pg_container, user=args.pg_user
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
            return 0 if result.get("status") == "ok" else 1
        return 2
    except BackupError as exc:
        print(json.dumps({"status": "refused", "error": str(exc)}, ensure_ascii=False, indent=2))
        return 2


if __name__ == "__main__":  # pragma: no cover - CLI 入口
    sys.exit(main())
