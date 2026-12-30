"""CFAP 数据库连接与事务辅助。

连接串只从环境变量 `CFAP_DATABASE_URL` 读取，代码中不包含任何口令或 DSN。
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator
from datetime import UTC, datetime

import psycopg
from psycopg.rows import dict_row

ENV_DATABASE_URL = "CFAP_DATABASE_URL"


def utcnow() -> datetime:
    """统一 UTC 时间（TIMESTAMPTZ）。"""
    return datetime.now(UTC)


def database_url() -> str:
    """读取连接串；未设置时抛 RuntimeError，避免静默回退到硬编码 DSN。"""
    url = os.environ.get(ENV_DATABASE_URL)
    if not url:
        raise RuntimeError(
            f"环境变量 {ENV_DATABASE_URL} 未设置；CFAP 数据层必须从该变量读取 PostgreSQL DSN"
        )
    return url


def connect(url: str | None = None, *, autocommit: bool = False) -> psycopg.Connection:
    """建立连接（dict_row 行工厂，UTC 会话时区）。"""
    conn = psycopg.connect(url or database_url(), row_factory=dict_row, autocommit=autocommit)
    with conn.cursor() as cur:
        # SET TIME ZONE 是会话级设置，提交后依然生效；提交一次避免连接带着隐式事务返回。
        cur.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


@contextlib.contextmanager
def transaction(conn: psycopg.Connection) -> Iterator[psycopg.Connection]:
    """事务辅助。

    - 当前没有事务时：开启事务，正常退出提交，异常回滚。
    - 当前已在事务中时（例如测试外层事务）：使用 SAVEPOINT，异常只回滚到保存点。
    状态更新与事件写入必须在同一个 `transaction(conn)` 块内完成（CFAP-02 §4.5）。
    """
    with conn.transaction():
        yield conn
