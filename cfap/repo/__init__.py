"""CFAP 仓储层：SQL 语句集中在此，Manager 不直接拼 SQL。

约定：每个仓储函数第一个参数是 psycopg 连接/游标所属连接（conn），
参数化查询，返回 models.py 中的 dataclass（或 None / list）。
"""

from __future__ import annotations

from uuid import UUID

from psycopg.types.json import Jsonb

from ..errors import ValidationError


def as_uuid(value, field_name: str = "id") -> UUID:
    """把 UUID / 字符串规范化为 uuid.UUID。"""
    if isinstance(value, UUID):
        return value
    if isinstance(value, str):
        try:
            return UUID(value)
        except ValueError as exc:
            raise ValidationError(f"{field_name} 不是合法 UUID: {value!r}") from exc
    raise ValidationError(f"{field_name} 必须是 UUID 或 UUID 字符串")


def jsonb(value):
    """JSONB 参数包装（None 原样返回）。"""
    if value is None:
        return None
    return Jsonb(value)


def advisory_xact_lock(conn, namespace: str, key: str) -> None:
    """事务级 advisory lock，用于在无唯一索引的表上序列化同名读写。

    使用两参数形式 `pg_advisory_xact_lock(hashtext(namespace), hashtext(key))`：
    - 事务结束（COMMIT/ROLLBACK）自动释放，不依赖显式解锁；
    - namespace 区分表（models / executors），避免跨表哈希碰撞互相阻塞。
    """
    conn.execute(
        "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
        (namespace, key),
    )
