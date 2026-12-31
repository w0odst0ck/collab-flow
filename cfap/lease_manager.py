"""任务租约管理（CFAP-02 §3.9 / §5）。

- 默认 Lease TTL 60s、心跳 15s（CFAP-02 §5.1 建议值，均可通过参数覆盖）。
- 同一 Task 同一时刻只能有一个 active 租约：由 task_leases 的部分唯一索引兜底。
- 每次认领生成新的 lease_token；旧 token 不得再更新任务（抛 LeaseLost）。
- 租约过期只流转租约状态、允许重新认领，不会创建新的 Execution
  （CFAP-02 §5.3：严禁仅凭 Lease 过期就立即创建新的 Agent 执行）。
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timedelta

import psycopg

from .db import transaction, utcnow
from .errors import LeaseHeld, LeaseLost, NotFoundError, ValidationError
from .models import TaskLease
from .repo import as_uuid
from .repo import leases as leases_repo
from .repo import tasks as tasks_repo

DEFAULT_LEASE_TTL_MS = 60_000
DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000

_ACTIVE_LEASE_UNIQUE_INDEX = "uq_task_leases_active_task"

logger = logging.getLogger(__name__)


class LeaseManager:
    def __init__(
        self,
        conn,
        *,
        default_ttl_ms: int = DEFAULT_LEASE_TTL_MS,
        heartbeat_interval_ms: int = DEFAULT_HEARTBEAT_INTERVAL_MS,
    ):
        self.conn = conn
        self.default_ttl_ms = default_ttl_ms
        self.heartbeat_interval_ms = heartbeat_interval_ms

    # ------------------------------------------------------------------ helpers
    def _ttl(self, ttl_ms) -> int:
        ttl = self.default_ttl_ms if ttl_ms is None else ttl_ms
        if isinstance(ttl, bool) or not isinstance(ttl, int):
            raise ValidationError(f"ttl_ms 必须是整数毫秒: {ttl!r}")
        if ttl < 0:
            raise ValidationError(f"ttl_ms 不能为负: {ttl!r}")
        return ttl

    @staticmethod
    def _now(now) -> datetime:
        if now is None:
            return utcnow()
        if not isinstance(now, datetime):
            raise ValidationError("now 必须是 datetime")
        return now if now.tzinfo is not None else now.replace(tzinfo=utcnow().tzinfo)

    @staticmethod
    def _expires(now: datetime, ttl_ms: int) -> datetime:
        return now + timedelta(milliseconds=ttl_ms)

    @staticmethod
    def _is_stale(lease: TaskLease, now: datetime) -> bool:
        return lease.expires_at is not None and lease.expires_at <= now

    # ------------------------------------------------------------------ API
    def acquire(self, task_id, owner_id: str, ttl_ms: int | None = None, *, now: datetime | None = None) -> TaskLease:
        """认领 Task 租约。

        同一 Task 已有 active 租约（且未过期）时抛 `LeaseHeld`（唯一索引兜底）。
        已过期但尚未回收的 active 租约，会在认领前就地标记为 expired 后重新认领。
        """
        if not isinstance(owner_id, str) or not owner_id:
            raise ValidationError("owner_id 必须是非空字符串")
        if len(owner_id) > 128:
            raise ValidationError("owner_id 长度不能超过 128")
        ttl = self._ttl(ttl_ms)
        now = self._now(now)
        expires_at = self._expires(now, ttl)
        task_uuid = as_uuid(task_id, "task_id")

        with transaction(self.conn):
            task = tasks_repo.get_for_update(self.conn, task_uuid)
            if task is None:
                raise NotFoundError(f"Task 不存在: {task_id}")
            # 清理本任务已过期的 active 租约（只改租约状态，不触发执行）
            leases_repo.expire_expired_for_task(self.conn, task_uuid, now)
            try:
                with self.conn.transaction():
                    lease = leases_repo.insert(
                        self.conn,
                        task_id=task_uuid,
                        owner_id=owner_id,
                        lease_token=uuid.uuid4(),
                        acquired_at=now,
                        expires_at=expires_at,
                        heartbeat_at=now,
                    )
            except psycopg.errors.UniqueViolation as exc:
                constraint = getattr(getattr(exc, "diag", None), "constraint_name", None)
                if constraint == _ACTIVE_LEASE_UNIQUE_INDEX:
                    raise LeaseHeld(f"Task {task_id} 已存在有效租约") from exc
                raise
        logger.info(
            "租约认领: task_id=%s owner_id=%s lease_id=%s expires_at=%s",
            task_uuid,
            owner_id,
            lease.id,
            expires_at.isoformat(),
        )
        return lease

    def renew(
        self,
        task_id,
        token,
        ttl_ms: int | None = None,
        *,
        owner_id: str | None = None,
        now: datetime | None = None,
    ) -> TaskLease:
        """续期（每次心跳调用）。token 无效 / 已过期 / 不属于该 Task 时抛 `LeaseLost`。"""
        ttl = self._ttl(ttl_ms)
        now = self._now(now)
        task_uuid = as_uuid(task_id, "task_id")
        token_uuid = as_uuid(token, "lease_token")

        with transaction(self.conn):
            lease = leases_repo.get_active_by_token(self.conn, token_uuid)
            if lease is None or lease.task_id != task_uuid:
                raise LeaseLost(f"租约无效或不属于 Task {task_id}")
            if owner_id is not None and lease.owner_id != owner_id:
                raise LeaseLost("租约持有者不匹配")
            if self._is_stale(lease, now):
                raise LeaseLost("租约已过期，不能续期")
            updated = leases_repo.renew(
                self.conn,
                lease.id,
                expires_at=self._expires(now, ttl),
                heartbeat_at=now,
            )
            if updated is None:
                raise LeaseLost("租约续期失败：租约已不是 active")
            return updated

    def release(self, task_id, token, *, now: datetime | None = None) -> TaskLease:
        """释放租约（正常结束）。token 无效 / 已过期时抛 `LeaseLost`。"""
        now = self._now(now)
        task_uuid = as_uuid(task_id, "task_id")
        token_uuid = as_uuid(token, "lease_token")

        with transaction(self.conn):
            lease = leases_repo.get_active_by_token(self.conn, token_uuid)
            if lease is None or lease.task_id != task_uuid:
                raise LeaseLost(f"租约无效或不属于 Task {task_id}")
            if self._is_stale(lease, now):
                raise LeaseLost("租约已过期，不能释放")
            updated = leases_repo.release(self.conn, lease.id, released_at=now)
            if updated is None:
                raise LeaseLost("租约释放失败：租约已不是 active")
            logger.info("租约释放: task_id=%s lease_id=%s", task_uuid, updated.id)
            return updated

    def verify(self, token, *, task_id=None, now: datetime | None = None) -> TaskLease:
        """校验 lease_token：有效则返回租约，否则抛 `LeaseLost`。

        有效 = lease_status 为 active、未过期、且（若给定 task_id）属于该 Task。
        """
        now = self._now(now)
        token_uuid = as_uuid(token, "lease_token")
        lease = leases_repo.get_active_by_token(self.conn, token_uuid)
        if lease is None:
            raise LeaseLost("租约 token 无效或已释放/过期")
        if task_id is not None and lease.task_id != as_uuid(task_id, "task_id"):
            raise LeaseLost(f"租约 token 不属于 Task {task_id}")
        if self._is_stale(lease, now):
            raise LeaseLost("租约已过期")
        return lease

    def get_active_lease(self, task_id, *, now: datetime | None = None) -> TaskLease | None:
        """返回 Task 当前有效的 active 租约（未过期），否则 None。"""
        now = self._now(now)
        lease = leases_repo.get_active_for_task(self.conn, task_id)
        if lease is None or self._is_stale(lease, now):
            return None
        return lease

    def has_active_lease(self, task_id, *, now: datetime | None = None) -> bool:
        return self.get_active_lease(task_id, now=now) is not None

    def expire_stale(self, now: datetime | None = None) -> list[TaskLease]:
        """回收所有已过期的 active 租约（CFAP-02 §5.3 第 1 步）。

        只把租约状态置为 expired，不创建 Execution、不改 Task 状态。
        返回本次被回收的租约列表。
        """
        now = self._now(now)
        with transaction(self.conn):
            expired = leases_repo.expire_stale(self.conn, now)
        if expired:
            logger.info("回收过期租约: count=%s", len(expired))
        return expired

    def list_leases(self, task_id) -> list[TaskLease]:
        return leases_repo.list_by_task(self.conn, task_id)
