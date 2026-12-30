"""租约测试（CFAP-02 §3.9 / §5）：认领 / 续期 / 过期 / 释放 / token 校验。"""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from cfap_test_helpers import CfapDBTestCase

from cfap.db import utcnow
from cfap.errors import LeaseHeld, LeaseLost, NotFoundError, ValidationError
from cfap.lease_manager import (
    DEFAULT_HEARTBEAT_INTERVAL_MS,
    DEFAULT_LEASE_TTL_MS,
    LeaseManager,
)


class LeaseDefaultsTests(unittest.TestCase):
    def test_default_ttl_and_heartbeat(self):
        # CFAP-02 §5.1 初始建议值
        self.assertEqual(DEFAULT_LEASE_TTL_MS, 60_000)
        self.assertEqual(DEFAULT_HEARTBEAT_INTERVAL_MS, 15_000)


class LeaseAcquireTests(CfapDBTestCase):
    def test_acquire_sets_lease_fields(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", now=t0)
        self.assertEqual(lease.task_id, task.id)
        self.assertEqual(lease.owner_id, "dispatcher-1")
        self.assertEqual(lease.lease_status, "active")
        self.assertIsInstance(lease.lease_token, uuid.UUID)
        self.assertEqual(lease.acquired_at, t0)
        self.assertEqual(lease.heartbeat_at, t0)
        self.assertEqual(lease.expires_at, t0 + timedelta(milliseconds=DEFAULT_LEASE_TTL_MS))
        self.assertIsNone(lease.released_at)

    def test_acquire_custom_ttl(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=5_000, now=t0)
        self.assertEqual(lease.expires_at, t0 + timedelta(seconds=5))

    def test_manager_level_default_ttl_override(self):
        task = self.create_queued_task()
        t0 = utcnow()
        manager = LeaseManager(self.conn, default_ttl_ms=1_000, heartbeat_interval_ms=250)
        self.assertEqual(manager.default_ttl_ms, 1_000)
        self.assertEqual(manager.heartbeat_interval_ms, 250)
        lease = manager.acquire(task.id, "dispatcher-1", now=t0)
        self.assertEqual(lease.expires_at, t0 + timedelta(seconds=1))

    def test_second_acquire_rejected_by_unique_index(self):
        task = self.create_queued_task()
        lease = self.leases.acquire(task.id, "dispatcher-1")
        with self.assertRaises(LeaseHeld):
            self.leases.acquire(task.id, "dispatcher-2")
        active = self.conn.execute(
            "SELECT count(*) AS n FROM task_leases WHERE task_id = %s AND lease_status = 'active'",
            (task.id,),
        ).fetchone()["n"]
        self.assertEqual(active, 1)
        # 确认兜底的是数据库部分唯一索引
        row = self.conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' "
            "AND indexname = 'uq_task_leases_active_task'"
        ).fetchone()
        self.assertIsNotNone(row)
        self.assertIn("UNIQUE", row["indexdef"].upper())
        self.assertIn("active", row["indexdef"])
        # 释放后可被其他实例认领
        self.leases.release(task.id, lease.lease_token)
        other = self.leases.acquire(task.id, "dispatcher-2")
        self.assertNotEqual(other.lease_token, lease.lease_token)
        self.assertEqual(other.lease_status, "active")

    def test_acquire_different_tasks_both_succeed(self):
        task_a = self.create_queued_task()
        task_b = self.create_queued_task()
        lease_a = self.leases.acquire(task_a.id, "dispatcher-1")
        lease_b = self.leases.acquire(task_b.id, "dispatcher-2")
        self.assertNotEqual(lease_a.lease_token, lease_b.lease_token)
        self.assertTrue(self.leases.has_active_lease(task_a.id))
        self.assertTrue(self.leases.has_active_lease(task_b.id))

    def test_acquire_validates_arguments(self):
        task = self.create_queued_task()
        with self.assertRaises(NotFoundError):
            self.leases.acquire(uuid.uuid4(), "dispatcher-1")
        with self.assertRaises(ValidationError):
            self.leases.acquire(task.id, "")
        with self.assertRaises(ValidationError):
            self.leases.acquire(task.id, "x" * 129)
        with self.assertRaises(ValidationError):
            self.leases.acquire(task.id, "dispatcher-1", ttl_ms=-1)
        with self.assertRaises(ValidationError):
            self.leases.acquire(task.id, "dispatcher-1", ttl_ms="sixty")
        with self.assertRaises(ValidationError):
            self.leases.acquire("not-a-uuid", "dispatcher-1")

    def test_acquire_does_not_change_task_status(self):
        task = self.create_queued_task()
        self.leases.acquire(task.id, "dispatcher-1")
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")


class LeaseRenewVerifyTests(CfapDBTestCase):
    def test_renew_extends_expiry_and_heartbeat(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=60_000, now=t0)
        t1 = t0 + timedelta(seconds=15)
        renewed = self.leases.renew(task.id, lease.lease_token, ttl_ms=60_000, now=t1)
        self.assertEqual(renewed.id, lease.id)
        self.assertEqual(renewed.lease_token, lease.lease_token)
        self.assertEqual(renewed.heartbeat_at, t1)
        self.assertEqual(renewed.expires_at, t1 + timedelta(seconds=60))
        self.assertEqual(renewed.lease_status, "active")
        self.assertEqual(renewed.owner_id, "dispatcher-1")

    def test_renew_with_wrong_token_or_task_or_owner(self):
        task = self.create_queued_task()
        other_task = self.create_queued_task()
        lease = self.leases.acquire(task.id, "dispatcher-1")
        other_lease = self.leases.acquire(other_task.id, "dispatcher-2")
        with self.assertRaises(LeaseLost):
            self.leases.renew(task.id, uuid.uuid4())
        with self.assertRaises(LeaseLost):
            self.leases.renew(task.id, other_lease.lease_token)
        with self.assertRaises(LeaseLost):
            self.leases.renew(task.id, lease.lease_token, owner_id="someone-else")
        # 正确 token + 正确 owner 可以续期
        renewed = self.leases.renew(task.id, lease.lease_token, owner_id="dispatcher-1")
        self.assertEqual(renewed.owner_id, "dispatcher-1")

    def test_renew_after_release_or_expiry_rejected(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        with self.assertRaises(LeaseLost):
            self.leases.renew(task.id, lease.lease_token, now=t0 + timedelta(seconds=2))
        self.leases.release(task.id, lease.lease_token, now=t0 + timedelta(milliseconds=500))
        with self.assertRaises(LeaseLost):
            self.leases.renew(task.id, lease.lease_token, now=t0 + timedelta(milliseconds=600))

    def test_verify_valid_and_invalid(self):
        task = self.create_queued_task()
        other_task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=60_000, now=t0)
        verified = self.leases.verify(lease.lease_token, task_id=task.id, now=t0)
        self.assertEqual(verified.id, lease.id)
        # 不传 task_id 也可以校验
        self.assertEqual(self.leases.verify(lease.lease_token, now=t0).id, lease.id)
        with self.assertRaises(LeaseLost):
            self.leases.verify(uuid.uuid4())
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, task_id=other_task.id, now=t0)
        with self.assertRaises(ValidationError):
            self.leases.verify("not-a-uuid")
        # 过期后（即使未回收）verify 拒绝
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, task_id=task.id, now=t0 + timedelta(seconds=61))
        # 释放后拒绝
        self.leases.release(task.id, lease.lease_token, now=t0)
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, now=t0)

    def test_get_active_lease_and_has_active_lease(self):
        task = self.create_queued_task()
        t0 = utcnow()
        self.assertIsNone(self.leases.get_active_lease(task.id, now=t0))
        self.assertFalse(self.leases.has_active_lease(task.id, now=t0))
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        self.assertEqual(self.leases.get_active_lease(task.id, now=t0).id, lease.id)
        self.assertTrue(self.leases.has_active_lease(task.id, now=t0))
        # 过期后（未回收）不再视为有效租约
        self.assertIsNone(self.leases.get_active_lease(task.id, now=t0 + timedelta(seconds=2)))
        self.assertFalse(self.leases.has_active_lease(task.id, now=t0 + timedelta(seconds=2)))


class LeaseReleaseTests(CfapDBTestCase):
    def test_release_marks_lease_released(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", now=t0)
        t1 = t0 + timedelta(seconds=3)
        released = self.leases.release(task.id, lease.lease_token, now=t1)
        self.assertEqual(released.lease_status, "released")
        self.assertEqual(released.released_at, t1)
        self.assertIsNone(self.leases.get_active_lease(task.id, now=t1))
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, now=t1)
        # 重复释放被拒
        with self.assertRaises(LeaseLost):
            self.leases.release(task.id, lease.lease_token, now=t1)
        # 新租约生成新 token，旧 token 仍无效
        new_lease = self.leases.acquire(task.id, "dispatcher-2", now=t1)
        self.assertNotEqual(new_lease.lease_token, lease.lease_token)
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, now=t1)
        self.assertEqual(self.leases.verify(new_lease.lease_token, now=t1).id, new_lease.id)

    def test_release_with_wrong_token_or_expired(self):
        task = self.create_queued_task()
        other_task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        other_lease = self.leases.acquire(other_task.id, "dispatcher-2", now=t0)
        with self.assertRaises(LeaseLost):
            self.leases.release(task.id, uuid.uuid4(), now=t0)
        with self.assertRaises(LeaseLost):
            self.leases.release(task.id, other_lease.lease_token, now=t0)
        with self.assertRaises(LeaseLost):
            self.leases.release(task.id, lease.lease_token, now=t0 + timedelta(seconds=2))

    def test_expired_lease_cannot_be_released(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        with self.assertRaises(LeaseLost):
            self.leases.release(task.id, lease.lease_token, now=t0 + timedelta(seconds=5))
        # 租约仍是 active（等待 expire_stale 回收）
        self.assertEqual(
            self.leases.get_active_lease(task.id, now=t0).lease_status, "active"
        )


class LeaseExpiryTests(CfapDBTestCase):
    def test_expire_stale_and_reclaim(self):
        task = self.create_queued_task()
        t0 = utcnow()
        lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)

        # 未过期：不回收
        self.assertEqual(self.leases.expire_stale(t0 + timedelta(milliseconds=500)), [])
        self.assertIsNotNone(self.leases.get_active_lease(task.id, now=t0))
        self.assertEqual(
            self.conn.execute(
                "SELECT lease_status FROM task_leases WHERE id = %s", (lease.id,)
            ).fetchone()["lease_status"],
            "active",
        )

        # 过期：expire_stale 把状态置为 expired
        t_expired = t0 + timedelta(seconds=5)
        expired = self.leases.expire_stale(t_expired)
        self.assertEqual([l.id for l in expired], [lease.id])
        self.assertEqual(expired[0].lease_status, "expired")
        status = self.conn.execute(
            "SELECT lease_status FROM task_leases WHERE id = %s", (lease.id,)
        ).fetchone()["lease_status"]
        self.assertEqual(status, "expired")
        self.assertIsNone(self.leases.get_active_lease(task.id, now=t_expired))

        # 旧 token 失效
        with self.assertRaises(LeaseLost):
            self.leases.verify(lease.lease_token, now=t_expired)
        with self.assertRaises(LeaseLost):
            self.leases.renew(task.id, lease.lease_token, now=t_expired)

        # 过期后可重新认领（新 token）
        new_lease = self.leases.acquire(task.id, "dispatcher-2", now=t_expired)
        self.assertEqual(new_lease.lease_status, "active")
        self.assertNotEqual(new_lease.lease_token, lease.lease_token)
        self.assertEqual(new_lease.owner_id, "dispatcher-2")
        self.assertEqual(self.leases.verify(new_lease.lease_token, now=t_expired).id, new_lease.id)

    def test_expired_token_cannot_update_task(self):
        task = self.create_queued_task()
        t0 = utcnow()
        old_lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        t_expired = t0 + timedelta(seconds=5)
        self.leases.expire_stale(t_expired)
        new_lease = self.leases.acquire(task.id, "dispatcher-2", now=t_expired)
        # 旧 token（已过期）不得更新任务
        with self.assertRaises(LeaseLost):
            self.tasks.transition_task(
                task.id, "dispatching", lease_token=old_lease.lease_token
            )
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")
        # 新 token 可以
        dispatched = self.tasks.transition_task(
            task.id, "dispatching", lease_token=new_lease.lease_token
        )
        self.assertEqual(dispatched.status, "dispatching")

    def test_lease_expiry_does_not_create_execution_or_change_task(self):
        task = self.create_queued_task()
        t0 = utcnow()
        self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        self.leases.expire_stale(t0 + timedelta(seconds=5))
        # CFAP-02 §5.3：严禁仅凭 Lease 过期就立即创建新的 Agent 执行
        self.assertEqual(self.executions.list_executions(task.id), [])
        self.assertEqual(self.tasks.get_task(task.id).status, "queued")

    def test_acquire_auto_expires_stale_active_lease(self):
        task = self.create_queued_task()
        t0 = utcnow()
        old_lease = self.leases.acquire(task.id, "dispatcher-1", ttl_ms=1_000, now=t0)
        # 未显式调用 expire_stale，直接在过期后重新认领
        new_lease = self.leases.acquire(task.id, "dispatcher-2", now=t0 + timedelta(seconds=5))
        self.assertNotEqual(new_lease.lease_token, old_lease.lease_token)
        old_status = self.conn.execute(
            "SELECT lease_status FROM task_leases WHERE id = %s", (old_lease.id,)
        ).fetchone()["lease_status"]
        self.assertEqual(old_status, "expired")
        active = self.conn.execute(
            "SELECT count(*) AS n FROM task_leases WHERE task_id = %s AND lease_status = 'active'",
            (task.id,),
        ).fetchone()["n"]
        self.assertEqual(active, 1)

    def test_lease_history_listing(self):
        task = self.create_queued_task()
        t0 = utcnow()
        first = self.leases.acquire(task.id, "dispatcher-1", now=t0)
        self.leases.release(task.id, first.lease_token, now=t0 + timedelta(seconds=1))
        second = self.leases.acquire(task.id, "dispatcher-2", now=t0 + timedelta(seconds=2))
        history = self.leases.list_leases(task.id)
        self.assertEqual({l.id for l in history}, {first.id, second.id})
        statuses = {l.id: l.lease_status for l in history}
        self.assertEqual(statuses[first.id], "released")
        self.assertEqual(statuses[second.id], "active")


if __name__ == "__main__":
    unittest.main()
