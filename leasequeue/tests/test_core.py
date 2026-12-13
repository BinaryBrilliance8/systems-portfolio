from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sqlite3
import sys
import tempfile
import unittest

from leasequeue import CapacityExceeded, Conflict, Queue


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now

    def advance(self, amount):
        self.now += amount


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="leasequeue-test-")
        self.path = Path(self.temp.name) / "queue.sqlite3"
        self.clock = Clock()

    def tearDown(self):
        self.temp.cleanup()

    def open(self, **kwargs):
        return Queue(self.path, clock=self.clock, **kwargs)

    def test_complete_is_atomic_and_idempotent(self):
        with self.open() as queue:
            self.assertTrue(queue.enqueue("a", {"x": 3}))
            self.assertFalse(queue.enqueue("a", {"x": 3}))
            lease = queue.claim()
            self.assertEqual(lease.payload, {"x": 3})
            self.assertTrue(queue.complete(lease, {"answer": 6}))
            self.assertFalse(queue.complete(lease, {"answer": 999}))
            self.assertEqual(queue.result("a"), {"answer": 6})
            self.assertIsNone(queue.claim())
            self.assertEqual(queue.stats()["done"], 1)
        with self.open() as reopened:
            self.assertEqual(reopened.result("a"), {"answer": 6})

    def test_conflicting_duplicate_does_not_change_original(self):
        with self.open() as queue:
            queue.enqueue("a", {"x": 3})
            with self.assertRaises(Conflict):
                queue.enqueue("a", {"x": 4})
            self.assertEqual(queue.claim().payload, {"x": 3})

    def test_json_key_order_is_not_a_conflict(self):
        with self.open() as queue:
            queue.enqueue("a", {"x": 1, "y": 2})
            self.assertFalse(queue.enqueue("a", {"y": 2, "x": 1}))

    def test_expired_lease_fences_old_generation(self):
        with self.open(lease_seconds=5) as queue:
            queue.enqueue("a", {"x": 3})
            old = queue.claim()
            self.clock.advance(5)
            self.assertEqual(queue.reclaim_expired(), 1)
            current = queue.claim()
            self.assertNotEqual(old.generation, current.generation)
            self.assertFalse(queue.complete(old, {"wrong": True}))
            self.assertFalse(queue.fail(old, "late failure"))
            self.assertTrue(queue.complete(current, {"correct": True}))
            self.assertEqual(queue.result("a"), {"correct": True})

    def test_completion_at_deadline_is_rejected(self):
        with self.open(lease_seconds=5) as queue:
            queue.enqueue("a", {})
            lease = queue.claim()
            self.clock.advance(5)
            self.assertFalse(queue.complete(lease, {"late": True}))
            self.assertIsNone(queue.result("a"))
            self.assertEqual(queue.stats()["ready"], 1)

    def test_restart_invalidates_old_epoch_and_recovers_job(self):
        with self.open() as queue:
            queue.enqueue("a", {})
            old = queue.claim()
        with self.open() as queue:
            self.assertFalse(queue.complete(old, {"stale": True}))
            current = queue.claim()
            self.assertNotEqual(current.epoch, old.epoch)
            self.assertTrue(queue.complete(current, {"ok": True}))
            self.assertEqual(queue.snapshot()[0]["attempts"], 2)

    def test_poison_job_dies_at_attempt_budget(self):
        with self.open(max_attempts=3) as queue:
            queue.enqueue("poison", {})
            for attempt in range(1, 4):
                lease = queue.claim()
                self.assertIsNotNone(lease)
                self.assertTrue(queue.fail(lease, "expected handler error"))
                self.assertEqual(queue.snapshot()[0]["attempts"], attempt)
            self.assertIsNone(queue.claim())
            self.assertEqual(queue.stats()["dead"], 1)
            self.assertEqual(queue.stats()["ready"], 0)

    def test_expiry_exhausts_attempt_budget(self):
        with self.open(max_attempts=1, lease_seconds=2) as queue:
            queue.enqueue("a", {})
            queue.claim()
            self.clock.advance(2)
            self.assertEqual(queue.reclaim_expired(), 1)
            self.assertEqual(queue.stats()["dead"], 1)
            self.assertIsNone(queue.claim())

    def test_restart_exhausts_attempt_budget(self):
        with self.open(max_attempts=1) as queue:
            queue.enqueue("a", {})
            queue.claim()
        with self.open(max_attempts=1) as queue:
            self.assertEqual(queue.stats()["dead"], 1)
            self.assertIsNone(queue.claim())

    def test_batch_conflict_rolls_back_all_new_rows(self):
        with self.open() as queue:
            queue.enqueue("existing", {"x": 1})
            with self.assertRaises(Conflict):
                queue.enqueue_many([("new", {}), ("existing", {"x": 2})])
            self.assertEqual([r["job_id"] for r in queue.snapshot()], ["existing"])

    def test_batch_duplicate_and_internal_conflict(self):
        with self.open() as queue:
            self.assertEqual(queue.enqueue_many([("a", {}), ("a", {})]), 1)
            with self.assertRaises(Conflict):
                queue.enqueue_many([("b", {"x": 1}), ("b", {"x": 2})])
            self.assertEqual(queue.stats()["total"], 1)

    def test_capacity_counts_pending_and_all_rows_separately(self):
        with self.open(max_pending=1, max_total_jobs=2) as queue:
            queue.enqueue("a", {})
            self.assertFalse(queue.enqueue("a", {}))
            with self.assertRaises(CapacityExceeded):
                queue.enqueue("b", {})
            first = queue.claim()
            with self.assertRaises(CapacityExceeded):
                queue.enqueue("b", {})
            queue.complete(first, {})
            self.assertTrue(queue.enqueue("b", {}))
            queue.complete(queue.claim(), {})
            with self.assertRaises(CapacityExceeded):
                queue.enqueue("c", {})
            self.assertEqual(queue.stats()["total"], 2)

    def test_capacity_failure_is_batch_atomic(self):
        with self.open(max_pending=1) as queue:
            with self.assertRaises(CapacityExceeded):
                queue.enqueue_many([("a", {}), ("b", {})])
            self.assertEqual(queue.stats()["total"], 0)

    def test_batch_size_is_bounded(self):
        with self.open() as queue:
            with self.assertRaises(ValueError):
                queue.enqueue_many([(str(i), {}) for i in range(257)])
            self.assertEqual(queue.stats()["total"], 0)

    def test_empty_queue_and_batch(self):
        with self.open() as queue:
            self.assertIsNone(queue.claim())
            self.assertIsNone(queue.result("unknown"))
            self.assertEqual(queue.enqueue_many([]), 0)
            self.assertEqual(queue.reclaim_expired(), 0)

    def test_state_counts_match_explicit_lifecycle_model(self):
        def check(queue, ready, leased, done, dead):
            self.assertEqual(queue.stats(), {
                "ready": ready, "leased": leased, "done": done,
                "dead": dead, "total": ready + leased + done + dead,
            })
        with self.open(max_attempts=2, lease_seconds=5) as queue:
            check(queue, 0, 0, 0, 0)
            queue.enqueue_many([("a", {}), ("b", {}), ("c", {})])
            check(queue, 3, 0, 0, 0)
            lease = queue.claim()
            check(queue, 2, 1, 0, 0)
            queue.fail(lease, "retry once")
            check(queue, 3, 0, 0, 0)
            queue.complete(queue.claim(), {})
            check(queue, 2, 0, 1, 0)
            queue.claim()
            check(queue, 1, 1, 1, 0)
            self.clock.advance(5)
            queue.reclaim_expired()
            check(queue, 2, 0, 1, 0)
            queue.fail(queue.claim(), "second attempt failed")
            check(queue, 1, 0, 1, 1)
            queue.claim()
            check(queue, 0, 1, 1, 1)
        with self.open(max_attempts=2, lease_seconds=5) as reopened:
            check(reopened, 1, 0, 1, 1)
            reopened.complete(reopened.claim(), {})
            check(reopened, 0, 0, 2, 1)

    def test_snapshot_is_bounded_and_can_be_paginated_without_gaps(self):
        with self.open(max_pending=2000) as queue:
            jobs = [(f"job-{index}", {}) for index in range(1002)]
            for offset in range(0, len(jobs), 256):
                queue.enqueue_many(jobs[offset:offset + 256])
            first = queue.snapshot()
            self.assertEqual(len(first), 1000)
            second = queue.snapshot(after_seq=first[-1]["seq"])
            self.assertEqual(len(second), 2)
            rows = first + second
            self.assertEqual([row["job_id"] for row in rows], [job_id for job_id, _ in jobs])
            self.assertTrue(all("payload" not in row and "result" not in row for row in rows))
            self.assertEqual(queue.snapshot(after_seq=second[-1]["seq"]), [])
            with self.assertRaises(ValueError):
                queue.snapshot(limit=1001)
            with self.assertRaises(ValueError):
                queue.snapshot(after_seq=-1)

    def test_invalid_id_payload_and_json_are_rejected(self):
        with self.open(max_payload_bytes=32) as queue:
            cases = [("", {}), (None, {}), ("x", []),
                     ("x", {"number": float("nan")}),
                     ("x", {"text": "x" * 100})]
            for job_id, payload in cases:
                with self.subTest(job_id=job_id, payload=payload):
                    with self.assertRaises(ValueError):
                        queue.enqueue(job_id, payload)
            self.assertEqual(queue.stats()["total"], 0)

    def test_second_coordinator_rejected_in_another_process(self):
        source = '''
import sys
from leasequeue import Queue
try:
    with Queue(sys.argv[1]):
        pass
except RuntimeError as error:
    print(type(error).__name__)
    raise SystemExit(17)
raise SystemExit(0)
'''
        with self.open() as queue:
            child = subprocess.run(
                [sys.executable, "-c", source, str(self.path)],
                text=True, capture_output=True, timeout=10,
                cwd=Path(__file__).resolve().parents[1],
            )
            self.assertEqual(child.returncode, 17, child.stderr + child.stdout)
            self.assertEqual(child.stdout.strip(), "QueueBusy")
            queue.enqueue("still-usable", {})
        with self.open() as reopened:
            self.assertEqual(reopened.stats()["ready"], 1)

    def test_sql_abort_rolls_back_completion_and_counters(self):
        with self.open() as queue:
            queue.enqueue("a", {})
            lease = queue.claim()
            queue._db().execute("""CREATE TRIGGER inject_abort AFTER UPDATE OF status ON jobs
                WHEN NEW.status='done' BEGIN SELECT RAISE(ABORT, 'injected statement failure'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                queue.complete(lease, {"answer": 42})
            self.assertEqual(queue.stats(), {"ready": 0, "leased": 1, "done": 0, "dead": 0, "total": 1})
            self.assertIsNone(queue.result("a"))
            self.assertFalse(queue._db().in_transaction)
            queue._db().execute("DROP TRIGGER inject_abort")
            self.assertTrue(queue.complete(lease, {"answer": 42}))

    def test_clock_sample_occurs_after_transaction_acquisition(self):
        with self.open() as queue:
            def checked_clock():
                self.assertTrue(queue._db().in_transaction)
                return self.clock.now
            queue._clock = checked_clock
            queue.enqueue("a", {})
            lease = queue.claim()
            queue.reclaim_expired()
            self.assertTrue(queue.complete(lease, {}))

    def test_unsupported_wal_runtime_is_rejected(self):
        from leasequeue.core import _wal_is_fixed
        for version in ((3, 50, 4), (3, 51, 2), (3, 44, 5)):
            self.assertFalse(_wal_is_fixed(version))
        for version in ((3, 51, 3), (3, 44, 6), (3, 50, 7), (3, 52, 0)):
            self.assertTrue(_wal_is_fixed(version))
        if not _wal_is_fixed(sqlite3.sqlite_version_info):
            with self.assertRaisesRegex(ValueError, "WAL requires"):
                self.open(journal_mode="WAL")


if __name__ == "__main__":
    unittest.main()
