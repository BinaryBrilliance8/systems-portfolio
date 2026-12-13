import tempfile
import unittest
import os
import time
from pathlib import Path

from leasequeue import Queue
from leasequeue.runner import process_pending
from leasequeue.worker import validate_job


def crashing_handler(payload):
    os._exit(17)


def stalled_handler(payload):
    time.sleep(60)
    return {}


def invalid_result_handler(payload):
    return {"invalid": float("nan")} if payload.get("bad") else {"ok": True}


def oversized_result_handler(payload):
    return {"blob": "x" * 70000}


class RunnerTests(unittest.TestCase):
    def test_spawned_workers_commit_expected_results(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Queue(Path(temporary) / "q.sqlite") as queue:
                payloads = [{"record_id": i, "unicode": "λ", "values": [i, i + 1]} for i in range(16)]
                queue.enqueue_many([(str(i), payload) for i, payload in enumerate(payloads)])
                report = process_pending(queue, workers=2, run_timeout=30)
                self.assertEqual(report["stats"]["done"], 16)
                self.assertEqual(report["completed_this_run"], 16)
                for i, payload in enumerate(payloads):
                    self.assertEqual(queue.result(str(i)), validate_job(payload))

    def test_reject_bad_worker_counts(self):
        for value in (0, 17, True, 1.5):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    process_pending(None, workers=value)

    def test_dead_worker_reaches_dead_letter_limit(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Queue(Path(temporary) / "q.sqlite", max_attempts=1) as queue:
                queue.enqueue("crash", {})
                report = process_pending(queue, workers=1, handler=crashing_handler, run_timeout=20)
                self.assertEqual(report["stats"]["dead"], 1)
                self.assertEqual(report["failed_attempts"], 1)

    def test_handler_deadline_terminates_worker(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Queue(Path(temporary) / "q.sqlite", max_attempts=1, lease_seconds=30) as queue:
                queue.enqueue("stall", {})
                report = process_pending(queue, workers=1, handler=stalled_handler,
                                         job_timeout=0.5, run_timeout=20)
                self.assertEqual(report["stats"]["dead"], 1)
                self.assertEqual(report["worker_restarts"], 1)

    def test_run_deadline_leaves_recoverable_work(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "q.sqlite"
            with Queue(path, lease_seconds=30) as queue:
                queue.enqueue("stall", {})
                with self.assertRaises(TimeoutError):
                    process_pending(queue, workers=1, handler=stalled_handler,
                                    job_timeout=10, run_timeout=0.5)
            with Queue(path) as reopened:
                self.assertEqual(reopened.stats()["ready"], 1)

    def test_invalid_result_does_not_abort_other_jobs(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Queue(Path(temporary) / "q.sqlite", max_attempts=1) as queue:
                queue.enqueue_many([("bad", {"bad": True}), ("good", {})])
                report = process_pending(queue, workers=2, handler=invalid_result_handler)
                self.assertEqual(report["stats"]["dead"], 1)
                self.assertEqual(report["stats"]["done"], 1)
                self.assertEqual(queue.result("good"), {"ok": True})

    def test_oversized_result_is_failed_before_publication(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Queue(Path(temporary) / "q.sqlite", max_attempts=1) as queue:
                queue.enqueue("large", {})
                report = process_pending(queue, workers=1, handler=oversized_result_handler)
                self.assertEqual(report["stats"]["dead"], 1)
                self.assertIsNone(queue.result("large"))


if __name__ == "__main__":
    unittest.main()
