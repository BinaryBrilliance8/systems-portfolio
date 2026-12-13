"""Actor/worker integration tests, including real worker termination.

Only these test handlers use filesystem gates. They are trusted test fixtures,
not exposed by the HTTP API or the default validation handler.
"""
from __future__ import annotations

import multiprocessing
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from leasequeue import CapacityExceeded, Conflict, Queue
from leasequeue.engine import Broker, Busy


def controlled_handler(payload):
    if payload.get("fail"):
        raise ValueError("intentional test handler failure")
    if payload.get("started"):
        Path(payload["started"]).write_text(str(os.getpid()))
    if payload.get("gate"):
        deadline = time.monotonic() + 20
        while not Path(payload["gate"]).exists():
            if time.monotonic() > deadline:
                raise TimeoutError("test gate was not released")
            time.sleep(0.005)
    return {"answer": payload.get("value", 0) * 2}


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="leasequeue-engine-test-")
        self.path = Path(self.temporary.name) / "jobs.sqlite"
        self.brokers = []

    def tearDown(self):
        for broker in reversed(self.brokers):
            broker.close(grace=0.1)
        self.temporary.cleanup()

    def start(self, **kwargs):
        broker = Broker(self.path, workers=kwargs.pop("workers", 1),
                        handler=kwargs.pop("handler", controlled_handler), **kwargs)
        self.brokers.append(broker)
        broker.start()
        return broker

    def call(self, broker, operation, *args, **kwargs):
        return broker.submit(operation, *args, **kwargs).result(timeout=10)

    def wait_until(self, predicate, message, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.01)
        self.fail(message)

    def terminal(self, broker, job_id, expected="done"):
        def check():
            job = self.call(broker, "get", job_id)
            return job if job and job["status"] == expected else None
        return self.wait_until(check, f"job {job_id} did not become {expected}")

    def test_background_execution_and_persistent_results(self):
        broker = self.start(workers=2)
        for i in range(12):
            response = self.call(broker, "enqueue", f"job-{i}", {"value": i})
            self.assertTrue(response["inserted"])
        for i in range(12):
            job = self.terminal(broker, f"job-{i}")
            self.assertEqual(job["result"], {"answer": i * 2})
        self.assertEqual(self.call(broker, "stats")["done"], 12)
        broker.close(grace=1)
        with Queue(self.path) as queue:
            self.assertEqual(queue.result("job-11"), {"answer": 22})

    def test_duplicate_and_conflict_preserve_original(self):
        broker = self.start()
        self.call(broker, "enqueue", "same", {"value": 4})
        duplicate = self.call(broker, "enqueue", "same", {"value": 4})
        self.assertFalse(duplicate["inserted"])
        with self.assertRaises(Conflict):
            self.call(broker, "enqueue", "same", {"value": 99})
        self.assertEqual(self.terminal(broker, "same")["result"], {"answer": 8})

    def test_dead_retry_preserves_fencing_generation(self):
        broker = self.start(max_attempts=1)
        self.call(broker, "enqueue", "bad", {"fail": True})
        first = self.terminal(broker, "bad", "dead")
        self.assertEqual(first["attempts"], 1)
        self.assertTrue(self.call(broker, "retry", "bad"))
        second = self.terminal(broker, "bad", "dead")
        self.assertGreater(second["generation"], first["generation"])
        self.assertEqual(second["attempts"], 1)
        self.assertFalse(self.call(broker, "retry", "missing"))

    def test_actual_worker_kill_is_replaced_and_job_recovers(self):
        gate = Path(self.temporary.name) / "gate"
        started = Path(self.temporary.name) / "started"
        broker = self.start(max_attempts=3)
        self.call(broker, "enqueue", "kill", {"gate": str(gate), "started": str(started), "value": 7})
        self.wait_until(lambda: started.exists() and started.read_text().isdigit(), "worker never entered handler")
        victim = int(started.read_text())
        self.assertIn(victim, broker.worker_pids)
        os.kill(victim, signal.SIGKILL)
        self.wait_until(lambda: victim not in broker.worker_pids and broker.worker_pids,
                        "dead worker was not replaced")
        gate.touch()
        job = self.terminal(broker, "kill")
        self.assertEqual(job["attempts"], 2)
        self.assertEqual(job["result"], {"answer": 14})
        self.assertGreaterEqual(self.call(broker, "metrics")["worker_restarts_total"], 1)

    def test_capacity_rejects_while_work_is_inflight(self):
        gate = Path(self.temporary.name) / "gate"
        broker = self.start(max_pending=1, max_total_jobs=1)
        self.call(broker, "enqueue", "one", {"gate": str(gate)})
        with self.assertRaises(CapacityExceeded):
            self.call(broker, "enqueue", "two", {})
        gate.touch()
        self.terminal(broker, "one")
        with self.assertRaises(CapacityExceeded):
            self.call(broker, "enqueue", "two", {})

    def test_grace_deadline_preserves_work_and_releases_children(self):
        gate = Path(self.temporary.name) / "gate"
        started = Path(self.temporary.name) / "started"
        broker = self.start()
        self.call(broker, "enqueue", "unfinished", {"gate": str(gate), "started": str(started), "value": 6})
        self.wait_until(lambda: started.exists(), "handler never started")
        pids = set(broker.worker_pids)
        broker.close(grace=0.05)
        self.assertFalse(broker.healthy)
        self.assertFalse(pids.intersection(child.pid for child in multiprocessing.active_children()))
        with self.assertRaises(Busy):
            broker.submit("stats")
        gate.touch()
        recovered = self.start()
        self.assertEqual(self.terminal(recovered, "unfinished")["result"], {"answer": 12})

    def test_second_owner_cannot_start(self):
        first = self.start()
        second = Broker(self.path, workers=1)
        self.brokers.append(second)
        with self.assertRaises(RuntimeError):
            second.start()
        self.assertTrue(first.healthy)
        self.assertEqual(self.call(first, "stats")["total"], 0)

    def test_bounded_mailbox_refuses_excess_without_losing_accepted_commands(self):
        broker = self.start(mailbox_size=1)
        entered, release = threading.Event(), threading.Event()
        original = broker._execute

        def blocked(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test actor barrier")
            return original(*args, **kwargs)

        try:
            with patch.object(broker, "_execute", side_effect=blocked):
                first = broker.submit("enqueue", "accepted", {})
                self.assertTrue(entered.wait(5))
                queued = broker.submit("stats")
                with self.assertRaises(Busy):
                    broker.submit("stats")
                release.set()
                self.assertTrue(first.result(timeout=5)["inserted"])
                self.assertEqual(queued.result(timeout=5)["total"], 1)
        finally:
            release.set()

    def test_canceling_response_future_does_not_undo_accepted_write(self):
        broker = self.start()
        entered, release = threading.Event(), threading.Event()
        original = broker._execute

        def blocked(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test actor barrier")
            return original(*args, **kwargs)

        try:
            with patch.object(broker, "_execute", side_effect=blocked):
                future = broker.submit("enqueue", "uncertain-response", {"value": 9})
                self.assertTrue(entered.wait(5))
                future.cancel()
                release.set()
                self.assertEqual(self.terminal(broker, "uncertain-response")["result"], {"answer": 18})
        finally:
            release.set()


if __name__ == "__main__":
    unittest.main()
