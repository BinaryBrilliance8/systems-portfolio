import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from fastapi.testclient import TestClient

from leasequeue.api import create_app
from leasequeue.engine import Broker
from leasequeue.latency import AckLatency


class AdmissionTests(unittest.TestCase):
    def test_exact_bucket_edges_and_overflow(self):
        hist = AckLatency()
        for duration in (250000, 250001, 6000000000):
            hist.observe("single", duration)
        lines = hist.render()
        self.assertIn('leasequeue_admission_seconds_bucket{kind="single",le="0.00025"} 1', lines)
        self.assertIn('leasequeue_admission_seconds_bucket{kind="single",le="0.0005"} 2', lines)
        self.assertIn('leasequeue_admission_seconds_bucket{kind="single",le="+Inf"} 3', lines)
        self.assertIn('leasequeue_admission_seconds_count{kind="single"} 3', lines)
        self.assertIn('leasequeue_admission_seconds_sum{kind="single"} 6.000500001', lines)
        self.assertIn('leasequeue_admission_seconds_count{kind="batch"} 0', lines)

    def test_only_successful_receipts_count_and_each_app_starts_empty(self):
        token = "t" * 40
        headers = {"Authorization": "Bearer " + token}
        with TemporaryDirectory() as directory, Broker(Path(directory) / "q", workers=1) as broker:
            with TestClient(create_app(broker, token)) as client:
                row = {"id": "private-id", "payload": {}}
                self.assertEqual(client.post("/v1/jobs", json=row).status_code, 401)
                client.headers.update(headers)
                for status in (202, 200):
                    self.assertEqual(client.post("/v1/jobs", json=row).status_code, status)
                self.assertEqual(client.post("/v1/jobs", json={**row, "payload":{"a": 1}}).status_code, 409)
                self.assertEqual(client.post("/v1/batches", json={"jobs":[row]}).status_code, 200)
                body = client.get("/metrics").text
                self.assertIn('leasequeue_admission_seconds_count{kind="single"} 2', body)
                self.assertIn('leasequeue_admission_seconds_count{kind="batch"} 1', body)
                self.assertNotIn("private-id", body)
            with TestClient(create_app(broker, token), headers=headers) as other:
                self.assertIn('leasequeue_admission_seconds_count{kind="single"} 0', other.get("/metrics").text)
