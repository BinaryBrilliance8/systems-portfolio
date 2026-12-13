"""Exercise the complete application without opening a listening socket."""
import json
from pathlib import Path
import tempfile
import time
import unittest

from fastapi.testclient import TestClient
from leasequeue.api import create_app
from leasequeue.engine import Broker
from leasequeue.service import publish_ready

TOKEN = "ephemeral-local-test-token-" + "1" * 32
HEADERS = {"Authorization": "Bearer " + TOKEN}


class ServicePathTests(unittest.TestCase):
    def terminal(self, client, job_id):
        end = time.monotonic() + 10
        while time.monotonic() < end:
            reply = client.get("/v1/jobs/" + job_id)
            self.assertEqual(reply.status_code, 200)
            job = reply.json()
            if job["status"] in ("done", "dead"):
                return job
            time.sleep(.01)
        self.fail("handler did not reach a terminal state")

    def test_real_http_handlers_worker_result_and_reopen(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "queue.sqlite"
            body = {"id": "profile", "payload": {"task": "profile_records",
                    "records": [{"n": 1}, {"n": None}, {}, {"n": False}]}}
            with Broker(path, workers=2, max_total_jobs=1) as broker:
                with TestClient(create_app(broker, TOKEN)) as client:
                    self.assertEqual(client.get("/readyz").status_code, 200)
                    self.assertEqual(client.get("/v1/stats").status_code, 401)
                    client.headers.update(HEADERS)
                    self.assertEqual(client.post("/v1/jobs", json=body).status_code, 202)
                    job = self.terminal(client, "profile")
                    self.assertEqual(job["status"], "done")
                    self.assertEqual(job["result"]["columns"]["n"], {
                        "present": 3, "nulls": 1, "missing": 1,
                        "types": {"integer": 1, "null": 1, "boolean": 1}})
                    self.assertEqual(client.post("/v1/jobs", json=body).status_code, 200)
                    self.assertEqual(client.post("/v1/jobs", json={"id":"profile","payload":{}}).status_code, 409)
                    self.assertEqual(client.post("/v1/jobs", json={"id":"full","payload":{}}).status_code, 429)
                    self.assertEqual(client.get("/v1/stats").json()["done"], 1)
                    self.assertIn("leasequeue_completed_total 1", client.get("/metrics").text)
                    self.assertNotIn("payload", client.get("/v1/jobs").json()["jobs"][0])
            with Broker(path, workers=1) as broker:
                with TestClient(create_app(broker, TOKEN), headers=HEADERS) as client:
                    self.assertEqual(client.get("/v1/jobs/profile").json()["result"], job["result"])
                    self.assertFalse(client.post("/v1/jobs", json=body).json()["inserted"])

    def test_poison_and_duplicate_keys_do_not_affect_valid_work(self):
        with tempfile.TemporaryDirectory() as temp, Broker(Path(temp) / "db", workers=1, max_attempts=2) as broker:
            with TestClient(create_app(broker, TOKEN), headers=HEADERS) as client:
                bad = client.post("/v1/jobs", content=b'{"id":"a","id":"b","payload":{}}',
                                  headers={"Content-Type":"application/json"})
                self.assertEqual(bad.status_code, 400)
                client.post("/v1/jobs", json={"id":"bad","payload":{"task":"unsupported"}})
                client.post("/v1/jobs", json={"id":"good","payload":{"ok":True}})
                first = self.terminal(client, "bad")
                self.assertEqual((first["status"], first["attempts"]), ("dead", 2))
                self.assertEqual(self.terminal(client, "good")["status"], "done")
                self.assertEqual(client.post("/v1/jobs/bad/retry").status_code, 202)
                self.assertGreater(self.terminal(client, "bad")["generation"], first["generation"])
                self.assertEqual(client.get("/v1/stats").json()["total"], 2)

    def test_launcher_cannot_overwrite_an_existing_ready_file(self):
        with tempfile.TemporaryDirectory() as temp:
            record = Path(temp) / "ready"
            publish_ready(record, {"port": 12})
            with self.assertRaises(FileExistsError):
                publish_ready(record, {"port": 23})
            self.assertEqual(json.loads(record.read_text()), {"port": 12})
