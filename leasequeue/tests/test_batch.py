"""Batch transaction, payload integrity and timing-oracle regression tests."""
import argparse
from concurrent.futures import Future
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from leasequeue.api import create_app
from leasequeue.batch import freeze_batch
from leasequeue.client import Client
from leasequeue.engine import Broker
from proof.tcp import (HEADERS, TOKEN, batch_body, check_database, parse_batches,
                       percentiles, submit_lane)


def row(key, value=1):
    return {"id": key, "payload": {"v": value}}


class BatchTests(unittest.TestCase):
    def test_idempotent_replay_mixed_ids_and_conflict_rollback(self):
        with tempfile.TemporaryDirectory() as tmp, Broker(Path(tmp) / "queue", workers=1) as broker:
            with TestClient(create_app(broker, TOKEN), headers=HEADERS) as client:
                def submit(*jobs):
                    return client.post("/v1/batches", json={"jobs": list(jobs)})

                ack = submit(row("a"), row("a"), row("b"))
                self.assertEqual(ack.status_code, 202)
                self.assertEqual(ack.json(), {"submitted": 3, "inserted": 2})
                duplicate = submit(row("a"), row("b"))
                self.assertEqual(duplicate.status_code, 200)
                self.assertEqual(duplicate.json()["inserted"], 0)
                self.assertEqual(submit(row("b"), row("c")).json()["inserted"], 1)
                self.assertEqual(submit(row("d"), row("a", 42)).status_code, 409)
                self.assertEqual(submit(row("e"), row("e", 7)).status_code, 409)
                self.assertEqual(client.get("/v1/jobs/d").status_code, 404)
                self.assertEqual(client.get("/v1/stats").json()["total"], 3)

    def test_capacity_is_all_or_nothing_and_duplicates_still_work_at_limit(self):
        with tempfile.TemporaryDirectory() as tmp, Broker(Path(tmp) / "queue", workers=1, max_total_jobs=1) as broker:
            with TestClient(create_app(broker, TOKEN), headers=HEADERS) as client:
                refused = client.post("/v1/batches", json={"jobs": [row("a"), row("b")]})
                self.assertEqual(refused.status_code, 429)
                self.assertEqual(client.get("/v1/stats").json()["total"], 0)
                self.assertEqual(client.post("/v1/jobs", json=row("a")).status_code, 202)
                self.assertEqual(client.post("/v1/batches", json={"jobs": [row("a")]}).status_code, 200)

    def test_batch_request_validation_and_authentication(self):
        with tempfile.TemporaryDirectory() as tmp, Broker(Path(tmp) / "queue", workers=1) as broker:
            with TestClient(create_app(broker, TOKEN)) as client:
                self.assertEqual(client.post("/v1/batches", json={"jobs": [row("x")]}).status_code, 401)
                client.headers.update(HEADERS)
                for jobs in ([], [row("a")] * 33, [row("a"), row("invalid/id")],
                             [row("a", "x" * 33000), row("b", "x" * 33000)]):
                    self.assertEqual(client.post("/v1/batches", json={"jobs": jobs}).status_code, 400)
                raw = b'{"jobs":[{"id":"a","payload":{"v":2,"v":1}}]}'
                self.assertEqual(client.post("/v1/batches", content=raw).status_code, 400)
                self.assertEqual(client.post("/v1/batches", content=b"x" * 72000).status_code, 413)
                self.assertEqual(client.get("/v1/stats").json()["total"], 0)
                schema = client.get("/openapi.json").json()["paths"]["/v1/batches"]["post"]
                self.assertEqual(schema["security"], [{"BearerAuth": []}])
                body = schema["requestBody"]["content"]["application/json"]["schema"]
                self.assertEqual(body["properties"]["jobs"]["maxItems"], 32)

    def test_ack_timeout_keeps_the_original_intent_live(self):
        pending = Future()

        class Blocked:
            def submit(self, *args):
                return pending

        with TestClient(create_app(Blocked(), TOKEN, broker_timeout=.01), headers=HEADERS) as client:
            reply = client.post("/v1/batches", json={"jobs": [row("a")]})
            self.assertEqual(reply.status_code, 503)
            self.assertEqual(reply.json()["error"]["code"], "outcome_unknown_retry_same_id")
            self.assertFalse(pending.cancelled())
            pending.set_result({"submitted": 1, "inserted": 1})

    def test_mutable_input_and_aggregate_byte_limit(self):
        data = [("key", {"arr": [0]})]
        copy = freeze_batch(data)
        data[0][1]["arr"].append(1)
        self.assertEqual(copy, [("key", {"arr": [0]})])
        with self.assertRaises(ValueError):
            freeze_batch([("a", {"v": "آ" * 20000}), ("b", {"v": "آ" * 20000})])
        for malformed in ([], [("k", None)], [("k",)], [("k", {7: 3})]):
            with self.assertRaises(ValueError):
                freeze_batch(malformed)

    def test_client_emits_strict_wire_format(self):
        client = Client("http://queue.invalid", TOKEN)
        with patch.object(client._opener, "open", return_value=io.BytesIO(b'{"submitted":1,"inserted":1}')) as send:
            receipt = client.submit_batch([("a", {"v": "آ"})])
            request = send.call_args.args[0]
            self.assertEqual(request.selector, "/v1/batches")
            self.assertEqual(json.loads(request.data), {"jobs": [row("a", "آ")]})
            self.assertEqual(receipt["inserted"], 1)


class MeasurementTests(unittest.TestCase):
    def test_nearest_rank_percentiles_and_batch_parse(self):
        self.assertEqual(percentiles([n * 1000000 for n in range(100, 0, -1)]),
                         {"p50_ms": 50, "p95_ms": 95, "p99_ms": 99})
        self.assertEqual(parse_batches("1,8,32"), [1, 8, 32])
        for raw in ("", "1,33", "1,1", "0", "one"):
            with self.assertRaises(argparse.ArgumentTypeError):
                parse_batches(raw)

    def test_client_timing_includes_partial_last_batch(self):
        class Recorder:
            def __init__(self, *args, **kwargs):
                self.status = 200

            def request(self, method, path, body=None, headers=None):
                if method == "POST" and path == "/v1/batches":
                    self.count = len(json.loads(body)["jobs"])
                    self.status = 202

            def getresponse(self):
                return self

            def read(self):
                if self.status == 200:
                    return b'{"total":0}'
                return json.dumps({"submitted": self.count, "inserted": self.count}).encode()

            def close(self):
                pass

        with patch("proof.tcp.HTTPConnection", Recorder):
            samples = submit_lane(1, threading.Barrier(1), 0, jobs=17, batch=8, clients=1)
        self.assertEqual([row[:2] for row in samples], [[0, 8], [8, 8], [16, 1]])

    def test_real_worker_results_verified_after_reopen_and_corruption_detected(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "queue.sqlite"
            with Broker(db, workers=2) as broker, TestClient(create_app(broker, TOKEN), headers=HEADERS) as client:
                ack = client.post("/v1/batches", content=batch_body(0, 32))
                self.assertEqual(ack.status_code, 202)
                self.assertEqual(ack.json(), {"submitted": 32, "inserted": 32})
            self.assertEqual(check_database(db, 32), 32)
            con = sqlite3.connect(db)
            try:
                con.execute("UPDATE jobs SET result='{}' WHERE job_id='load-00000019'")
                con.commit()
            finally:
                con.close()
            with self.assertRaisesRegex(RuntimeError, "position 19"):
                check_database(db, 32)


if __name__ == "__main__":
    unittest.main()
