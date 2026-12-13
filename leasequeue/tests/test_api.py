import asyncio
from concurrent.futures import Future
import unittest

from fastapi.testclient import TestClient
from leasequeue.api import RequestLimits, create_app
from leasequeue.engine import Busy

TOKEN = "test-token-" + "a" * 32


class MiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self, messages, *, headers=None, timeout=.05):
        called = []
        sent = []
        async def app(scope, receive, send):
            called.append(True)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})
        iterator = iter(messages)
        async def receive():
            value = next(iterator)
            if value == "slow":
                await asyncio.sleep(1)
            return value
        async def send(value):
            sent.append(value)
        middleware = RequestLimits(app, token=TOKEN, max_body_bytes=10, body_timeout=timeout)
        scope = {"type": "http", "path": "/v1/jobs", "headers": headers or [(b"authorization", b"Bearer " + TOKEN.encode())]}
        await middleware(scope, receive, send)
        self.assertEqual(middleware.active, 0)
        return sent[0]["status"], called

    async def test_chunked_overflow_is_rejected_before_endpoint(self):
        status, called = await self.exercise([
            {"type": "http.request", "body": b"12345678", "more_body": True},
            {"type": "http.request", "body": b"1234", "more_body": False}])
        self.assertEqual((status, called), (413, []))

    async def test_body_deadline_frees_admission_slot(self):
        status, called = await self.exercise(["slow"], timeout=.01)
        self.assertEqual((status, called), (408, []))

    async def test_duplicate_lengths_are_rejected(self):
        headers = [(b"authorization", b"Bearer " + TOKEN.encode()), (b"content-length", b"0"), (b"content-length", b"0")]
        self.assertEqual((await self.exercise([], headers=headers))[0], 400)

    async def test_active_request_cap_refuses_second_request(self):
        held, release = asyncio.Event(), asyncio.Event()
        outputs = [[], []]
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
        async def receive():
            held.set()
            await release.wait()
            return {"type": "http.request", "body": b"", "more_body": False}
        async def send0(item): outputs[0].append(item)
        async def send1(item): outputs[1].append(item)
        middleware = RequestLimits(app, token=TOKEN, max_inflight=1)
        scope = {"type": "http", "path": "/v1/jobs", "headers": [(b"authorization", b"Bearer " + TOKEN.encode())]}
        first = asyncio.create_task(middleware(scope, receive, send0))
        await asyncio.wait_for(held.wait(), 1)
        await middleware(scope, receive, send1)
        self.assertEqual(outputs[1][0]["status"], 503)
        release.set()
        await first
        self.assertEqual(middleware.active, 0)


class PendingBroker:
    healthy = True
    def __init__(self): self.future = Future()
    def submit(self, *args, **kwargs): return self.future


class BusyBroker:
    healthy = True
    def submit(self, *args, **kwargs): raise Busy("full")


class AmbiguousCommitTests(unittest.TestCase):
    def test_timeout_does_not_cancel_admitted_write(self):
        broker = PendingBroker()
        with TestClient(create_app(broker, TOKEN, broker_timeout=.01)) as client:
            response = client.post("/v1/jobs", headers={"Authorization": "Bearer " + TOKEN}, json={"id": "a", "payload": {}})
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["error"]["code"], "outcome_unknown_retry_same_id")
            self.assertFalse(broker.future.cancelled())
            broker.future.set_result({"inserted": True})

    def test_mailbox_refusal_is_distinct_from_ambiguous_commit(self):
        with TestClient(create_app(BusyBroker(), TOKEN)) as client:
            response = client.post("/v1/jobs", headers={"Authorization": "Bearer " + TOKEN}, json={"id": "a", "payload": {}})
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json()["error"]["code"], "broker_overloaded")
