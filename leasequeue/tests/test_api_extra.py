"""Security regressions for transport behavior and bounded HTTP admission."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from email.message import Message
import io
import json
import os
from socketserver import TCPServer
import threading
import unittest
from unittest.mock import patch
from urllib.request import HTTPHandler, HTTPRedirectHandler, Request
from urllib.response import addinfourl

from leasequeue.client import APIError, Client, _RejectRedirects


class LoopbackServer(ThreadingHTTPServer):
    """Bind a real listener without depending on reverse DNS for 127.0.0.1."""
    def server_bind(self):
        TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


@contextmanager
def local_server(handler):
    try:
        server = LoopbackServer(("127.0.0.1", 0), handler)
    except PermissionError as exc:
        raise unittest.SkipTest(f"sandbox denies loopback bind: {exc}") from exc
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


class ClientEncodingTests(unittest.TestCase):
    def test_unicode_payload_fits_http_budget(self):
        client = Client("http://queue.invalid", "test-only-not-a-real-secret-00000000")
        payload = {"a": "آ" * 16000}
        with patch.object(client._opener, "open", return_value=io.BytesIO(b"{}")) as transport:
            client.submit("utf-demo", payload)
        body = transport.call_args.args[0].data
        self.assertLess(len(body), 70 * 1024)
        self.assertEqual(json.loads(body), {"id": "utf-demo", "payload": payload})

    def test_numeric_keys_cannot_change_job_identity(self):
        client = Client("http://queue.invalid", "test-only-not-a-real-secret-00000000")
        with patch.object(client._opener, "open") as transport:
            with self.assertRaisesRegex(ValueError, "keys"):
                client.submit("numeric", {"child": {1: "value"}})
        transport.assert_not_called()


class RedirectSafetyTests(unittest.TestCase):
    def test_wait_rejects_terminal_response_observed_after_deadline(self):
        client = Client("http://queue.invalid", "test-only-not-a-real-secret-00000000")
        with patch.object(client, "_request", return_value={"status": "done"}) as request:
            with patch("leasequeue.client.time.monotonic", side_effect=[0.0, 0.0, 2.0]):
                with self.assertRaisesRegex(TimeoutError, "arrived after"):
                    client.wait("job-1", timeout=1)
            request.assert_called_once_with("GET", "/v1/jobs/job-1", timeout=1.0)

    def test_redirect_processing_preserves_one_origin_without_network(self):
        contacted = []

        class Transport(HTTPHandler):
            handler_order = 1

            def http_open(self, request):
                contacted.append(request)
                headers = Message()
                if len(contacted) == 1:
                    headers["Location"] = "http://other.invalid/v1/jobs/job-1"
                    response = addinfourl(io.BytesIO(b""), headers, request.full_url, 307)
                    response.msg = "Temporary Redirect"
                else:
                    response = addinfourl(io.BytesIO(b'{"status":"done"}'), headers, request.full_url, 200)
                    response.msg = "OK"
                return response

        client = Client("http://queue.invalid", "test-only-not-a-real-secret-00000000")
        client._opener.add_handler(Transport())
        with self.assertRaises(APIError) as raised:
            client.get("job-1")
        self.assertEqual(raised.exception.status, 307)
        self.assertEqual(len(contacted), 1)
        self.assertEqual(contacted[0].full_url, "http://queue.invalid/v1/jobs/job-1")

    def test_redirect_policy_rejects_cross_origin_requests(self):
        original = Request("http://queue.invalid/v1/jobs/job-1",
                           headers={"Authorization": "Bearer fake-test-token"})
        self.assertIsNone(_RejectRedirects().redirect_request(
            original, None, 307, "Temporary Redirect", {}, "http://other.invalid/v1/jobs/job-1"))

    @unittest.skipIf(os.getenv("LEASEQUEUE_OFFLINE_TESTS") == "1", "two-server test requires TCP")
    def test_redirect_never_forwards_bearer_token_to_other_origin(self):
        received_headers = []

        class Destination(BaseHTTPRequestHandler):
            def do_GET(self):
                received_headers.append(self.headers.get("Authorization"))
                body = b'{"status":"done"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        with local_server(Destination) as destination:
            class Redirect(BaseHTTPRequestHandler):
                def do_GET(self):
                    self.send_response(307)
                    self.send_header("Location", destination + "/v1/jobs/job-1")
                    self.send_header("Content-Length", "0")
                    self.end_headers()

                def log_message(self, *args):
                    pass

            with local_server(Redirect) as source:
                client = Client(source, "test-only-not-a-real-secret-00000000")
                with self.assertRaises(APIError) as raised:
                    client.get("job-1")
                self.assertEqual(raised.exception.status, 307)
        self.assertEqual(received_headers, [], "a redirect must never contact another origin")


if __name__ == "__main__":
    unittest.main()
