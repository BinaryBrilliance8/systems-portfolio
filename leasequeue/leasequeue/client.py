"""Small standard-library client. Mutating requests are never blindly retried."""
from __future__ import annotations

import json
import math
import re
import time
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .batch import freeze_batch
from .core import canonical_json


class _RejectRedirects(HTTPRedirectHandler):
    """API redirects are errors: never forward a bearer token to another origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class APIError(RuntimeError):
    def __init__(self, status: int, body: Any):
        self.status = status
        self.body = body
        super().__init__(f"LeaseQueue HTTP {status}: {body}")


class Client:
    def __init__(self, base_url: str, token: str, timeout: float = 5):
        parsed = urlsplit(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.query or parsed.fragment:
            raise ValueError("base_url must be an HTTP(S) origin")
        if parsed.username or parsed.password or parsed.path not in {"", "/"}:
            raise ValueError("base_url must not contain credentials or an application path")
        if not isinstance(token, str) or not token or "\r" in token or "\n" in token:
            raise ValueError("token must be a nonempty single-line string")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be positive and finite")
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout
        # Keep normal urllib proxy handling; replace only automatic redirects.
        self._opener = build_opener(_RejectRedirects())

    @staticmethod
    def _id(job_id: str) -> str:
        if not isinstance(job_id, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", job_id):
            raise ValueError("job_id must contain 1..128 ASCII letters, digits, underscore, dot, colon or dash")
        return job_id

    def _request(self, method: str, path: str, body: Any = None, *, timeout: float | None = None):
        encoded = None if body is None else json.dumps(
            body, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
        headers = {"Authorization": "Bearer " + self.token, "Accept": "application/json"}
        if encoded is not None:
            headers["Content-Type"] = "application/json"
        request = Request(self.base_url + path, data=encoded, headers=headers, method=method)
        try:
            with self._opener.open(request, timeout=self.timeout if timeout is None else timeout) as response:
                raw = response.read(1024 * 1024 + 1)
                if len(raw) > 1024 * 1024:
                    raise RuntimeError("response exceeded client byte limit")
                return json.loads(raw)
        except HTTPError as exc:
            with exc:
                raw = exc.read(65537)
            try:
                detail = json.loads(raw) if len(raw) <= 65536 else {"error": "oversized error response"}
            except ValueError:
                detail = {"error": "non-JSON error response"}
            raise APIError(exc.code, detail) from None

    def submit(self, job_id: str, payload: dict):
        # Refuse lossy conversions such as integer keys silently becoming strings.
        canonical_json(payload)
        return self._request("POST", "/v1/jobs", {"id": self._id(job_id), "payload": payload})

    def submit_batch(self, items: list[tuple[str, dict]]):
        """Submit one atomic, preformed batch. A retry must preserve IDs and payloads."""
        jobs = [{"id": self._id(key), "payload": value} for key, value in freeze_batch(items)]
        return self._request("POST", "/v1/batches", {"jobs": jobs})

    def get(self, job_id: str):
        return self._request("GET", "/v1/jobs/" + self._id(job_id))

    def list(self, limit: int = 100, after_seq: int = 0):
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 100:
            raise ValueError("limit must be an integer in 1..100")
        if isinstance(after_seq, bool) or not isinstance(after_seq, int) or not 0 <= after_seq < 2**63:
            raise ValueError("after_seq must be a nonnegative signed-64-bit integer")
        return self._request("GET", "/v1/jobs?" + urlencode({"limit": limit, "after_seq": after_seq}))

    def retry(self, job_id: str):
        return self._request("POST", "/v1/jobs/" + self._id(job_id) + "/retry")

    def stats(self):
        return self._request("GET", "/v1/stats")

    def wait(self, job_id: str, timeout: float = 30, poll: float = 0.05):
        """Poll for a terminal job observed before the deadline.

        urllib's socket timeout bounds individual blocking I/O operations, not
        total transfer time against a continuously trickling peer. A late
        response is rejected after it returns; this is not a network watchdog.
        """
        self._id(job_id)
        for value in (timeout, poll):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError("timeout and poll must be positive finite numbers")
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("job did not reach a terminal state before deadline")
            job = self._request("GET", "/v1/jobs/" + job_id, timeout=min(self.timeout, remaining))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("job response arrived after the wait deadline")
            if job["status"] in {"done", "dead"}:
                return job
            time.sleep(min(poll, remaining))
