"""Authenticated ASGI API with bounded admission and explicit commit ambiguity."""
from __future__ import annotations

import asyncio
from concurrent.futures import Future
import hmac
import json
import logging
import math
import re
from typing import Annotated, Any

from fastapi import FastAPI, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .batch import MAX_BATCH
from .core import CapacityExceeded, Conflict, canonical_json
from .engine import Busy
from .latency import AckLatency, MeasureAdmission


LOG = logging.getLogger("leasequeue.api")
ID_PATTERN = r"^[A-Za-z0-9_.:-]{1,128}$"
PUBLIC_PATHS = frozenset(("/healthz", "/readyz", "/docs", "/docs/oauth2-redirect", "/openapi.json"))


class SubmitJob(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    id: str = Field(pattern=ID_PATTERN)
    payload: dict[str, Any]


class SubmitBatch(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    jobs: list[SubmitJob] = Field(min_length=1, max_length=MAX_BATCH)


class BatchReceipt(BaseModel):
    submitted: int
    inserted: int


class Job(BaseModel):
    seq: int
    job_id: str
    status: str
    attempts: int
    generation: int
    epoch: int
    lease_until: float | None = None
    result: dict[str, Any] | None = None
    error: str | None = None


class Submission(BaseModel):
    inserted: bool
    job: Job


class JobPage(BaseModel):
    jobs: list[dict[str, Any]]
    next_after_seq: int


def error(status: int, code: str, message: str, *, headers: dict[str, str] | None = None) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status,
                        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", **(headers or {})})


class ApiFailure(Exception):
    def __init__(self, status: int, code: str, message: str, headers: dict[str, str] | None = None):
        self.response = error(status, code, message, headers=headers)


class RequestLimits:
    """Bound concurrently active requests and fully read each bounded body once.

    Runs before endpoint JSON decoding and before database command admission.
    The active counter is event-loop local; this service uses one ASGI worker.
    """
    def __init__(self, app: Any, *, token: str, max_body_bytes: int = 70 * 1024,
                 max_inflight: int = 64, body_timeout: float = 5):
        self.app = app
        self.token = token.encode("ascii")
        self.max_body_bytes = max_body_bytes
        self.max_inflight = max_inflight
        self.body_timeout = body_timeout
        self.active = 0

    async def __call__(self, scope: dict, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = scope.get("headers", [])
        if scope["path"] not in PUBLIC_PATHS:
            auth = [value for key, value in headers if key.lower() == b"authorization"]
            parts = auth[0].split(b" ", 1) if len(auth) == 1 else []
            if len(parts) != 2 or parts[0].lower() != b"bearer" or not hmac.compare_digest(parts[1], self.token):
                await error(401, "unauthorized", "A valid bearer token is required",
                            headers={"WWW-Authenticate": "Bearer"})(scope, receive, send)
                return
        if self.active >= self.max_inflight:
            await error(503, "http_overloaded", "HTTP admission limit reached",
                        headers={"Retry-After": "1"})(scope, receive, send)
            return
        lengths = [value for key, value in headers if key.lower() == b"content-length"]
        if lengths and (len(lengths) != 1 or not lengths[0].isdigit()):
            await error(400, "invalid_content_length", "Content-Length must be one nonnegative integer")(scope, receive, send)
            return
        # Length bounds prevent an enormous decimal conversion as well as body allocation.
        if lengths and (len(lengths[0]) > 12 or int(lengths[0]) > self.max_body_bytes):
            await error(413, "body_too_large", "Request body exceeds the configured byte limit")(scope, receive, send)
            return
        self.active += 1
        try:
            body = bytearray()

            async def read_body() -> None:
                while True:
                    message = await receive()
                    if message["type"] == "http.disconnect":
                        raise ConnectionError("client disconnected")
                    if message["type"] != "http.request":
                        continue
                    chunk = message.get("body", b"")
                    if len(body) + len(chunk) > self.max_body_bytes:
                        raise OverflowError("body too large")
                    body.extend(chunk)
                    if not message.get("more_body", False):
                        return

            try:
                await asyncio.wait_for(read_body(), timeout=self.body_timeout)
            except OverflowError:
                await error(413, "body_too_large", "Request body exceeds the configured byte limit")(scope, receive, send)
                return
            except asyncio.TimeoutError:
                await error(408, "body_timeout", "Request body deadline exceeded")(scope, receive, send)
                return
            except ConnectionError:
                return
            if lengths and int(lengths[0]) != len(body):
                await error(400, "length_mismatch", "Content-Length does not match received bytes")(scope, receive, send)
                return
            delivered = False

            async def replay() -> dict:
                nonlocal delivered
                if not delivered:
                    delivered = True
                    return {"type": "http.request", "body": bytes(body), "more_body": False}
                return await receive()

            await self.app(scope, replay, send)
        finally:
            self.active -= 1


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise ValueError("non-finite JSON number")


def create_app(broker: Any, token: str, *, lifespan=None, max_body_bytes: int = 70 * 1024,
               max_inflight: int = 64, body_timeout: float = 5, broker_timeout: float = 5) -> FastAPI:
    if not isinstance(token, str) or not 32 <= len(token) <= 256 or not token.isascii() or any(c.isspace() for c in token):
        raise ValueError("API token must contain 32..256 ASCII characters without whitespace")
    if not isinstance(max_body_bytes, int) or isinstance(max_body_bytes, bool) or not 1 <= max_body_bytes <= 1024 * 1024:
        raise ValueError("max_body_bytes must be in 1..1048576")
    if not isinstance(max_inflight, int) or isinstance(max_inflight, bool) or not 1 <= max_inflight <= 1024:
        raise ValueError("max_inflight must be in 1..1024")
    for timeout in (body_timeout, broker_timeout):
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeouts must be positive finite numbers")
    app = FastAPI(title="LeaseQueue", version="1.1.0", redoc_url=None, lifespan=lifespan,
                  description="Single-owner durable queue. Ambiguous write timeouts require idempotent reconciliation.")
    app.add_middleware(RequestLimits, token=token, max_body_bytes=max_body_bytes,
                       max_inflight=max_inflight, body_timeout=body_timeout)
    histogram = AckLatency()
    app.add_middleware(MeasureAdmission, histogram=histogram)

    @app.exception_handler(ApiFailure)
    async def api_failure_handler(request: Request, exc: ApiFailure):
        return exc.response

    @app.exception_handler(RequestValidationError)
    async def invalid_request_handler(request: Request, exc: RequestValidationError):
        return error(400, "invalid_request", "Path or query parameters failed validation")

    async def call(operation: str, *args: Any, **kwargs: Any) -> Any:
        try:
            future: Future = broker.submit(operation, *args, **kwargs)
            wrapped = asyncio.wrap_future(future)
            # Consume a late exception if the HTTP task times out/disconnects.
            wrapped.add_done_callback(lambda done: done.exception() if not done.cancelled() else None)
            return await asyncio.wait_for(asyncio.shield(wrapped), timeout=broker_timeout)
        except Conflict:
            raise ApiFailure(409, "idempotency_conflict", "Job ID already exists with different content") from None
        except CapacityExceeded:
            raise ApiFailure(429, "queue_full", "Queue admission limit reached", {"Retry-After": "1"}) from None
        except Busy:
            raise ApiFailure(503, "broker_overloaded", "Broker unavailable or command mailbox full", {"Retry-After": "1"}) from None
        except asyncio.TimeoutError:
            code = "outcome_unknown_retry_same_id" if operation in {"enqueue", "enqueue_many"} else "operation_timeout_inspect_state"
            raise ApiFailure(503, code, "The operation may still complete; inspect state before changing intent",
                             {"Retry-After": "1"}) from None
        except ValueError:
            raise ApiFailure(400, "invalid_request", "Request data failed validation") from None
        except Exception as exc:
            LOG.error("Broker operation failed", extra={"operation": operation, "exception_type": type(exc).__name__})
            raise ApiFailure(500, "internal_error", "The operation failed") from None

    @app.get("/healthz", tags=["health"])
    async def health():
        return JSONResponse({"status": "ok" if broker.healthy else "unavailable"}, status_code=200 if broker.healthy else 503)

    @app.get("/readyz", tags=["health"])
    async def readiness():
        return JSONResponse({"ready": bool(broker.healthy)}, status_code=200 if broker.healthy else 503)

    async def parse_body(request: Request, model):
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
            raise ApiFailure(415, "unsupported_media_type", "Content-Type must be application/json")
        try:
            parsed = json.loads((await request.body()).decode("utf-8"), object_pairs_hook=_strict_object,
                                parse_constant=_reject_constant)
            body = model.model_validate(parsed)
            if isinstance(body, SubmitJob):
                canonical_json(body.payload)
            return body
        except (ValueError, ValidationError, UnicodeError, RecursionError):
            raise ApiFailure(400, "invalid_json", "A strict JSON request matching the job schema is required") from None

    def request_schema(schema):
        return {"requestBody": {"required": True, "content": {"application/json": {"schema": schema}}}}

    @app.post("/v1/jobs", status_code=202, response_model=Submission, tags=["jobs"],
              responses={200: {"model": Submission, "description": "Identical ID/payload already accepted"}},
              openapi_extra=request_schema(SubmitJob.model_json_schema()))
    async def submit(request: Request):
        body = await parse_body(request, SubmitJob)
        outcome = await call("enqueue", body.id, body.payload)
        return JSONResponse(outcome, status_code=202 if outcome["inserted"] else 200,
                            headers={"Location": "/v1/jobs/" + body.id, "Cache-Control": "no-store"})

    # Inline the item schema: nested $defs would otherwise reference the OpenAPI root.
    batch_schema = SubmitBatch.model_json_schema()
    batch_schema["properties"]["jobs"]["items"] = batch_schema.pop("$defs")["SubmitJob"]

    @app.post("/v1/batches", status_code=202, response_model=BatchReceipt, tags=["jobs"],
              responses={200: {"model": BatchReceipt, "description": "All jobs already accepted"}},
              openapi_extra=request_schema(batch_schema))
    async def submit_batch(request: Request):
        """Commit all new IDs atomically. Repeated identical IDs are idempotent."""
        body = await parse_body(request, SubmitBatch)
        receipt = await call("enqueue_many", [(job.id, job.payload) for job in body.jobs])
        return JSONResponse(receipt, status_code=202 if receipt["inserted"] else 200,
                            headers={"Cache-Control": "no-store"})

    @app.get("/v1/jobs", response_model=JobPage, tags=["jobs"])
    async def list_jobs(limit: Annotated[int, Query(ge=1, le=100)] = 100,
                        after_seq: Annotated[int, Query(ge=0, le=2**63-1)] = 0):
        jobs = await call("list", limit=limit, after_seq=after_seq)
        return {"jobs": jobs, "next_after_seq": jobs[-1]["seq"] if jobs else after_seq}

    @app.get("/v1/jobs/{job_id}", response_model=Job, tags=["jobs"])
    async def get_job(job_id: Annotated[str, Path(pattern=ID_PATTERN)]):
        job = await call("get", job_id)
        if job is None:
            raise ApiFailure(404, "not_found", "Job does not exist")
        return job

    @app.post("/v1/jobs/{job_id}/retry", status_code=202, tags=["jobs"])
    async def retry_job(job_id: Annotated[str, Path(pattern=ID_PATTERN)]):
        if await call("get", job_id) is None:
            raise ApiFailure(404, "not_found", "Job does not exist")
        if not await call("retry", job_id):
            raise ApiFailure(409, "not_retryable", "Only dead jobs can be manually retried")
        return {"job_id": job_id, "retry_requested": True}

    @app.get("/v1/stats", tags=["jobs"])
    async def stats():
        return await call("stats")

    @app.get("/metrics", response_class=PlainTextResponse, tags=["operations"])
    async def metrics():
        values = await call("metrics")
        lines = []
        for name, value in sorted(values.items()):
            if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", name):
                continue
            if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
                metric = "leasequeue_" + name
                kind = "counter" if name.endswith("_total") else "gauge"
                lines.extend((f"# TYPE {metric} {kind}", f"{metric} {value}"))
        lines.extend(histogram.render())
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4",
                                 headers={"Cache-Control": "no-store"})

    # Document authentication without exposing the token or forcing health/docs auth.
    original_openapi = app.openapi

    def openapi():
        schema = original_openapi()
        schema.setdefault("components", {}).setdefault("securitySchemes", {})["BearerAuth"] = {
            "type": "http", "scheme": "bearer"}
        for path, operations in schema["paths"].items():
            if path not in PUBLIC_PATHS:
                for operation in operations.values():
                    if isinstance(operation, dict):
                        operation["security"] = [{"BearerAuth": []}]
        return schema

    app.openapi = openapi
    return app
