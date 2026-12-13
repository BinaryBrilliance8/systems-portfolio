# ADR-002: bounded HTTP service over one queue owner

Status: implemented service design, verification evidence tracked in the reports.
Date: 2026-12-10.

## Problem and result

The original package required a caller to enqueue and run work in the same CLI
session. An end-to-end service must accept submissions while background workers
execute earlier jobs, expose durable status/results, survive process restarts,
and reject excess work without creating unbounded request or job queues.

The service uses FastAPI/Uvicorn for HTTP, a bounded actor mailbox for database
operations, one coordinator thread that exclusively owns SQLite, and a bounded
set of spawned worker processes. The database is never opened from HTTP threads
or worker processes. One service process owns one database. Multiple Uvicorn
workers against the same database are intentionally unsupported and rejected by
the owner lock.

```text
HTTP request -> authentication and body/in-flight limits
             -> bounded mailbox -> single database owner -> committed job
                                        |
                                        +-> spawned workers -> fenced result
HTTP poll <------------------------- durable status/result
```

## Decisions and trade-offs

| Decision | Benefit | Cost and rejected alternative |
|---|---|---|
| FastAPI/Uvicorn HTTP layer | Uses an established HTTP server and validation ecosystem; exposes a usable API and OpenAPI contract | Adds runtime dependencies. A handwritten HTTP parser or `http.server` service would add protocol/security maintenance unrelated to the queue mechanism. |
| One actor owns all SQLite access | Keeps synchronous database work off the ASGI event loop and preserves connection/thread ownership | Serializes commands. Direct async request handlers calling synchronous SQLite could stall unrelated HTTP traffic; multiple owners would break epoch/lease assumptions. |
| Bounded mailbox plus bounded worker concurrency | Explicit memory/admission control and fair progress for worker completions | Requests can be refused during overload. Unbounded request futures would move the bottleneck into memory rather than solve it. |
| Stable job IDs and canonical payload identity | Clients can retry after ambiguous responses without creating another job | IDs consume retained state and cannot be reused for different payloads. The retained-row cap rejects new work instead of silently deleting idempotency history. |
| Durable status/result polling | A client can reconnect after losing its request/response | Adds polling traffic and latency; no notification delivery guarantee or websocket service is claimed. |

## API and failure contract

- A new submission receives success only after the enqueue transaction commits.
  The same ID and payload return the existing job; different content conflicts.
- `429` means the durable pending/retained-job admission cap refused the new job.
  `503` can indicate a full mailbox, shutdown, or an uncertain result after a
  request deadline. Clients must inspect the error code, not infer that every
  `503` means no write occurred.
- After a command enters the mailbox, a canceled HTTP wait does not roll back
  or discard an accepted write. A timeout can have an ambiguous outcome; retry
  the same ID and payload or inspect that ID. Do not automatically generate a
  new ID on a retry.
- A job exhausting its attempt budget becomes `dead`. Explicit retry resets
  its attempt budget but preserves its generation history. Old completion tokens
  must remain stale after manual retry.
- Status/list endpoints return bounded metadata; one-job retrieval can include
  that job's bounded result/error. Metrics use a fixed vocabulary, never job-ID
  labels, so job cardinality does not create metric cardinality.
- A worker dying is replaced; its in-flight attempt is failed/retried according
  to the configured budget. Restarting the coordinator creates a new epoch and
  makes previous workers' completion tokens invalid.
- Shutdown refuses new commands, gives accepted commands/in-flight work a finite
  grace period, then terminates workers and resolves remaining request futures.
  Unfinished durable leases are recovered by the next coordinator.

## Resource and deployment boundaries

HTTP request bodies, active requests, actor mailbox depth, pending jobs, retained
rows, payload/result bytes, snapshot page size, attempts and worker count each
need independent limits. A bound at only one layer does not bound the whole
pipeline. Spawn prevents workers inheriting the database connection or owner
lock. Only trusted, bounded handlers are supported; arbitrary code execution or
handler-created subprocess trees need a separate isolation design.

Bearer tokens protect operational endpoints. Loopback is the default network
scope. TLS termination, key rotation, user accounts, tenant isolation, public
internet exposure policy and multi-host availability are not supplied by a
single shared-token local service. Do not mistake authentication for TLS or
authentication for a multi-tenant authorization policy.

The queue keeps at-least-once execution and fenced local transactional result
publication. It does not provide exactly-once external side effects. SIGKILL
tests exercise process-crash recovery, not power loss. SQLite remains a deliberate
single-host storage decision; move to another ownership/storage model only after
measuring the limiting workload and writing its changed failure contract.

## Required verification

Actor tests exercise background execution, persistent results, duplicate conflict,
manual dead-job retry, real worker SIGKILL and replacement, exclusive ownership,
admission refusal, bounded mailbox rejection, canceled response futures, and
shutdown recovery without live child processes. HTTP tests must additionally
cover authentication, malformed/oversized bodies, unknown IDs, bounded pagination,
overload mappings, idempotency and client timeout semantics. End-to-end proof
starts a real service, submits work over HTTP, reads completed results, restarts
against the same database, and measures request/queue/completion behavior with
errors and timeouts included. Test reports, not this ADR, establish which checks
have actually executed.

## Revisit triggers

- Durable write contention dominates the measured latency/throughput budget.
- One coordinator's outage is unacceptable or independent hosts must claim jobs.
- Clients require tenant-specific authorization or public network exposure.
- Payloads/results exceed the bounded JSON model, requiring object references.
- A real workload requires long leases, heartbeats, delayed retries, retention
  compaction or transactional interaction with an external effect sink.
