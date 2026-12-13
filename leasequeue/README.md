# LeaseQueue — durable job API and execution service

An end-to-end Python service: authenticated HTTP submission, durable admission,
background worker execution, persisted results, dead-job retries, operational
metrics, and crash recovery. The included workload profiles dirty JSON records;
it also supports canonical validation and checksumming.

## Measured behavior

With eight authenticated clients and four workers on loopback TCP, moving from
one to 32 jobs per request increased median admission throughput from 2,120 to
27,779 jobs/s. Median per-trial p99 receipt latency increased from 5.79 to 12.92 ms.
Throughput through observed completion increased from 707 to 783 jobs/s.
Each batch size ran three times with 20,000 jobs per trial. The harness verified
every persisted result after shutdown.

![Admission throughput and latency](docs/tcp.svg)

[Workload and raw timings](docs/TCP-BENCHMARK.md) · [Histogram queries and shutdown](docs/OPERATIONS.md)

## Install and run

Python 3.11+ on macOS or Linux. Create a virtual environment and install the
reference dependency versions:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m leasequeue serve
```

Default URL: `http://127.0.0.1:8000`. The service creates `work/jobs.sqlite` and a
private `work/jobs.sqlite.token` file. The token is never printed. Alternatively,
provide `LEASEQUEUE_TOKEN` with 32–256 URL-safe ASCII characters. The public
`/docs` page describes the API; use its Authorize control with the token.

In another terminal, from this repository directory:

```sh
.venv/bin/python -m examples.client_demo
```

The client submits three dirty customer records, waits for execution and prints
the persisted field/type/missing-value profile. Running it again reuses the same
job ID and payload without inserting another job.

## One-command verification

After installation:

```sh
.venv/bin/python verify.py
```

This executes unit/actor/API tests, six transaction-boundary SIGKILL cases, the
paired ingestion benchmark, spawned-worker demo, 100,000-row stress check, real
HTTP integration, deterministic service/worker crash recovery, and paired service
load trials. A loopback port must be allowed. Results go to `results/local/`.

Quick smoke run:

```sh
.venv/bin/python verify.py --jobs 100 --repeats 1 --stress-jobs 1000 --service-jobs 20 --service-repeats 1
```

If your environment prohibits listening sockets, use the in-process API suite.
It exercises FastAPI with the broker, real spawned workers, SQLite and restart
recovery. It skips the two-server redirect case and omits the live TCP workload.

```sh
.venv/bin/python verify.py --offline
```

The live proof also exercises graceful SIGTERM while a worker is deliberately
paused. The larger load experiment is separate. To check the supplied timings
against this checkout, run `python3 -m proof.check_tcp results/experiments/tcp.json --check-source`.

- [Six transaction crash boundaries](results/experiments/faults.json)
- [15 TCP checks, including 12 acknowledged jobs recovered after group SIGKILL](results/experiments/service.json)
- [100,000 retained jobs after reopening](results/experiments/stress.json)
- [Graceful shutdown, one attempted execution](results/experiments/drain.json)

## Architecture and ownership

```text
HTTP client -> bearer auth / body+request caps -> bounded actor mailbox
                                                    |
                                                    v
                                      one SQLite-owning coordinator
                                                    |
                                      spawned worker processes
                                                    |
                                      epoch/generation/expiry gate
                                                    |
                                      atomic result + done commit
```

The API event loop never owns SQLite or executes handlers. One coordinator thread
owns the connection and an advisory database lock. A fixed process pool performs
bounded jobs. Only one service process may own a database: do not configure
multiple ASGI workers against it.

Implemented mechanisms:

- Canonical payload identity and atomic admission; duplicate IDs with different
  content return 409. Accepted submissions are acknowledged after commit.
- Epoch changes on restart and generation changes on attempts fence stale
  completions. Execution can repeat; local result/state publication is atomic.
- Explicit pending-job and retained-row caps, bounded mailbox, HTTP request/body
  limits, payload/result caps, retry limits, worker deadlines and paginated metadata.
- Transactional state counters avoid scanning retained history on every admission.
- Spawned workers do not inherit the database/lock. Worker death is detected and
  replaced; graceful shutdown has a finite drain interval.
- Invalid or oversized worker results fail that attempt before IPC publication.
- Fixed-cardinality Prometheus metrics including admission histograms and health/readiness endpoints.

## API

All operational routes require `Authorization: Bearer TOKEN`.

| Method/path | Behavior |
|---|---|
| `POST /v1/jobs` | Submit `{"id":"job-1","payload":{...}}`; 202 new / 200 identical duplicate |
| `POST /v1/batches` | Atomically enqueue 1–32 entries under the combined 64 KiB payload limit |
| `GET /v1/jobs/{id}` | Durable status, attempts, result and error |
| `GET /v1/jobs?limit=100&after_seq=0` | Bounded metadata page and next cursor |
| `POST /v1/jobs/{id}/retry` | Retry a dead job without resetting generation history |
| `GET /v1/stats` | State counts |
| `GET /metrics` | Prometheus counters, gauges and admission latency histogram |
| `GET /healthz`, `GET /readyz` | Public health/readiness |

`429 queue_full` means the durable admission cap refused the job.
`503 broker_overloaded` means the mailbox/owner was unavailable.
`503 outcome_unknown_retry_same_id` means the command may still commit: inspect
that ID or retry its identical payload. A canceled HTTP wait cannot roll back an
already-admitted command. The client does not blindly retry mutations or follow
redirects carrying its bearer token.

Supported payloads:

```json
{"task":"profile_records","records":[{"age":24},{"age":null},{"age":"unknown"}]}
```

`profile_records` accepts 1–1,000 JSON objects with at most 100 distinct columns,
within the overall payload cap. Results contain row count, column presence/null/
missing counts, type counts and a content hash. Omitted `task`, or
`task=validate_json`, runs canonical validation and checksumming. Unsupported
operations fail explicitly and exhaust the configured attempt budget.

## Repository

```text
leasequeue/core.py          Durable state machine, transactions, fencing, caps
leasequeue/engine.py        Single-owner command actor and persistent worker pool
leasequeue/api.py           Authenticated, bounded FastAPI application
leasequeue/service.py       Uvicorn launcher and private token handling
leasequeue/client.py        Bounded standard-library client
leasequeue/worker.py        JSON validation and dirty-record profiling
leasequeue/runner.py        Spawned process lifecycle and deadlines
examples/client_demo.py     End-to-end submission/result example
proof/service.py            Real HTTP, whole-service crash recovery and load test
proof/faults.py             Six deterministic transaction crash boundaries
proof/queue.py              Fair batch-1/batch-32 ingestion comparison
proof/stress.py             100,000 retained rows and bounded pagination
tests/                     Core, actor, HTTP boundary and worker regressions
verify.py                  One-command full verification
requirements*.txt          Reference dependency versions
Dockerfile / compose.yaml  Optional persistent service deployment
.github/workflows/ci.yml   macOS/Linux, Python 3.11/3.14 checks
docs/                      ADRs, postmortem, measured results and scope
```

## Docker

Set `LEASEQUEUE_TOKEN` to a private URL-safe token, then:

```sh
docker compose up --build
```

Compose binds port 8000 to host loopback, persists `/data` in a named volume,
uses a non-root user, and configures memory/process limits. See the [container guide](docs/CONTAINERS.md) for the runtime and test builds.
The image pins a Python version tag. Internet package access is needed for the initial installation/build.

## Contract and limits

Default SQLite mode is DELETE with synchronous=EXTRA. Optional core-level WAL
requires a linked SQLite version containing the documented WAL-reset fix.
SIGKILL tests establish tested process-failure recovery, not physical power-loss
behavior. Admission and worker limits are logical limits, not native OS memory
quotas. Payload objects and trusted custom handlers may allocate before validation.

This is a single-host service with a shared bearer token. It does not implement
multi-tenant authorization, TLS termination, cross-host availability, arbitrary
untrusted-code isolation, lease heartbeats or exactly-once external effects.
External side effects need their own idempotency contract. Deploy behind a TLS
proxy and an appropriate authorization boundary before widening its network scope.

The benchmark separates enqueue ingestion from full HTTP-to-observed-completion
latency. Polling adds latency; small sample p99 values are not production SLOs.
Four workers need not beat one on a small I/O-dominated workload; the raw reports
preserve that result instead of manufacturing a speedup.

Read [ADR-001](docs/ADR-001.md), [ADR-002](docs/ADR-002-SERVICE.md), and the
[reproduced failure postmortem](docs/POSTMORTEM.md) for the engineering trade-offs.
