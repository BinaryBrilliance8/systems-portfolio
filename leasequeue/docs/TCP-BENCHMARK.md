# Durable batch acknowledgments over loopback TCP

## API

`POST /v1/batches` accepts the same bearer token and strict job schema as
`POST /v1/jobs`. Supply an object containing a `jobs` array of 1–32 entries.
The default HTTP body limit is 70 KiB, including the envelope. The sum of
canonical UTF-8 payload bytes must fit 64 KiB, even for duplicates.

```json
{"jobs":[{"id":"invoice-201","payload":{"total":17}},{"id":"invoice-202","payload":{"total":42}}]}
```

The ordinary Python client accepts a list of pairs. After starting the
service as described in the [README](../README.md), run this from the
repository root. This example assumes the default token file.

```sh
python3 - <<'PY'
from pathlib import Path
from leasequeue.client import Client
client = Client("http://127.0.0.1:8000", Path("work/jobs.sqlite.token").read_text().strip())
items = [("invoice-201", {"total": 17}), ("invoice-202", {"total": 42})]
print(client.submit_batch(items))
print(client.submit_batch(items))
for key, _ in items:
    print(client.wait(key))
PY
```

One broker command freezes the batch, checks identities and capacity, then
commits all new jobs in one SQLite transaction. `submitted` counts input entries,
while `inserted` counts newly admitted distinct IDs. A fresh pair returns
`202 {"submitted":2,"inserted":2}`. An identical replay returns
`200 {"submitted":2,"inserted":0}`. An existing ID with different content,
including a conflict within the batch, rejects the entire attempt with 409.
A full queue returns 429 without partially admitting that attempt. Job
execution is independent after admission.

An ambiguous timeout or disconnected client can still leave a committed
batch. Reconcile the same IDs or replay the same payloads. Never regenerate
IDs in the retry. Per-job outcomes remain available at `GET /v1/jobs/{id}`.
The receipt stays compact even on duplicate submissions of completed jobs.

## Reproduce

Install the development dependencies and use the virtual environment
interpreter. This proof needs permission to bind local TCP sockets.

```sh
python3 -m proof.tcp --jobs 20000 --batches 1,8,32 --clients 8 --workers 4 --output results/local/tcp.json
```

This runs 20,000 distinct jobs for **each** batch size. One pass executes
60,000 jobs. For repeated trials use `--repeats 3`. Every other repetition
reverses the order. Each trial creates a fresh database and service process.
The startup and HTTP connection warm-up occur outside the timed interval.
Worker execution overlaps submission. Pending and retained limits equal the
job count in every configuration. This measures a bounded burst with sufficient
queue capacity. It does not measure continuous sustainable arrival load.

The smoke command exercises a short tail batch and verifies every result.

```sh
python3 -m proof.tcp --jobs 97 --batches 1,8,32 --clients 2 --output results/local/tcp-smoke.json
```

## How to read the report

All configurations use the **same batch endpoint** and compact response,
including the one-job baseline. Each client has one HTTP/1.1 connection and
at most one request outstanding. Each iteration times fixture construction,
JSON encoding, HTTP request transfer, authentication, validation, mailbox
waiting, SQLite commit, response transfer, decoding and receipt validation.
A 1,024-byte canonical payload carries a unique fixed-width record ID. Requests
use preformed batches. There is no simulated producer time to fill a batch.
A partial last batch is included. An admission error fails the trial.

- **Acknowledged jobs/s** equals job count divided by elapsed time from the
  earliest request start through the latest validated receipt. The report also
  includes acknowledged requests/s.
- **p50, p95, p99** use nearest-rank request durations in milliseconds. Every
  request contributes one latency sample, including a partial last batch.
  At 20,000 jobs, batch 32 has only 625 requests. Its sample p99 is the
  seventh-slowest observation. Repeat before treating a small gap as meaningful.
- **Completed jobs/s** uses the longer observation interval through the first
  stats response showing all jobs done. Polling every 100 ms adds observation
  delay. This measure includes the backlog drain.
- **Correctness gate** requires the exact accepted count, zero dead jobs,
  every job done, SQLite quick check, sorted ID coverage, exact payload bytes
  and independent SHA-256 result verification after shutdown and read-only
  reopen. Only successful trials appear in a report marked `passed`.
- **Raw evidence** stores each request as
  `[first_job_index, batch_count, start_offset_ns, ack_duration_ns]`.
  Repetition summaries take medians of per-trial values. Timing samples are
  never pooled across runs. The report records software versions, host
  architecture and source digests.

Batching shares request and commit work across jobs. It also enlarges the
rollback unit and can increase validation time per request. The measured
curve depends on worker activity and storage latency. A closed-loop client
self-throttles when the service slows and can understate delays under an
open-loop arrival process. Loopback and uncontrolled filesystem caches
limit extrapolation to remote deployments. The production service should
use an explicit batch timeout if it ever assembles batches from arriving jobs.

## Audit raw observations

```sh
python3 -m proof.check_tcp results/local/tcp.json --check-source
```

The independent checker recomputes per-request percentiles, throughput and
trial medians. It also checks coverage, lane concurrency, terminal counts and
matching source digests. Omit `--check-source` when comparing an archived
measurement against a later checkout. This audits report consistency. The
original temporary databases are removed after each successful verification.
