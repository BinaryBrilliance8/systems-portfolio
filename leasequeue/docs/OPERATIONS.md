# Operations and failure boundaries

## Admission latency

The authenticated `GET /metrics` endpoint exports a cumulative Prometheus histogram
named `leasequeue_admission_seconds`. Each successful POST to `/v1/jobs` or
`/v1/batches` contributes one observation, including duplicate receipts. The only
label is `kind` with values `single` or `batch`, plus the standard bucket limit
`le`. Job IDs never become labels. Each app instance owns two fixed arrays of
20 counters and two integer totals. A restart resets them.

To graph a rolling p95 and p99 by route in a Prometheus deployment, use these queries.

```promql
histogram_quantile(0.95, sum by (le, kind) (rate(leasequeue_admission_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le, kind) (rate(leasequeue_admission_seconds_bucket[5m])))
```

The timer starts at ASGI entry, before reading the body. It stops when the
application starts the successful response. It excludes the return network path,
client encoding and a producer's wait to fill the batch. Histogram quantiles are
bucket estimates. The [benchmark](TCP-BENCHMARK.md) computes nearest-rank
quantiles directly from client timings. Compare the two clocks only after
accounting for these boundaries. A slow error response is outside this success
histogram. Check error counters and HTTP status logs separately.

## Stopping a service

Use SIGTERM on the service process. Uvicorn first closes its HTTP listeners and
waits for ongoing requests. The application's ASGI lifespan then removes its
own readiness record and asks the broker to stop admitting commands. By default
the broker allows five seconds for accepted work, configurable with
`--drain-seconds` from zero to 300. At the deadline it stops the workers and
leaves unfinished durable state for the next owner to recover. Worker cleanup
and SQLite lock waiting can extend the total shutdown time. The drain grace
period is only one component of an orchestrator's stop deadline.

Uvicorn can re-raise the termination signal after lifespan finishes. Relying on
the outer Python finally block alone would allow SIGTERM to bypass broker cleanup.
The service now drains within lifespan and retains a fallback for startup errors.

Run `python3 -m proof.drain` to exercise the real service. The harness stops a
worker, waits for a leased job, sends SIGTERM to the coordinator and releases
the worker only after shutdown begins. A read-only database connection observes
the committed result on the first attempt before any restart can repair it.
The [captured run](../results/experiments/drain.json) includes the process exit
code. A POSIX return code of −15 indicates SIGTERM. The persisted state and the
drain completion record determine success.

## Stale completions

A lease belongs to a particular owner epoch and attempt generation. Expiration
can result in another attempt under the same epoch. An epoch check by itself
would allow the older worker to overwrite the new attempt's result. Run
`python3 -m proof.negative` to see the exact failing assertion and the restored
test in a disposable copy. External effects still require separate idempotency.

## Reproducing the redirect test

```sh
python3 -m unittest discover -s tests -p test_api_extra.py -k test_redirect_never_forwards -v
```

The test binds two actual loopback listeners. Its original server constructor
spent about 70 seconds resolving host names on the test machine. A timed
traceback showed `HTTPServer.server_bind` inside `socket.getfqdn`. The fixture
now obtains the bound address from TCPServer directly. The first listener still
returns a 307 and the second must see zero requests.
