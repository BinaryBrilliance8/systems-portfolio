# Systems portfolio

Three single-host Python systems address different failure modes in a data pipeline.
**LeaseQueue** handles lost acknowledgments and stale workers. **ReplayForge**
resolves out-of-order updates under bounded sort budgets. **ArtifactGraph**
checks when an earlier result can safely be reused.

[CI runs](https://github.com/BinaryBrilliance8/systems-portfolio/actions/workflows/ci.yml) · [Source provenance](PROVENANCE.md) · [Verification workflow](.github/workflows/ci.yml)

## Run the complete example

From the checkout root on macOS or Linux with Python 3.11 or newer, run

```sh
python3 showcase.py
```

This path needs only the standard library. It uses the broker directly, with a
real SQLite file and spawned workers. It checks each step and writes a fresh
`work/showcase-*/summary.json` with the output hashes and column profile.

```text
10 events → external merge → 4 live records + conflict diagnostics
                                ↓
                      4 file actions, cold and warm
                                ↓
                      data profile in a worker
                                ↓
               duplicate check → close → reopen → verify
```

## Reproduce the results

Install the service and test dependencies once, then run the live TCP suite.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r leasequeue/requirements-dev.txt
.venv/bin/python verify_all.py --tcp
```

| Command after installation | What it exercises |
|---|---|
| `.venv/bin/python verify_all.py --quick --tcp` | Every test, shortened benchmark inputs, real HTTP, crash recovery, SIGTERM and the integrated example |
| `.venv/bin/python verify_all.py --tcp` | Default benchmarks, 100,000 retained jobs, million-event SQLite check and live service trials |
| `.venv/bin/python verify_all.py --scale` | Above plus nine 20,000-job TCP trials, two isolated code mutations, 90% hot-key stress and 40,000-row cache experiment |
| `.venv/bin/python verify_all.py` | Restricted hosts only. Omits live socket proofs and reports the two-server test as skipped |

Allow at least 650 MB of free temporary storage for the larger workloads.
Use the printed run directory and each project's `results/local/` for new evidence.
Archive reports under `results/experiments/` remain untouched. Each project has
its own `verify.py`, CLI, architecture notes, Dockerfile and documented test stage.

## LeaseQueue • durable admission and bounded workers

[Implementation](leasequeue/README.md) · [Failure experiment](leasequeue/docs/POSTMORTEM.md) · [Method and raw samples](leasequeue/docs/TCP-BENCHMARK.md) · [Docker](leasequeue/docs/CONTAINERS.md)

![LeaseQueue admission throughput and p99](leasequeue/docs/tcp.svg)

Eight authenticated, persistent loopback connections submitted preformed
batches of 1 KiB jobs to four active workers. Each configuration used three
trials of 20,000 jobs, with order reversed in the second trial. The independent
checker recomputes timing statistics from all 69,375 request samples. Each
trial reopened the database and checked every result.

| Jobs/request | Acknowledged jobs/s | p50 receipt | p99 receipt | Completed jobs/s |
|---:|---:|---:|---:|---:|
| 1 | 2,120 | 4.34 ms | 5.79 ms | 707 |
| 8 | 12,628 | 5.41 ms | 7.78 ms | 768 |
| 32 | 27,779 | 9.39 ms | 12.92 ms | 783 |

Each value is the median of three trial statistics. Bigger batches amortized
commit and request cost. They also increased acknowledgment latency, left a
larger backlog and changed the failure unit. Worker completion still requires
per-job transactions. The test excludes producer wait to fill a batch. Jobs
may execute more than once if a worker fails. External effects require their
own idempotency keys.

## ReplayForge • bounded event replay

[Implementation](replayforge/README.md) · [Wrong-winner experiment](replayforge/docs/POSTMORTEM.md) · [Measurements](replayforge/docs/BENCHMARK.md) · [Docker](replayforge/docs/CONTAINERS.md)

Each run processed one million upserts into 10,000 live entities. A separate
SQLite reducer reread the entire input and independently matched the SHA-256
of the resulting snapshot in both cases.

| Workload | Compile time | Compiler peak RSS | Peak live spill | Total spill writes |
|---|---:|---:|---:|---:|
| Uniform | 9.713 s | 55.91 MiB | 177.83 MiB | 241.83 MiB |
| 900,000 events for one key | 10.261 s | 57.73 MiB | 185.23 MiB | 249.23 MiB |

The 8 MiB cap covers encoded bytes per initial sort run. RSS additionally
includes Python objects, sorting buffers and interpreter overhead. The spill
figures count logical bytes in temporary sort files. Each workload is a single
recorded observation. Fixture generation and the oracle run outside the timed
compiler process. Dirty events and tombstones have a separate correctness suite.

## ArtifactGraph • incremental processing

[Implementation](artifactgraph/README.md) · [Cache policy regression](artifactgraph/docs/POSTMORTEM.md) · [Measurements](artifactgraph/docs/BENCHMARK.md) · [Docker](artifactgraph/docs/CONTAINERS.md)

Across five repetitions with 40,000 rows, changing one partition rebuilt four
of seven actions. The median changed-input execution took 149.92 ms with reuse
and 226.62 ms uncached. The fully warm median was 12.38 ms. The initial cache
fill cost 232.54 ms against 227.18 ms without caching. This project is retained
as a supporting example.

## Evidence boundaries

Local measurements on 13 December 2026 used an Apple M5 Pro, 18 CPU cores,
24 GB RAM, macOS 26.4, CPython 3.14.3 and SQLite 3.50.4. These synthetic
workloads retained filesystem caches. CPU and storage contention can affect
repeat runs. The CI matrix runs native suites on Linux and macOS and builds
both runtime and test images for each project on Linux. CI uses smaller
fixtures for selected benchmarks. SIGKILL exercises process failure. Durability
under physical storage or power loss needs a separate test.
