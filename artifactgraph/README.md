# ArtifactGraph

A complete local artifact pipeline: JSON manifest -> dependency validation ->
bounded parallel execution -> verified content-addressed cache -> real output
files and a machine-readable execution report. The included pipeline normalizes
customer/order records, merges them, computes content digests and writes a report.

Python 3.11+ on macOS/Linux. No runtime dependencies, services or cloud account.

## One-command proof

From this extracted repository:

```sh
python3 verify.py
```

This runs 21 correctness/integration tests, including a real SIGKILL publication
fault, generates the example's artifacts, and executes five paired benchmark
trials. Results and logs go to `results/local/`; the supplied larger workload is
in `results/experiments/`. The benchmark checks actual output against generated
record truth and compares cached results with a fresh uncached execution.

## Run the real example

```sh
python3 -m artifactgraph examples/pipeline.json --workspace examples --output work/output --cache work/cache --workers 2
```

Read `work/output/merged.jsonl`, `digest.json` and `report.json`. Run the same
command again: unchanged actions should be cache hits. Edit a source record and
run again: only its action and affected descendants need execution. For a baseline:

```sh
python3 -m artifactgraph examples/pipeline.json --workspace examples --output work/uncached --cache work/cache --workers 2 --no-cache
```

## Manifest contract

```json
{
  "tasks": [
    {"id":"clean", "inputs":["records.jsonl"], "operation":"normalize_jsonl", "output":"clean.jsonl"},
    {"id":"digest", "deps":["clean"], "operation":"sha256", "output":"digest.json"}
  ]
}
```

- `id`: unique safe identifier. `deps`: IDs whose completed output files become
  this task's inputs. `inputs`: source paths relative to the workspace.
- `output`: a unique path relative to the output directory. Absolute paths,
  traversal, symlinks below configured roots and overlapping outputs are rejected.
  Output names must remain unique under case folding and NFC normalization for
  portability across filesystems. Keep manifests and CLI execution reports outside
  the output and cache roots. A report may not replace a source file.
- Sources are consumed in declared input order, followed by declared dependency
  order. Order matters for merging and is included in the cache key.
- `normalize_jsonl`: validate object records and emit canonical key order, UTF-8
  JSON and one newline per record. Empty files are accepted. Blank records,
  duplicate object keys, non-finite numbers and malformed JSON are rejected.
- `merge_jsonl`: validate/canonicalize and concatenate the input streams in order.
  It does not sort, deduplicate or invent entity semantics.
- `sha256`: emit each input's digest/size and a combined digest of those entries.
- `report`: emit input labels, digests, sizes and newline counts. A newline count
  is not a semantic JSON record count for arbitrary binary inputs.

Only these deterministic built-in operations execute. This does not run arbitrary
shell commands, download dependencies, or act as an untrusted-code sandbox.

## Mechanisms

```text
manifest -> missing-edge/cycle/output-collision checks
         -> bounded ready-action scheduler
         -> immutable captured input bytes + SHA-256
         -> operation/source/Python/policy/input identity
         -> verified cache hit OR execute built-in operation
         -> publish immutable blob -> publish action manifest
         -> atomically replace output file
```

Every task consumes private captured input files. Its key includes operation
version, engine source digest, Python implementation/version, record-size policy,
ordered logical input labels and input content digests. Output location is absent
from the key, so the same artifact can be materialized elsewhere. File mtimes do
not establish identity. Dependency outputs are checked against their producer's
recorded digest while being captured.

A hit requires a valid action manifest, existing regular blob, matching size,
matching SHA-256 and the configured output limit. Corrupt/missing cache entries
are recomputed. The metadata checksum binds the expected action key, output
digest and size. Swapping two valid metadata files forces recomputation.
Blob publication precedes action-manifest publication; an orphan
blob after a process crash is not a hit. Private temporary files and stale
operation staging directories are cleaned on the next owned run.

The scheduler submits at most `workers` actions, rather than creating a future
for every task. Independent actions can overlap file I/O; Python JSON work still
has interpreter/GIL costs. Multiple processes may not own the same cache or output
root concurrently. Advisory file locks reject those invocations.

## Resource limits

Defaults: 1 MiB manifest, 10,000 tasks, 32 declared source files per task,
32 MiB total captured input per task, 32 MiB output per task, 64 KiB per JSONL
record, 256 MiB stored cache and at most 16 worker threads. The API exposes byte
limits; CLI uses those conservative defaults. Cache quota is checked before
publishing a new entry; there is no eviction policy or remote cache.

These are logical/file-operation limits, not a hard OS memory or total-disk quota.
Snapshots, in-progress copies, outputs and filesystem overhead require additional
space. Source files must be regular files. Configured roots are trusted and must
not be altered maliciously during execution; path checks do not establish a
security sandbox. A captured source may reflect a concurrent source edit, but
the action computes from exactly the captured bytes represented by its key.

Each output is published atomically. The entire multi-task pipeline is not one
filesystem transaction: successful earlier outputs may remain if a later task
fails. Cache validity is scoped to the supplied built-in operations and explicit
identity; arbitrary hidden environment dependencies are not supported.

## Evidence and profiling

[Measured results](docs/BENCHMARK.md) include uncached, cold application cache,
warm cache and one-input-change runs, all raw results, the environment and source
digest. Cold application cache does not mean cold filesystem cache. Cold-cache
publication can be slower than uncached execution; the report preserves that cost.

```sh
python3 -m proof.benchmark --rows 1000 --repeats 5 --workers 2 --seed 42 --output results/local/benchmark.json
python3 -m cProfile -o work/pipeline.prof -m artifactgraph examples/pipeline.json --workspace examples --output work/profile-output --cache work/profile-cache --no-cache
```

Create `work/` before the profiling command. Profiling is separate from timing.
The benchmark's RSS is for its whole process, including fixtures/reports; it is
not an isolated worker memory claim. SIGKILL demonstrates process-crash behavior,
not power-loss durability. No production deployment or hiring outcome is claimed.

## Repository layout

```text
artifactgraph/engine.py        DAG, snapshots, operations, cache and publication
artifactgraph/__main__.py      CLI and JSON execution report
examples/                     Usable five-task data pipeline and source records
tests/test_engine.py          Correctness, invalidation, caps and crash regression
tests/test_proof.py           Benchmark oracle and input guard tests
proof/benchmark.py            Five-mode reproducible comparison
verify.py                     One-command verification and saved logs
docs/ADR.md                   Decisions, trade-offs and alternatives
docs/POSTMORTEM.md             Reproduced cache-policy bypass and repair
docs/BENCHMARK.md              Executed measurements and limitations
results/experiments/          Larger benchmark and raw action reports
Dockerfile                    Optional container run
.github/workflows/ci.yml       macOS/Linux Python 3.11/3.14 checks
```

## Docker and CI

```sh
docker build -t artifactgraph .
docker run --rm --network=none --cpus=2 --memory=512m artifactgraph
```

See the [container guide](docs/CONTAINERS.md) for runtime and test images.
The [larger benchmark](docs/BENCHMARK.md) exercises 40,000 rows and verifies
partial invalidation against a full changed-input rebuild.
