# ReplayForge

ReplayForge turns out-of-order JSONL updates into a deterministic current-state
snapshot. It sorts bounded runs on disk, rejects conflicting event identities as
a group and publishes a new generation through an atomic manifest swap.

## Run the example

Use Python 3.11+ on macOS or Linux. The runtime and verification tools use the
standard library.

```sh
python3 -m replayforge examples/events.jsonl --output out
```

Open `out/manifest.json` and follow the `snapshot` and `quarantine` paths
relative to `out/`. The example upgrades Alice, removes Bob through a tombstone
and quarantines Carol's conflicting updates.

## Verify correctness and resource use

```sh
python3 verify.py
```

This runs fault and correctness tests followed by three paired measurements over
100,000 dirty events. For a shorter run use `python3 verify.py --rows 1000 --repeats 1`.

The separate stress test checks a million updates against an independent SQLite
reducer. Allow at least 650 MB of temporary disk space for the default workload.

```sh
python3 -m proof.stress --rows 1000000 --run-mib 8
python3 -m proof.stress --rows 1000000 --run-mib 8 --hot-percent 90 --output results/local/stress-hot.json
```

| One local run per workload | Compiler wall time | Compiler peak RSS | Peak live spill | SQLite hash |
|---|---:|---:|---:|---|
| Uniform, 10,000 entities | 9.713 s | 55.91 MiB | 177.83 MiB | Matched |
| 900,000 updates to one entity | 10.261 s | 57.73 MiB | 185.23 MiB | Matched |

The 8 MiB budget applies to encoded bytes per initial run. The separate RSS
measurement includes the compiler's interpreter and object allocations. Both
fixtures produced 16 initial runs. See [measurement boundaries and raw evidence](docs/BENCHMARK.md)
for input sizes, cumulative spill writes and verification times.

To see how an internally consistent snapshot can still be wrong, run
`python3 -m proof.negative`. This mutates an isolated copy of the reducer,
reproduces a SHA-256 disagreement with SQLite, then restores and retests the
original code. See the [failure analysis](docs/POSTMORTEM.md). Local reports
go to `results/local/` and the supplied traces live in `results/experiments/`.

## Data contract

```json
{"entity_id":"customer-17","version":4,"event_id":"change-004","op":"upsert","payload":{"plan":"pro"}}
```

- Required: nonempty `entity_id` and `event_id` (at most 256 UTF-8 bytes each),
  integer `version` in `[0, 2^63-1]`, and `op` equal to `upsert` or `delete`.
- Upserts require an object payload. Deletes accept an absent or empty payload.
- Unknown fields, duplicate JSON keys, invalid UTF-8, non-finite numbers, excessive
  nesting, invalid types and oversized physical lines are quarantined.
- Identity is `(entity_id, version, event_id)`. Exact normalized copies collapse.
  Different operations/payloads for the same identity quarantine the **entire
  identity group**. A group-level diagnostic records its count; raw conflicting
  rows are not buffered or duplicated into quarantine.
- The latest nonconflicting event is the maximum `(version, event_id)` for the
  entity. A winning delete suppresses that entity. Conflicting newer identities
  are excluded, so an older surviving event can become the winner. This is an
  explicit policy, not a claim of universal CDC semantics.
- Event IDs use Python's Unicode string ordering without Unicode normalization.
  Arrival order never overrides the declared version/event-ID policy.

Snapshot lines contain `entity_id`, `version`, `event_id`, and `payload`, sorted by
entity ID. Equivalent input permutations produce identical snapshot bytes.
Quarantine diagnostics include original line/byte locations for malformed inputs,
so their hashes need not remain equal when malformed input lines are reordered.

## Architecture

```text
immutable JSONL input
  -> bounded physical-line reader + schema validation
  -> bounded sorted runs
  -> levelled fan-in compaction + final multi-pass merge
  -> constant-state identity reduction
  -> immutable snapshot/quarantine files
  -> atomic manifest replacement
```

Run buffers are capped by record count and normalized byte count; merge fan-in is
bounded. The reducer holds one identity summary and one entity candidate, including
for millions of identical/conflicting events. Levelled compaction bounds the number
of live run descriptors instead of retaining an entry for every original run.

```sh
python3 -m replayforge input.jsonl --output out \
  --chunk-records 1000 --run-bytes 8388608 --fan-in 16 \
  --max-record-bytes 65536 --disk-budget-bytes 268435456
```

The physical-record byte limit includes its newline. Oversized records are drained
in bounded chunks. A valid record that exceeds the configured run budget causes
the run to fail, preserving the prior publication; resource settings never silently
reclassify valid data as malformed.

The disk budget counts generated run, snapshot and quarantine data, including
coexisting old/new runs during merging. It excludes the input, previous published
generations, filesystem overhead, small pointer/lock metadata, and orphan files
left by an abruptly killed process. Native execution has no hard OS RSS quota.
Limits on encoded bytes and record count constrain the algorithm; Python object
overhead and measured RSS are reported separately.

## Publication and recovery

The compiler holds an exclusive advisory output lock. Generated files live on the
same filesystem as the output. Snapshot/quarantine files are flushed and fsynced,
promoted into an immutable content-derived generation directory, and finally made
visible by replacing the small `manifest.json` pointer atomically. Readers must
read the pointer once per snapshot and use the referenced immutable files.

A deterministic `before_publish` fault exits the process after generation creation
but before pointer replacement. The old manifest remains valid; rerunning verifies
and reuses the complete generation. The tests execute this failure in a real child
process. This is process-failure evidence, not physical power-loss validation.

Failures before pointer replacement preserve the previous manifest. If the final
directory sync fails after replacement, the new pointer is already visible:
`PublicationUncertain` is raised (CLI exit 2), and the caller must inspect that
manifest before retrying. The compiler does not misreport this as a rolled-back
publication. A regression injects this exact post-commit error.

Inputs must remain immutable during compilation. Size/inode/mtime changes are
detected and refuse publication; these checks are not protection against adversarial
same-size edits with restored metadata. Use an immutable copied/object-versioned
input when that stronger contract is required.

There is no mid-run checkpoint resume: an interrupted run restarts from the input.
Completed generations are reusable. Automatic garbage collection is intentionally
absent, so retained published generations and crashed-run orphan directories need
an operator retention policy. Never delete a generation still referenced by readers.

## Repository

```text
replayforge/core.py          Reader, external sort, reduction, budgets, publication
replayforge/__main__.py      Working JSONL-to-snapshot CLI
examples/events.jsonl       Small useful example with duplicate/conflict/delete
tests/test_replay.py         Independent oracle and adversarial/fault tests
proof/benchmark.py           Seeded workload and paired subprocess measurements
proof/stress.py              Uniform and skewed workloads with SQLite oracle
proof/stress_child.py        Isolated compiler timing and RSS collection
proof/negative.py            Reproducible wrong-winner mutation experiment
tests/test_stress.py         Spill, skew, SQL and digest regressions
verify.py                   One-command verification
docs/ADR-001.md              Decisions, rejected alternatives, scope
docs/POSTMORTEM.md           Resource-limit semantic bug and regression
docs/BENCHMARK.md            Actual measured results and workload
Dockerfile                  Optional isolated verification
.github/workflows/ci.yml     Linux/macOS and Python 3.11/3.14 matrix
```

The benchmark compares the same correct pipeline using one large in-memory run
against 256-record runs and bounded merging. It does not claim the bounded variant
is faster. An independent dictionary-based oracle supplies expected output hashes
outside timed subprocesses. All raw trials, environment and source hashes are saved.

## Scope

ReplayForge processes immutable batches on one host. A publisher controls
one output directory, and readers use the manifest to select their generation.
Continuous ingestion, storage cleanup, remote coordination and hostile writers
require separate mechanisms.

See the [container guide](docs/CONTAINERS.md) for runtime and test images.
