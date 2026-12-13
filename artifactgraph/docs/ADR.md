# ADR: verified local reuse for bounded artifact pipelines

Status: implemented, with native verification evidence in `results/reference/`.

## Contract

Given the same captured bytes, declared input order, operation implementation,
Python runtime identity and validation policy, an action produces the same bytes.
Cache reuse must preserve that contract. A DAG edge transfers the producer's
published artifact into a dependent action's captured inputs.

## Three principal trade-offs

| Choice | Benefit | Cost / rejected alternative |
|---|---|---|
| Content hashes and private input captures | Timestamp-preserving edits invalidate correctly; executed bytes match key bytes | Full input copying/hashing on every run, including cache hits. Mtime-only keys are cheaper but can return stale artifacts. |
| Fixed deterministic operations | Explicit dependencies and meaningful validation without arbitrary-code isolation | Smaller workload vocabulary. A generic shell runner would require tool/environment/dependency discovery and a sandbox to justify stronger guarantees. |
| Immutable blobs followed by atomic manifests | A crash after writing a blob cannot create a valid-looking partial action hit | More filesystem writes; orphan blobs can consume quota. Direct output mutation or manifest-first publication risks false hits. |

Bounded threads overlap I/O but do not promise CPU scaling for Python parsing.
The single-process ownership lock simplifies cache quota accounting; a shared
multi-host cache would need a different publication and eviction protocol.

## Key and storage identity

`SHA256(canonical JSON(operation version, engine source digest, Python identity,
record byte policy, ordered input labels/digests/sizes))` identifies the action.
Blobs use their output SHA-256. Output target paths and elapsed timings do not
affect artifact identity. Each candidate hit re-hashes the blob; a corrupt object
becomes a miss. A checksum binds the manifest to its requested action key,
digest and file size. Accidental swaps of otherwise valid records fail validation.
Digest collision resistance is assumed; malicious cache operators
and hostile filesystem mutation are outside the supported threat model.

## Failure and resource policy

Malformed input, missing dependencies, cycles, path traversal, symlinks below
configured roots, overlapping outputs and exceeded limits fail explicitly. There
is no partial-success report. Previously successful tasks' output files may remain
after a later task fails; global pipeline atomicity is not promised. A no-cache
baseline retains the same input validation/snapshot/output mechanisms, changing
only whether reusable action results are read/published.

Source/input/output bytes and worker count have separate bounds. Stored cache
quota excludes active snapshots, atomic-copy scratch files, final output copies
and filesystem overhead. Quota exhaustion fails rather than evicting unknown
active references. Reserved staging names are cleaned only while holding the
configured root's exclusive lock.

## Verification and reversal conditions

The tests compare exact output content, warm execution counts, changed-descendant
sets, preserved-mtime changes, corrupt cache objects, policy changes and a real
SIGKILL before action-manifest publication. The benchmark uses seeded records,
an independent merged-record oracle, equal-worker comparisons and uncached checks
for both unchanged and changed inputs. Raw runs retain cold-cache overhead.

Revisit snapshots only if profiling demonstrates their cost dominates and an
equally defensible immutable-input source is available. Add eviction only with
reference accounting and concurrent-read tests. Add arbitrary tools only after
defining their toolchain/environment identity and isolation model. Add remote
execution only for a measured workload whose parallel compute justifies the
distributed-state complexity.
