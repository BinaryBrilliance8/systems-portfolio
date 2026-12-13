# Invalid handler output aborted unrelated work

Date: 2026-12-10. Type: locally reproduced development failure, not a production incident.

## Trigger and violated invariant

A trusted handler returned `{"invalid": float("nan")}`. The worker originally
sent this result directly to the coordinator. `Queue.complete` correctly rejected
non-JSON numeric data, but its ValueError escaped the runner. One bad job could
abort the entire run, leaving unrelated jobs unfinished until another run.

The violated orchestration invariant: a handler-level output error must consume
that job's retry budget without aborting independent valid jobs.

## Reproduction evidence

Review identified the bug. To verify it, the prior output path was restored in
an isolated copy, without modifying the delivered working source. Specifically,
the worker's canonical validation and bounded JSON round-trip were replaced by:

```python
connection.send({"ok": True, "result": result})
```

Then this regression ran against that isolated copy:

```sh
python3 -m unittest discover -s tests -p test_runner.py -k invalid_result
```

It failed with ValueError from `json.dumps(..., allow_nan=False)` inside completion.
The exact traceback is saved in `results/reference/pre_fix_invalid_result.log`;
`negative_control.json` records the expected failure and altered runner hash.
This is a controlled reconstruction of the prior behavior, not a claim of an
archived historical commit.

## Root cause and fix

The worker/coordinator boundary lacked an output contract. Payload validation
existed at durable publication, too late to classify invalid results as ordinary
handler failures. Arbitrarily large results could also be serialized across IPC
before the coordinator enforced the storage limit.

The worker now canonicalizes/validates the result and enforces the configured
encoded-byte limit before IPC. It reports validation failures through the existing
failed-attempt path. The coordinator retains independent validation and its fenced
transaction. Invalid output reaches `dead` at the retry limit; unrelated valid
work completes. Tests cover both NaN output and oversized output.

## Verification and remaining limits

The fixed regression passes in the reference verification suite. The same suite
checks real worker termination, deadlines, restart fencing, and six transaction
crash boundaries. The default handler is pure and bounded by payload limits;
arbitrary untrusted code is not sandboxed. Validation cannot prevent a custom
handler from allocating excessive memory before it returns.

## Additional review fixes

- Replaced per-enqueue retained-table scans with transactionally maintained state
  counters, reconciled on startup. Lifecycle and rollback tests protect counts.
- Replaced all-row diagnostic materialization with at-most-1,000 metadata rows
  per page; the 100,000-row stress run verifies traversal and admission refusal.
- Sampled lease time after transaction acquisition and checked worker deadlines
  before accepting results. Proof commands reject Python `-O` so assertions cannot
  disappear while a report incorrectly says the checks passed.

## Reproduced stale result with an intact epoch

A controlled mutation removed the generation comparison from the SQL completion
predicate in a temporary copy. The owner, job ID, current lease status and
current deadline were all valid. A simulated clock expired attempt one, and
attempt two claimed the same job under the same owner. The old completion then
returned true. The [captured failure and restored test](../results/experiments/fencing-negative.json)
show the exact assertion, source hashes and return codes.

This failure explains why the generation belongs in the update predicate in
the same transaction as result publication. A check at dispatch time cannot
reject a worker that finishes after reassignment. Restoring the predicate
rejected the stale result and let only the current attempt publish.
Reproduce locally with `python3 -m proof.negative`.
