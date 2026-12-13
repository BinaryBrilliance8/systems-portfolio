# A warm cache bypassed a stricter record-size policy

Type: locally reproduced development failure, not a production incident.

## Trigger

First execute a valid JSONL action using the default 64 KiB record limit. Then
run the same action with a stricter four-byte record limit. Before the fix, the
action key omitted the record-size policy, so the second invocation could reuse
the previous output instead of rejecting input that violated the new policy.

## Violated invariant and root cause

A cache hit must obey the current action contract, including validation behavior.
Content, operation and runtime identity alone were insufficient: the runtime policy
could change whether that input was acceptable. Input-size and output-size checks
already run on every lookup/capture, but JSONL record validation only runs during
operation execution. Reusing an action skipped that validation.

## Reproduction

The previous behavior was reconstructed in an isolated copy by removing
`max_record_bytes` from the action-key dictionary. This regression then failed:

```sh
python3 -m unittest discover -s tests -p test_engine.py -k stricter_record_limit
```

It failed because the stricter warm invocation did not raise the required error.
The exact failed test output and altered engine hash are saved in
`results/reference/negative_control.log` and `negative_control.json`. This is a
controlled reconstruction, not a claim of a historical Git commit.

## Fix and verification

The record byte policy is now part of action identity. Changing it causes a miss
and re-executes validation; the four-byte limit rejects the record. The regression
passes in the delivered suite. Existing tests still prove unchanged-input reuse,
exact affected-descendant invalidation, corrupt-blob rejection and output equality
with uncached execution.

## Separate publication crash experiment

Another test kills a real CLI process immediately after publishing an output blob
but before publishing its action manifest. Restart finds no valid action hit,
recomputes the task and removes abandoned staging directories. A subsequent run
then gets a verified hit. This tests process-crash publication ordering; it does
not simulate power loss, hostile storage or directory synchronization failures.

## Remaining limits

The cache contract covers the deterministic built-ins. Adding a new operation
requires identifying every option that affects output or validation; its source
digest invalidates prior entries after implementation changes. Trusted filesystem
roots and advisory ownership are assumptions. There is no untrusted-code sandbox,
multi-host cache coherence or global atomic commit across all DAG outputs.
