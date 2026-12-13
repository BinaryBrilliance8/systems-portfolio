# How a wrong winner passed the integrity check

On 13 December 2026 an isolated mutation experiment deliberately changed one
assignment in the reducer. It selected the first valid identity for each entity
and ignored all later ones. The external sort orders versions ascending, so this
returned obsolete records while preserving exactly one row per entity.

## Reproduce

```sh
python3 -m proof.negative
```

The harness copies only the source modules to a temporary directory. It changes
`latest = event` to `latest = latest or event` and runs 2,048 upserts over 16
entities with a 90% hot-key share. It requires a specific digest disagreement,
then restores the original module and reruns the identical workload.

| Check | Mutated reducer | Restored reducer |
|---|---|---|
| Process exit | 1 | 0 |
| Snapshot SHA-256 prefix | `400afa614cfe` | `b0562abb7b88` |
| SQLite SHA-256 prefix | `b0562abb7b88` | `b0562abb7b88` |

The [recorded traceback](../results/experiments/winner-negative.json) includes
the full digests, input arguments and source hashes. In the failed run the file
matched its manifest because both were derived from the same outdated winners.
A content checksum detects changed bytes. It cannot decide whether the reducer
selected the correct events.

## Regression guard

The maintained reducer replaces the candidate on each valid sorted identity.
Conflicting groups leave the previous candidate untouched. SQLite rereads the
source independently, comparing version and event ID directly. The harness
requires its output digest to match both the published file and manifest.
Tests cover late arrivals, tied versions, changed payloads and deliberate oracle
disagreement. The stress oracle assumes unique upsert identities. The separate
dirty-event oracle covers tombstones and conflicting duplicates.

---

# Resource configuration must not change data validity

Development failure found and fixed on 2026-12-10. This is a local reproduced
negative-control failure, not a production incident.

## Trigger

A schema-valid event contains a 2,000-character payload, while the operator sets
`run_bytes=1024`. The first implementation raised ValueError inside the same try
block used for invalid JSON/schema input. The broad validation handler classified
that valid event as malformed and published a snapshot without it.

That violated the invariant that resource constraints may fail a run but must not
silently alter the data contract. Changing a performance setting could change the
business result.

## Fix and evidence

Oversized normalized records now raise BudgetExceeded outside the malformed-input
classification. Publication fails and the existing manifest remains unchanged.
The regression `test_valid_record_over_run_budget_is_fatal_not_quarantined` checks
both the exception and the byte-identical old pointer.

The prior behavior was reconstructed in an isolated copy by replacing the dedicated
BudgetExceeded with ValueError. The regression then failed because BudgetExceeded
was not raised. The exact failure log is supplied in
`results/reference/pre_fix_run_budget.log`. The delivered fixed suite passes.

## Additional failure evidence

The publication test starts a real child process with
`REPLAYFORGE_FAULT=before_publish`; it exits with code 86 after generation creation
and before manifest replacement. The old pointer still references valid files,
and a normal rerun finishes. This demonstrates the stated process-failure boundary,
not arbitrary power-loss durability or mid-stage checkpoint resume.

## Remaining limits

An invalid record is still deliberately quarantined according to the data contract.
Group conflicts emit bounded aggregate diagnostics rather than retaining all raw
conflicting rows. Abandoned temporary directories from an abrupt process exit are
outside the next run's generated-byte budget and require an operator cleanup policy.
