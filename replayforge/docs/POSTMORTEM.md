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
