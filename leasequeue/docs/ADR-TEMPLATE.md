# ADR template

Copy this file for a new decision; do not overwrite ADR-001.

## Decision identity

State the number, title, date, status, owner, and superseded ADR if any.

## Trigger and constraints

Describe the concrete failing workload or requirement. Record hardware, memory, latency, time and operational constraints. Link the reproducer or evidence; distinguish observed behavior from hypotheses.

## Invariants

List the properties that must remain true before and after the change, including restart, retry, overload and malformed input. Define the exact boundary of any delivery or durability guarantee.

## Options and decision

Compare at least two viable alternatives and the status quo. For each, record latency/throughput, memory/storage, complexity and operational costs. Explain the selected option and the condition that would make a rejected option preferable.

## Implementation and compatibility

Identify affected modules, data migrations, configuration defaults, failure propagation and rollback. State whether old data and clients remain compatible.

## Verification and measurements

Specify a reproducible command, workload, baseline, raw output location, environment manifest and correctness oracle. Record actual results only after execution. A planned target must be labeled as a target; an unrun measurement must be labeled unmeasured.

## Consequences and revisit trigger

Document what gets worse, the accepted limit, and the concrete measurement or requirement that triggers revisiting this ADR.

