# Shared test examples

These are fixed test inputs and expected values. In-process Rust calls pass typed values directly. The JSON files are independent of any transport encoding.

| Files | How to use them |
| --- | --- |
| [graph](graph/) | Mount one case as `main.tlane` alongside `ops.py`. Compare the complete compiled `DesiredGraph` with the matching JSON. The cases cover a tuned map, independent expand and reduce targets, and bounded feedback. |
| [planning](planning/) | Load `graph/simple.json` with each case's base manifest and targets. Use the specified probe epoch, empty extra inputs and default pricing. Compare artifact probes, states, stages, cache count and plan hash for cold, cached and partial progress. |
| [execution](execution/) | Plan each target of `graph/branching.json` independently. The selected operation and stage match the expand and reduce assignments. Both jobs use the same captured revision. The committed receipt is the expand job's event at sequence 1. |

The [compiler test](../crates/tl-lang/tests/handoff.rs) and [planner test](../crates/tl-plan/tests/handoff.rs) run independently. The [coordinator test](../crates/tl-coord/tests/handoff.rs) checks the client projection and reconstructs both assignments from the run scope. The [store test](../crates/tl-store/tests/handoff.rs) matches the logical receipt to its destination without importing a job type. The [execution tests](../crates/tl-exec/tests/handoff.rs) check assigned reads and checkpoint access. The [job tests](../crates/tl-job/tests/jobs.rs) change individual fields to verify rejection. The [assembly tests](../crates/tl-cli/tests/assembly/main.rs) check local and hosted projects against the same cached case.

Review fixture changes with the corresponding [crate contracts](../docs/contracts.md). Keep expected results fixed while testing an implementation.
