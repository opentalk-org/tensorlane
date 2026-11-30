# Keys and cache reuse

## What determines identity

The client hashes reached callable code, relevant constants and initialization arguments, and package versions in the selected worker environment. Op shape metadata includes the yielded identity field, stream-parameter names, generator/class form, and resume parameter. Call identity includes bound constant hashes and argument kinds. Whole-stream call sites also include input table identities so continuation can track growing inputs; per-row call bases avoid table identity to allow reuse through slices/views.

Fieldgraph combines call/code identity with data read by the computation. A stored cell's identity and its recipe version are distinct. SQL hides cells incompatible with the local recipe. `Project.get(Column)` currently bypasses that local overlay and can return older values; see [SQL](sql.md).

Batch packing, worker placement, CPU/GPU/memory requests, async concurrency, store location, disk caching, and indexes are not result inputs. Worker environment package changes can change keys. Streaming `count` without `by` denotes a rank group and affects identity; it is not merely a throughput knob.

Code walking cannot statically discover every dynamic lookup. The key walker has warning paths for dynamic behavior. This contract does not promise dependency discovery for arbitrary `eval`, external services, or undeclared files. Secret names participate in identity; secret values are resolved later and are not hashed.

The required environment rule is stricter: package identity comes from the resolved worker lockfile, never unrelated packages in the submitting venv. Submitting identical code for the same worker environment from two different client environments must produce the same key. A placement profile must not enter that key. Explicit client-as-worker execution still hashes the actual resolved execution environment.

## Reruns

Cache hits avoid executing the corresponding user code. Failed rows are not cached as successful outputs. Returning `None`, an error string, or another ordinary value is a successful return and can be cached. Fragment coverage can avoid reading unchanged covered input fragments. Streaming reuse follows [streaming.md](streaming.md), not the per-row rule alone.

## keep

`keep=[op]` maps changed code onto an earlier stored key. The coordinator rejects it when:

- The same op is also in sequence-form `refresh`.
- The run does not execute that op.
- There is no stored different code key for the same output to keep.

`keep` works for every op shape: per-row, 1→N, streams, `by=`, rank groups, loops and actors. The earlier key is the one that last wrote the same output (the same column, or the same table for row-producing ops), so a refactor that renames or splits functions can still keep it. Per-row and 1→N cells, stream links and checkpoints, and actor checkpoints written under the old key are reused; new input runs the new code, starting from the kept state. The mapping is recorded and reused for the corresponding new code key on later runs. `keep` is an assertion by the caller; the runtime does not prove semantic equivalence of old and new code, nor that new code can load old checkpoint state.

## refresh

`refresh=[op]` requests recomputation of a selected/reached op. Naming an op the job does not run is rejected. `refresh={op: view}` sends the view SQL and bound parameters as a slice; the coordinator requires string `_id` results. The client accepts views specifically, not any `Table` holding ids.

The planner distinguishes whole-op refresh from per-row slices and invalidates dependent reuse accordingly. Stream/expansion refresh is not interchangeable with plain per-cell slicing. Combining sliced refresh with keep follows separate planner paths from sequence refresh; do not infer a general prohibition from the sequence-form check.

## Per-parent cache requirements

Required behavior extends `keep=` and `refresh={op: slice}` to 1→N. An unchanged completed parent reuses all its cached children under `keep`; new parents run new code. Sliced refresh identifies parent ids, recomputes their children, and removes obsolete child outputs without touching unrelated parents. Partial attempts remain incomplete. Output identity changes cannot be hidden by a code-preservation assertion.

These changes must preserve the same per-input-row option rules as 1→1, including async `concurrency=`. General streaming/rank-history preservation remains a separate proposal in [API consistency](../api-consistency.md#6-preserve-results-across-op-shapes).

## Samples

`limit=N` caps root reads, not the final row count of every downstream node. A source that expands a row can still produce multiple rows. Stored results record sample provenance. A full run cannot silently consume a limited upstream result as complete data. Per-row hits can be reused when valid, while a computation reading a whole sample has different input identity from one reading the full input.

