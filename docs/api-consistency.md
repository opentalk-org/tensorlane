# API consistency fixes

These rules describe required or proposed changes, not implemented guarantees; the sections distinguish the two. The [contract](contract/README.md) describes current behavior. No new public names or options are proposed.

## 1. Read the same column the same way

Today SQL applies local recipe definitions, but `p.get(column)` does not. After changing a function, SQL can hide old cells while `get` returns them.

Proposed fix: both reads use the same recipe visibility rules. `get` still decodes blobs and orders values by `_pos`; neither read runs missing work.

Acceptance: compute a column, change its function, and read it both ways before and after rerunning. The visible values agree, allowing for ordering and blob decoding.

## 2. Treat graph inputs consistently

Today a graph rejects adding a column to a passed-in table but allows replacing or removing an existing column.

Proposed fix: a graph cannot add, replace, or remove columns on its input tables. Reject mutations before they change local definitions or persistent data, including when the wiring function later raises. Return new expressions for the caller to name. This rule does not promise rollback of arbitrary Python side effects.

Acceptance: adding, replacing, and deleting input columns all fail without changing the table. Creating tables inside the graph and returning expressions still work.

## 3. Bind references consistently

Today direct `Column`, `Table`, and `Value` arguments work, but only columns work inside lists, tuples, and dicts. References passed through `**kwargs` are rejected.

Proposed fix: use the same recursive binding rules for ordinary parameters and `**kwargs`. Packaging a reference in a container preserves its dependency, value, and cache identity. Existing shape rules still apply: row inputs must agree on their table, and stream inputs must be identifiable. Reject ambiguous shapes with an explanation of the offending argument.

Acceptance: valid direct, nested, and keyword arguments resolve equivalent dependencies and values. Tests also cover mixed-table and ambiguous stream arguments, rather than accepting every container blindly.

## 4. Stream expansion outputs

The required chunking, recovery, and bounded-memory behavior is defined in [streaming](contract/streaming.md#expansion-requirements), with acceptance checks in [benchmarks](benchmarks.md#cache-and-streaming). Plain expansion currently buffers a parent's yields before sending them.

## 5. Give Result one reuse rule

Today consuming a SQL `Result` reruns the query, while consuming a progress `Result` replays captured counters.

Proposed fix: make both lazy reads that refresh on each consumption. Call `job.progress()` without fetching counters; fetch them when its result is consumed, just as SQL does. Users wanting a retained result materialize it once with `to_arrow()`. This avoids silently retaining whole query results in memory.

Acceptance: consume the same result, change the underlying data or progress, and consume it again. Both reflect the new state; an already materialized Arrow table remains unchanged.

## 6. Preserve results across op shapes

The required first step is parent-based `keep=` and sliced refresh for 1→N, defined in [cache](contract/cache.md#per-parent-cache-requirements). This includes the same async concurrency support as other per-row operations.

Extending preservation to whole-stream and rank-group histories remains a broader proposal. Reuse must include cursor/checkpoint history, reject incompatible identity/checkpoint/rank layouts, and invalidate changed inputs. Partial calls cannot become complete hits. Current support remains plain 1→1 until these changes are implemented.
