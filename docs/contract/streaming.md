# Streaming, resume, and feedback

## Stream inputs and outputs

The Python wrapper recognizes iterable/iterator annotations and explicit `stream=[...]` parameter names. There is no exported `fg.Stream` class. A `Table` supplies records; a `Column` supplies its projected values. Each iteration over the input creates a pass; passes and consumed offsets are recorded for resume decisions.

Source generators have no input rows. Per-row generators expand one parent. Stream generators consume a table/column and yield rows; a non-generator stream consumer returns a `Value`. A generator's return value is distinct from its yields and is accessed through eligible `Table.result` references.

Row-plus-stream calls consume the stream for each row; live feedback execution has separate loop handling. Plain 1→N expansion collects all yields for one parent in a Python list before sending them. Source and whole-stream generators can send yields during the call. A parent with many children can therefore require large memory and delay downstream work. Do not assume every Python `yield` is immediately visible as a committed SQL row.

## Expansion requirements

The required 1→N behavior replaces per-parent list buffering with bounded chunks and backpressure. Completed chunks survive interruption; child ids and `_pos` remain stable. A partial parent is not a complete cache hit. Retry/restart must reconcile previously published children, remove obsolete tails, and produce the same final output as a successful run. Downstream consumption starts before the parent finishes, and temporary storage does not grow with every yield of a large archive.

These are required changes to the current expansion behavior above. Early publication does not guarantee exactly-once external side effects. Parent-based `keep` and sliced refresh are defined in [cache requirements](cache.md#per-parent-cache-requirements).

## Resume decision

Resume decisions use previous call status/key, recorded cursors, committed yields, input growth, and changed input offsets. It returns one of:

| Condition | Result |
| --- | --- |
| No previous call | New call. |
| Previously read input changed; a valid earlier resume-type yield exists | Rewind to the last checkpoint before the affected reads. |
| Previously read input changed; no usable checkpoint | New call, never a hit. |
| Same key, previous success, no input growth/change | Hit. |
| Same key, resume enabled, usable last checkpoint, cursor permits continuation | Continue from the last resume-type yield. |
| Otherwise | New call. |

Continuation requires each recorded stream to have one complete pass when a cursor exists. Multiple passes and incomplete passes prevent this continuation path. A later yield of another type does not replace the last resume-type checkpoint. Rewinding replaces invalid output tails; it does not simply append another copy of the old attempt's yields. A restarted chain that yields again an `_id` its own kept links committed (resumable code that re-emits its last output) replaces that row: the same chain's deterministic rewrite. The same `_id` from another chain or call of the job still fails the job.

Checkpoint type is obtained from the annotation of `resume`. With no usable checkpoint, retry/re-execution can start at the beginning. The runtime persists read positions and yielded state, not arbitrary Python stack frames or external side effects.

## by and count

`by="column"` partitions streaming inputs by key; equal keys are handled together. Edits can rewind affected buckets independently. Output readers still observe table order rather than worker completion order. `count` without `by` on streaming work creates a rank group; group size affects the computation's identity. See [workers.md](workers.md).

## follow and loops

`follow=True` keeps selected computation consuming live inputs until cancellation or failure. Editable inputs are included in live reads even when not explicitly selected. The graph checks identify `fg.calls`, `fg.errors`, and `fg.logs` as appended system inputs for following.

The planner analyzes strongly connected components for feedback. Selecting a loop member includes the component. It rejects completion-dependent nodes inside loops and a call reading its own live output as a stream. Values used for initialization can introduce a completion dependency and therefore cause a loop/follow refusal.

SQL classification distinguishes row-local from set-based operations. A blanket rule that all aggregation is legal or illegal under follow is wrong: fixed inputs and maintained editable-table paths differ from endless op outputs. Grouping over unlisted editable inputs can be maintained, while set-based consumers of endless live op outputs can be rejected.

Runtime queues and stage reads use backpressure, but this is not a universal constant-memory guarantee for all API inputs. Literal Python uploads, explicit materialization, and some metadata providers collect data; see [differences.md](differences.md).

