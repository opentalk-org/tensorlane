# Runs and observation

## Project.run

`run(*targets, follow=False, refresh=(), keep=(), limit=None, name=None)` requires at least one target. `limit`, when supplied, must pass the Python positive-int check. `refresh` and `keep` sequences contain `Op` objects. Mapping-form refresh maps an `Op` to a view node; passing an arbitrary table fails. Building the request also packages source and call sites. Submission uploads an unrecorded bundle, retries once for `BundleMissing`, and returns `Job` after a job id is obtained.

| Target/read | Behavior |
| --- | --- |
| Selected computed column | Selects its producer. |
| Selected table | Selects its row production and current computed columns. Current stored column recipes can be reopened from saved code/call sites. |
| Selected value | Selects its producing call. |
| Unnamed/unstored prerequisite | Executes inside the consuming computation as needed. |
| Graph output | Selection expands through the relevant captured graph nodes. |
| Feedback component | Selection includes its loop component. |
| Unlisted stored producer | Does not run automatically to catch up with new rows. Its committed output is read. |

Planning records fixed input versions. Listed producers feed downstream stages live. Editable inputs become live when listed, in follow mode, and in the planner's limited-run handling. A normal finite unlisted editable input is resolved through the fixed input path. Explicit version references select their requested historical state.

This is not a whole-job transaction. Execution publishes batches incrementally. A failed or cancelled job can have committed output. There is no whole-job atomic commit across tables.

## Refusals before execution

The planner rejects conflicting op definitions, unread listed editable tables, incompatible writer types, unavailable view columns, invalid costs/resources, and invalid keep/refresh requests. It also rejects reads of stored prerequisites whose producing code differs from the recorded definition, incomplete samples consumed as full data, and required computed data with no usable recorded producer.

New upstream rows alone do not cause an unlisted producer to run. Historical reads and certain source-only definitions have exemptions in stale checks. A listed consumer reading a live table both directly and through an unlisted per-row producer is rejected. Completion-dependent consumers of endless/live producers are checked before execution; [streaming.md](streaming.md) describes the exceptions and limits.

Required preflight also checks secret decryption, healthy capacity for each required environment (or a clear warning), and valid pinned node working directories before any lease. These deployment checks must not become sequential network calls on the commit path.

## Job API

| Member | Behavior |
| --- | --- |
| `id` | Job id returned by submission or supplied to `Project.job`. |
| `status` | Queries native status until a terminal state is seen; then caches it on this handle. |
| `wait(timeout=None)` | Waits for terminal state or the deadline and returns the same `Job`. A timeout returns a potentially still-running job, not `TimeoutError`. Failed/partial row summaries print to stderr once per handle. |
| `cancel()` | Sends cancellation through the runtime. It is not a rollback operation; observe terminal status with `wait`. |
| `progress()` | Fetches progress now and returns a `Result` over that captured in-memory table. |
| `logs(op=None, follow=False)` | Yields stored stdout/stderr lines in timestamp order, optionally filtered by op name. Follow polls until the job ends. |
| `pin()` | Marks the job pinned in the catalog for retention. Explicit deletion has separate checks. |

States are `queued`, `running`, `succeeded`, `partial`, `failed`, and `cancelled`. There is no public `cancelling` state. `Project.job(id)` checks native status before constructing a handle; it does not submit new work.

Progress columns are `op`, `rows_in`, `done`, `cached`, `pending`, `failed`, `throughput`, and `workers`. Counts are signed 64-bit integers in the Python result, throughput is float64, and op is string. `pending = max(0, rows_in - done - cached - failed)`. Throughput is computed rows divided by elapsed job seconds, not an instantaneous rate. Worker count comes from reported progress or falls back to configured assignment.

The required progress model reports the total known upstream rows immediately, not just the prefetch window: for example, 8,192 processed out of 23,112 known rows. Unknown live totals remain unknown. Rolling 5- and 15-minute rates and measured ETA supplement counters; successful and failed work stay separate. Current progress fields above are unchanged until the API and implementation are updated together. Diagnostic metrics and commands are defined in [CLI](cli.md#required-control-surface).

Log following advances using `time > last_seen_time`. Later-arriving entries with the same timestamp can be missed. Each poll materializes the new lines through `to_pylist()`.

## Diagram

`Project.diagram(*targets)` requires targets, builds a graph specification, and asks the runtime to draw it with two preview rows. It does not submit a job or start a model worker. It can read metadata/data previews and can fail while constructing the graph. The result is a dictionary containing graph boxes, edges, groups, and data previews.

