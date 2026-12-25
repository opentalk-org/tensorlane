# Proposal: Continuous real-time data flow (fast ingress, changefeeds, reactive runs)

> **Status:** Proposed design (not implemented). Independent of [apps and views](apps-and-views.md), [online actors](online-actors.md), and [open gateways](open-gateways.md).

## Problem and latency boundary

Tensorlane's current execution model processes finite snapshots: each `tl run` captures a Git snapshot, computes missing increments, and publishes one atomic commit. That works well for batch pipelines and manual iterations, but running continuous near-real-time business workflows (100ms–5s latency — live ticket triage, CDC/event ingestion, anomaly feeds, streaming enrichment, webhook/queue sinks) hits four bottlenecks today:

1. **Commit and Git churn**: Every small `external` edit or run creates a fresh Git ref capture and separate `fsync`ed catalog commit.
2. **Block fragmentation**: Rapid 1–10 row appends create many tiny Lance files, degrading downstream scan and planning latency.
3. **No outbound delta stream**: Consumers can only poll `tl sql` on whole branch heads; there is no cursor-based stream of newly committed rows.
4. **No reactive execution**: Triggering incremental runs on new data requires an external polling loop that re-parses `.tlane` and tears down warm workers between micro-batches.

*(Sub-50ms interactive request-response serving is intentionally out of scope here and handled separately by [online actors](online-actors.md), because catalog transactions do not belong on a 20ms request path.)*

## Design

### 1. Fast `external` ingress (bulk Arrow + data-only commits + coalescing)

- **Bulk Arrow IPC / Parquet edit framing**: Allow `Edit` operations to stream Arrow IPC batches directly (in addition to JSONL), enabling GB/s incremental ingestion from any external database, CDC producer, or stream processor.
- **Data-only fast commits**: When an `external` edit or reactive run executes against an unchanged source tree, reuse the parent commit's pinned `git_sha` and retained Git ref instead of creating a new Git commit object per micro-batch.
- **Server-side write coalescing**: Serialize and coalesce concurrent `append`/`upsert`/`delete` requests on hot `external` tables over a short configurable window (e.g., 100–500ms or byte/row threshold) into **one** Lance block and **one** atomic catalog commit. Callers receive acknowledgement once their batch's commit is durable.
- **Background compaction**: Periodically compact small micro-batch blocks of hot `external` tables into target-sized Lance files (preserving permanent row IDs, high-water marks, and immutable history) so planning probes and DataFusion scans stay fast.

### 2. Cursor-based table changefeeds (`subscribe` / `tl watch`)

Expose a general, read-only changefeed on any branch and table:

```sh
tl watch triage.tlane:alerts --since <commit_id> --format ndjson   # or --format arrow
```

- **Protocol**: Client supplies `(branch, table, since_commit | "head")`. Server emits ordered change envelopes `(commit_id, parent_commit_id, deltas)` where `deltas` streams only newly appended, updated, or deleted rows (using Arrow IPC or NDJSON).
- **Efficient delta reading (`tl-store`)**: Diff consecutive commit manifests at the logical block/overlay level so unchanged blocks are never scanned.
- **Zero publication backpressure**: Commit publication only updates an in-memory `tokio::sync::watch` head pointer (same pattern as existing `observe`/`health` in [session.rs](../../crates/tl-server/src/session.rs)). Subscriber tasks wake asynchronously, read immutable deltas from `tl-store`, and lag or disconnect cleanly if too slow — never delaying commit publication.
- **General sink model**: Any external consumer (warehouse loader, message queue producer, webhook dispatcher, alerting script, or SSE feed in [apps and views](apps-and-views.md)) simply checkpoints the last processed `commit_id` for at-least-once delivery across restarts.

### 3. Event-driven continuous runs (`tl run --continuous`)

```sh
tl run triage.tlane:alerts --continuous --debounce 500ms
```

- **Event-driven, zero polling**: Coordinator watches the head signal of upstream `external` roots in the target's closure. When an upstream root advances, a debounce timer schedules the next incremental run.
- **Skip recompilation on unchanged source**: Reuse the pinned `Compilation` (skipping `tl-lang` parsing and DataFusion schema validation) while the source Git SHA is unchanged.
- **Warm worker retention**: Keep `op` instances (including GPU models) resident on assigned `tl-node` workers across consecutive continuous micro-batches, subject to an idle TTL and preemption so idle continuous jobs never starve batch/training workloads.
- **Failure isolation**: If one micro-batch fails (e.g., malformed row), existing `partial`/`failed` semantics preserve verified progress and errors without advancing the branch until resolved or skipped by policy.

## Workbench (`tl ui`) integration

- **Run header / Top bar**:
  - **Run Continuous** action (next to `Run` / `Try`, with debounce setting) and a **Stop continuous** control when active.
  - Shows a `Continuous` live pill alongside the auto-refresh indicator ([frame.js](../../ui/workbench/shell/frame.js)) displaying micro-batch rate, last commit lag, and incremental rows processed.
- **Data tab**:
  - **`Follow live` toggle button** on table grids (backed by `subscribe` SSE) that streams newly committed row deltas directly into the grid without reloading the page.
- **Storage & GC activity view**:
  - Displays write-coalescing batch rate and pending background compaction status for active `external` tables.

## Hot-path performance invariants

| Concern | Invariant |
| --- | --- |
| **SQLite WAL / Postgres lock contention** | Write coalescing bounds commit frequency regardless of client concurrency; catalog transactions remain short metadata-only swaps. |
| **Block fragmentation** | Coalesced writes + background compaction uphold *"avoid a file per key, call or emission"* ([storage.md](../storage.md#files-and-reads)), keeping `tl plan` probes and scans bounded. |
| **Slow subscribers** | Publication never waits on changefeed readers; lagged subscribers either catch up from immutable commits or receive an explicit `Lagged` cursor reset. |
| **Batch & cache-hit parity** | Standard `tl plan` / `tl run` paths are unchanged; full cache hits still perform zero object-storage requests. |

## Proposed crate and component changes

No new crate is required.

- **`tl-api`**: add `Subscribe` request/event types, Arrow IPC `EditBody` variant, data-only/coalesced edit options, and `RunContinuous` options.
- **`tl-store`**: add block-level commit delta reader for changefeeds, data-only commit publication reusing parent `git_sha`, and background compaction trigger for micro-batched `external` roots.
- **`tl-coord`**: add `subscribe` watch/delta streaming, per-root `external` write coalescing queue, and event-driven debounced continuous runner with cached `Compilation`.
- **`tl-node`**: retain warm `op` workers across consecutive continuous runs with idle TTL and preemption support.
- **`tl-server`**: wire `Subscribe` and Arrow bulk `Edit` in `session.rs` (with read/edit authorization checks).
- **`tl-cli`**: add `tl watch <table> [--since <commit>] [--format ndjson|arrow]` and `tl run --continuous [--debounce <dur>]`.
- **`py/tensorlane`**: expose `client.subscribe(...)` and Arrow-batched `append`/`upsert`.
- **Untouched**: `tl-core`, `tl-source`, `tl-graph`, `tl-lang`, `tl-plan`, `tl-gc`, `tl-exec`, `tl-sql`, `tl-repo`, `tl-storage`, `tl-net`, `tl-python`, `rs-worker`, `rs-worker-derive`.

## Verification criteria

- **Concurrent coalescing**: 50 concurrent writers appending rows produce coalesced commits with zero lost rows, zero spurious `PlanStale`/head conflicts, and verified permanent IDs.
- **Data-only commits**: repeated `external` appends reuse the same `git_sha` with zero new Git commit objects created.
- **Changefeed accuracy & recovery**: subscriber receives exact inserted/updated/deleted deltas across appends, upserts, deletes, and restarts from a saved `commit_id` cursor; unchanged blocks are not read.
- **Slow subscriber non-blocking**: stalling a subscriber socket adds zero measurable latency to concurrent commits.
- **Continuous incremental execution**: appending 5 rows to a 100k-row `external` table under `--continuous` recomputes only the 5 affected rows with warm worker reuse and zero recompilation.
- **Compaction invariance**: background compaction reduces chunk count while preserving row IDs, order, SQL outputs, and cache hits.
- **Speed suite regression**: existing `benches/speed/` and `benches/parity/` benchmarks show zero regression.
