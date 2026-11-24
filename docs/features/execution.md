# Execution internals

How the node runtime (`crates/node/src/execution`) runs a `JobPlan`. The rules it implements are in
[design.md](../design.md) section 7; this page maps them onto the code.

## A job is stages joined by edges

`NodeRuntime::run` (`runtime.rs`) builds one stage per piece of work and joins them with
edges (`edge.rs`):

```
┌───────────────┐  rows   ┌────────────────────────────┐  rows   ┌───────────────┐
│ producer      ├────────>│ table stage of T           ├────────>│ consumer      │
│ source call,  │         │ listed 1→1 columns of T,   │         │ 1→N call,     │
│ 1→N call,     │         │ in dependency order        │         │ of(T)         │
│ view, of(T)   │         └──────────────┬─────────────┘         └───────────────┘
└───────┬───────┘                        │ cells, cache entries
        │ rows                           v
        v                 ┌────────────────────────────┐
┌───────────────┐         │ commit sink per table and  │──> Lance commit, ControlPlane::committed
│ commit sink T │         │ per op cache (`cache:<op>`)│
└───────────────┘         └────────────────────────────┘
```

- **Table stage** (`stages/table.rs`): one per table that has listed columns, a listed
  producer, or listed readers. Its rows come from the producer's edge, or from a scan of
  the version fixed at job start. Each batch runs through the table's listed columns:
  cell keys → probe 1 (the row's own `__fg_key_<c>` under the pinned recipe) → probe 2
  (the op cache) → misses to `WorkerPool::call_rows` → cells and cache entries to the sinks.
  Chunks of batches (below) run at once and leave as they finish, as many as hold
  `inflight_batches` (4) batches of rows (4 096 rows, `Inflight`) and as `ChunkRows` has
  lanes: 4 at first, then one more per finished chunk up to 4 times that chunk's wall time
  over its compute, and 64 at most (`CHUNKS`). The wall time leaves out the chunk's wait for
  a free worker process or a `batch=` queue: more lanes for busy workers only queue more
  chunks for them, out of table order. Chunks that wait 500 ms for their probes and
  blob reads around 100 ms of compute open up to 20 lanes; chunks that never wait open none.
  One lane at a time lets chunk sizes grow before the lanes fill. Ordered readers get them
  back in input order through the reorder buffer (`reorder.rs`).
  A finished chunk keeps its rows until the readers take it, so a slow reader stops the
  stage after 4 096 rows.
  - **Chunks.** Each batch is cut into chunks that the workers of all the columns compute
    in about 100 ms (`ChunkRows`): 1 row at first, at most doubling after each faster chunk,
    shrinking to fit after a slower one. Only compute counts (`RowsResponse::compute`, not
    the wait for a free process): an op cache probe, a blob fetch or a commit takes its
    round trips whatever a chunk's size, so a high-latency store does not shrink chunks.
    A column 10 ms per row gets chunks of about 10 rows, so the next column and the readers
    start on the first rows while later ones still compute; cheap columns grow to whole
    batches. Chunks are never smaller than the largest
    `batch=` `max_items`, so dynamic batches fill. A table with a `timeout=` column runs
    chunks of that smallest size (1 row unless a column has `batch=` or `concurrency` above
    1): a row that hangs holds up no other row while another process of the worker is free
    (design section 3.3).
  - **Blobs.** Before a column's misses go to the worker, the node runtime fetches the
    blobs they read into its disk cache (`BlobStore::fetch_many`): one lookup for the
    chunk, then ranged reads, 64 MB in flight per process (a read counts as 256 KB at
    least, so up to 256 reads of small blobs; `READ_BYTES`, `READ_MIN`). Neighbors in one
    pack share a read of at most 8 MB while the bytes read between them are at most half of
    its blob bytes.
    The worker then opens local files, while the other chunks in flight fetch: 64 chunks of
    a 10 ms column (10 rows each) keep up to 640 blobs reading or read ahead of its worker.
    A chunk fetches only its misses, after its probes, so a rerun of hits reads no blob.
  - **Slow ops.** A chunk whose column computed longer than `commit_interval` commits as
    soon as it finishes (cells, then cache entries), so a crash repeats only the rows in
    flight. The chunk goes on without waiting for that commit.
- **Expand** (`stages/expand.rs`): a 1→N call per parent row; the cache entry of a parent is
  its children. A recomputed parent's old children are deleted before its new ones are
  written, and children of deleted parents are deleted. `InPlace` scans the output table
  beside the parents for the probe of [design §7](../design.md).
- **Source** (`stages/source.rs`): a generator with no table input. Its call key is
  `hash(key_base)`; a finished call with that key is a hit and its rows are replayed. The
  worker runs the generator on its own thread and returns a chunk at 256 yields or 50 ms
  after the chunk's first yield (`_SourceRun` in `fieldgraph/workers/inprocess.py`), so a
  clock or a poller hands on each yield as it comes.
- **View** (`stages/view.rs`): a row-local view over live inputs gets an edge from each
  input it reads row by row and runs per batch; a set-based view, or one over fixed inputs
  only, waits until its inputs are committed and runs once. In a continuous job, a stored
  set-based view over editable tables runs again at each version they settle at: their
  table stage, once caught up with the edits it has seen, flushes its sink and sends the
  version it left (`TableStage::settle`, `Ctx::settled`). A node runtime hears of an edit
  after it commits, so the stage settles only when the catalog records a job for every
  version since the edit it saw last that changed data (`only_jobs_wrote`; compactions and
  index builds change none); else it tries again in the next round. Details in
  [sql.md](sql.md).
- **Of** (`stages/of.rs`): filters yields by `type`.
- **Stream feeds** (`stages/feed.rs`): a call's stream parameters (`Read` / `Rows`). A feed
  that serves a worker (`CallFeed::fetching_blobs`) fetches the blobs of the rows it hands
  out into the disk cache before handing them out, so the worker's `iter()` opens local
  files instead of reading one blob after another from the store. Over a query (a fixed
  version), it cuts batches into pieces of 256 rows and fetches the blobs of the pieces
  ahead of the worker, about 256 MB of them (`AHEAD_BYTES`, from the blob bytes per row
  handed out so far; 256 rows before any). A live log's rows are fetched as they are read.
  Reads by the node itself (a `by=` shared reader, the row digests of `resume=`) fetch
  nothing.

## Edges and the memory budget

Every edge, live log and reorder buffer of a node runtime draws on one budget
(`fg_core::Budget`, held by `NodeRuntime::memory`): the node limit less its running
workers' `memory=` and headroom ([workers.md](workers.md#memory)); in test mode, the
machine's memory less headroom.

- **Floors.** An edge keeps the next 4 batches at its read head in memory whatever their
  size, so a batch can always move; a reorder buffer keeps the next batch in order; a live
  log keeps its newest batch. Floors count against the budget but are never refused.
- **Past the budget:**
  - a stored edge writes each new batch (read last) to a temporary Arrow IPC file and never
    blocks its sender; its reader reads spilled batches back in order, the next one ahead
    of time;
  - an unstored edge blocks its sender until the reader frees room;
  - a reorder buffer spills the batches that wait for an earlier one;
  - a live log spills its oldest batches.
- **No deadlock.** Every edge can always take its floor, so a reader that runs always gets a
  batch, and only unstored edges ever wait. Feedback loops close through live logs
  and stored tables, never through unstored edges only, so no cycle waits on itself.
- Commit sinks flush every `commit_interval` (10 s; 0.2 s in test mode), at the end of the
  job, and after the write that takes their buffer to `commit_bytes` (64 MB). A write is
  one batch, so a commit can exceed 64 MB by one batch (design section 7).

## Live logs and rewinds

- A streaming call reads an input produced in the same job from its live log
  (`fg_graph::streaming::LiveLog`), which draws on the node's budget (above).
- An edit of a row already in the log rewrites the log: a deleted row goes, an updated row
  returns at its `_pos`. The rewrite records the first offset it changed.
- A running call that has read past that offset stops and starts again from its last
  yield of the `resume=` type before the edit (from the start without `resume=`). Its
  yields after that point are deleted, and readers in the job get the deletes.
- A rewrite goes segment by segment into a fresh log (memory stays within the budget), so
  each edit costs one pass over the rows the log holds.
- The replaced call's reads end (`CallFeed::cancel`), so a generator blocked reading the
  live input returns; then the call is closed. Its worker process and the other calls in
  it keep running.

## Workers

`WorkerPool` (`worker.rs`) is the only way the runtime reaches user code. Test mode uses
`apps/py/src/workers.rs`, a direct call into `fieldgraph/workers/inprocess.py`. Process
workers implement the same trait over FGP messages. In test mode an op's per-row requests run at most
`count` at a time (its worker's processes, 1 for the default worker), as on a cluster,
where each process takes one request at a time.
