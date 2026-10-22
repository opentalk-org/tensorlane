# Execution internals

How the node runtime (`features/execution`) runs a `JobPlan`. The rules it implements are in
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
  Up to `inflight_batches` batches run at once and leave in input order.
- **Expand** (`stages/expand.rs`): a 1→N call per parent row; the cache entry of a parent is
  its children. Stale children of a recomputed parent and children of deleted parents are
  deleted.
- **Source** (`stages/source.rs`): a generator with no table input. Its call key is
  `hash(key_base)`; a finished call with that key is a hit and its rows are replayed.
- **View** (`stages/view.rs`): a row-local view over live inputs gets an edge from each
  input it reads row by row and runs per batch; a set-based view, or one over fixed inputs
  only, waits until its inputs are committed and runs once. Details in [sql.md](sql.md).
- **Of** (`stages/of.rs`): filters yields by `type`.

## Edges and bounds

- A stored edge holds `Config::edge` rows and bytes (64k rows, 64 MB) in memory and spills the rest to a temporary
  Arrow IPC file, so a producer never waits for a slow reader.
- A `store=False` edge blocks its sender when full.
- Commit sinks flush every `commit_interval` (10 s; 0.2 s in test mode) or `commit_bytes`
  (64 MB), and at the end of the job.

## Workers

`WorkerPool` (`worker.rs`) is the only way the runtime reaches user code. Test mode uses
`apps/py/src/workers.rs`, a direct call into `fieldgraph/worker/inprocess.py`. Process
workers implement the same trait over FGP messages.
