# Fieldgraph Design

This document defines Fieldgraph's data model, execution semantics, cache contract, SQL surface, auth model, and CLI. Every public Python name and signature lives in [api/fieldgraph.pyi](api/fieldgraph.pyi).

## 1. Model

Fieldgraph is a streaming dataflow and ML pipeline framework. Its runtime is Rust; Python appears only in the client API, op-key hashing, and workers that execute user functions.

- **Ordered, versioned tables** stored as Lance datasets in an object store (S3, R2, GCS, or local directory in test mode). Every row carries `_id`, `_pos`, `_job`, and optional `_parent`, `_call`, `_cursor`, `_source`.
- **Ops** are ordinary Python functions, generators, async functions, or classes decorated with `@fg.op`. Shapes come from the Python signature:
  - **1→1** (`def f(x) -> Y`): adds a computed column `t["y"] = op(t.x)`.
  - **1→N** (`def f(x) -> Iterator[Y]`): expands each parent row into child rows of a new table `p.table("kids", op(t.x))`.
  - **N→M / N→1** (`def f(rows: fg.Stream[...]) -> Iterator[Y] | Y`): consumes a streaming table (training, evaluation, aggregation) and yields outputs (metrics, checkpoints, predictions) as it runs.
  - **Source** (`def f() -> Iterator[Y]`): produces rows with no input table.
  - **Actors** (`@fg.op(actor=True)`): long-lived stateful instances reachable bidirectionally via `p.actor(...)` and `Future.result()`.
- **Views** (`p.view(name, sql, store=False|True)`) express filters, joins, projections, and aggregations in DataFusion SQL.
- **Multi-writer tables** (`p.table("recordings", writer)`) normalize multiple sources into one canonical schema, tracked by `_source`.
- **Grouping** (`@fg.graph`) composes nodes into reusable input → output subgraphs.

## 2. Execution & Run Rule

- **Run only what is listed:** `p.run(t.y, model)` computes only the listed targets and their uncomputed prerequisites. Adding rows to an upstream table does not invalidate unrelated targets unless listed.
- **Streaming end to end:** Every stage runs as a bounded pipeline (`read → probe → batch → worker → commit`). Stored outputs commit incrementally; unstored edges (`store=False` views or unnamed ops) stream through bounded in-memory queues.
- **Dynamic batching:** `fg.Batch` groups rows by cost budget (`max_items`, `max_cost`), splits on OOM, and retries failed rows without discarding succeeded siblings.
- **Failures & retries:** Raising an exception retries the failed row (capped backoff) and records it in `fg.errors` without caching it. A job finishes `succeeded` (0 failed rows), `partial` (some rows failed, rest committed), or `failed` (every row of an op failed or fatal error).
- **Continuous jobs & loops:** `p.run(..., follow=True)` follows live upstream edits and feedback loops (`train_A(A, B)` ↔ `train_B(A, B)`).
- **Resume:** Streaming calls checkpoint read cursors and resume from the last valid yield on restart, rewinding automatically if an upstream edit invalidated prior reads.

## 3. Caching & Op Keys

- **Automatic op keys:** The client hashes the op's reached Python AST/bytecode, resolved constant arguments, and locked package versions (`uv.lock` / installed packages). Placement, batch size, concurrency, and unrelated code never enter an op key.
- **Per-cell cache (`cache:<op>`):** Stores keyed outputs alongside `__fg_key`, `__fg_index`, `_id`, and `_job`, indexed by size-tiered `__fg_key_idx` B-tree segments.
- **Fragment coverage:** Completed fragments are recorded in the catalog `coverage` table so unchanged reruns skip covered fragments with zero row reads.
- **Control:** `keep=[op]` retains previous cells across code changes; `refresh=[op]` recomputes; `job.pin()` protects a job's versions from GC; `fg gc` reclaims unpinned expired versions, dead cache entries, and unreferenced blobs.
- **Blobs:** Large binary/file outputs are content-addressed (BLAKE3), packed into `blobs.lance` / `.pack` objects via concurrent 16 MiB multipart uploads, and cached on disk within `FG_DISK_CACHE`.

## 4. SQL & System Tables

Every table and system table is queryable via `p.sql(...)` and `fg sql` (DataFusion), including time travel (`FOR VERSION AS OF <version | job | tag>`) and external Iceberg/Delta/Parquet snapshots.

System tables:
- `fg.tables`, `fg.ops`, `fg.recipes`, `fg.views`, `fg.jobs`, `fg.calls`, `fg.errors`, `fg.logs`, `fg.edges`, `fg.workers`, `fg.nodes`, `fg.projects`, `fg.versions`.

## 5. Placement, Workers & Deployment

- Workers are defined in code (`p.worker(name, env=..., cpu=..., gpu=..., memory=...)`) and run in `process`, `docker`, or `k3s` mode sharing a uv cache.
- Nodes advertise resources and labels; the coordinator places stages and leases fragment/row partitions across nodes with generation fencing and automatic rebalance on node loss.
- **Secrets:** `fg.secret("NAME")` values are stored sealed (`fg secret set`), resolved only on workers, and never hashed into op keys.

## 6. Auth & Multi-Tenant Clusters

- Tokens (`fg token create`) scope access to an organization (`org.project.table`).
- Cross-organization table reads require explicit sharing (`fg share P.T --to <org>`).
- Per-table or per-project stores (`fg store set`) allow data to live in a client's bucket while running through one coordinator.

## 7. CLI (`fg`)

`fg server`, `fg node`, `fg worker`, `fg sql`, `fg graph`, `fg wait`, `fg gc`, `fg token`, `fg store`, `fg share`, `fg secret`, `fg project`, `fg update`.

Visualization and interactive monitoring use `metrics-viewer` (over SQL and the Fieldgraph client) and `fg graph`.
