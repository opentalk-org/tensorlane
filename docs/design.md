# Fieldgraph Design

This document defines the required behavior, including requested changes that are not yet implemented. The [contract](contract/README.md) and [Python API stub](api/fieldgraph.pyi) describe the current API. Runtime structure is in [architecture.md](architecture.md); validation requirements are in [benchmarks.md](benchmarks.md).

## 1. Model

Fieldgraph is a streaming dataflow and ML pipeline framework with ordered, versioned Lance tables, Python and SQL operations, per-cell caching, and SQL over data and run history. The runtime is Rust; Python defines graphs, computes op identities, and executes user functions.

Users work with ordinary functions, dataclasses, and `pathlib.Path`. Storage and deployment do not require new user-facing data types. `_id` identifies a row; `_pos` orders it. `_job`, `_parent`, `_call`, `_cursor`, and `_source` record attribution and lineage where applicable.

| Shape | Meaning |
| --- | --- |
| 1→1 | Compute a column for each input row. |
| 1→N | Yield children for each parent row. |
| N→1 / N→M | Consume streams and return a value or yield rows. |
| Source | Yield rows without an input table. |
| Actor | Keep class state across recorded method calls. |

Views express SQL transformations. Multi-writer tables share a schema and retain writer lineage. Graphs compose nodes without mutating their input tables. Reference binding follows the same rules for direct arguments, nested containers, and `**kwargs`, subject to shape validation. The remaining read and result consistency rules are in [api-consistency.md](api-consistency.md).

## 2. Execution and recovery

`p.run` executes selected targets, required unnamed dependencies, graph groups, and feedback components. Unlisted stored producers are read as committed; they do not catch up automatically. Input versions and complete job history — including pruned `.tlane`, `.trun`, and `.tvar` snapshots of what actually executed (`fg.jobs.{tlane, trun, tvar}`) — are retained.

Every execution edge is bounded. A 1→N generator emits chunks while its parent call runs, with backpressure and durable chunk progress. Expanding a 40 GB archive must not buffer all children or lose all completed chunks on interruption. Child identity, ordering, completion, retry, and invalid output tails follow the [streaming requirements](contract/streaming.md#expansion-requirements).

`keep=`, sliced `refresh=`, and async `concurrency=` apply consistently to per-input-row operations, including 1→N. Batches split on OOM and retain successful siblings. Failures remain failures, not cached error values. Jobs publish incrementally; cancellation does not undo committed output or external side effects.

Failure, cancellation, job end, or a `no lease` response stops affected queued and in-flight work promptly. The coordinator broadcasts cancellation to nodes and workers; obsolete work cannot continue filling upload queues. The node owns per-call temporary directories and removes them after cancellation or worker death, independently of Python cleanup.

Before assigning leases, submission preflight checks that required secrets decrypt, required worker environments have healthy capacity or a clear warning, and each node's working directory exists and remains valid for the job. Secret failures must be reported before worker launch, with a target below one second.

## 3. Identity and cache reuse

Op keys combine reached code, relevant constants and initialization values, data actually read, and the resolved worker environment's lockfile. The submitter's unrelated installed packages must not change keys. Explicitly using the client environment as the worker environment still makes that resolved environment relevant.

Placement, profiles, worker count for independent per-row work, batching, concurrency, and storage location do not change results or keys. A streaming rank count can change computation semantics and is distinct from placement.

For 1→N, `keep=[op]` reuses all cached children of completed unchanged parents and runs new code for new parents. `refresh={op: slice}` selects parents and replaces their child outputs, including removal of obsolete children. Partial parents are not complete cache hits. See [cache requirements](contract/cache.md#per-parent-cache-requirements).

Both `p.sql(lane, query)` and `p.get(lane, ref)` resolve tables, root columns, and derived edges strictly from `.tlane`/`.trun` (`lane`). Blob decoding and result ordering can differ; freshness cannot. Retention protects active leases, pinned and tagged runs (`Pin`/`Unpin`/`Tag`), name-independent per-edge/per-group pins (`cache_pins` via `PinEdge`/`UnpinEdge`), and `external_pins`. Dollar-priced break-even GC (`CachePricing`: storage `$/GB-mo` vs. miss-only CPU/GPU/API recompute `$`, with budget and overdue modes) and surgical `CacheDrop` (with `dry_run`) reclaim heavy `edges/` and unreferenced `blobs/` while preserving lightweight run history (`fg.jobs.{tlane, trun, tvar}`, `fg.ops`, `fg.calls`, `tags`) indefinitely. Renaming any table or column is a `.tlane` edit with zero recomputation and zero data copy, and preserves `edge_hash` pins.

## 4. Files and storage

Blob values remain `pathlib.Path` compatible. Workers read requested byte ranges without downloading the whole file. Passing a file through unchanged preserves its content hash without downloading, hashing, or uploading again. Libraries requiring a real filename can materialize it once; optional read-only FUSE supports range reads through filenames and `mmap` where available. Unprivileged Docker and rented containers must work without FUSE.

The [storage contract](contract/storage.md#file-access-requirements) defines file operations and compatibility. The [architecture](architecture.md#5-storage-layout-and-tables) defines range transport, block caching, and pack layout. Buffer thresholds, packs, fragments, and multipart parts remain different sizes.

A store has one active coordinator, enforced by a renewable conditional-write lease. Catalog snapshots upload in the background and allow a fresh host to recover without manually copying SQLite or auth files. Lease renewal, snapshots, telemetry, and diagnostics stay off the commit path: no added sequential network request per commit and no ingest throughput regression. Recovery must cover the state needed to reopen the store, including access and job metadata, without publishing plaintext secret keys.

## 5. Local and cloud execution

Plain Python runs locally through `fg.project(...)`, with an embedded coordinator/node lifecycle. A store has one coordinator, which runs any number of jobs at once. The first process to open a local store hosts it; later processes on the machine connect to it over a local socket and share it. When the host process exits, its running jobs fail and the next opener becomes the host. The intended connection selection accepts `FG_CLUSTER` when no explicit cluster is supplied; explicit settings win. The current Python factory still uses its explicit `cluster` argument, as recorded in [definitions](contract/definitions.md).

Nodes run as processes, Docker containers, or k3s pods sharing a uv cache. A join token carries the server address, authentication, CA SPKI pin, and optional encrypted secret-key bootstrap. SSH-managed nodes install missing dependencies, keep tunnels alive and reconnect, write bulk data directly to object storage, and drain before removal. They hold no authoritative catalog state.

Nodes must run without writable user cgroups. When cgroup limits are readable, sizing uses fractional CPU quota and the tightest ancestor memory limits, including cgroup v1 and v2. Without enforcement privileges, process-tree monitoring still enforces worker memory; a kill is reported as `OutOfMemory` and follows the same split/retry path.

`fg.op(..., profile="io" | "cpu" | "gpu")` is an approved placement hint for ops; it travels in the IR as `Exec.profile`. Explicit `p.worker(...)` assignments always win. Nodes size implicit workers from their own available CPU, GPU, and memory after other placements; profile changes never enter op keys. Exact sizing rules are in [workers](contract/workers.md#resource-sizing-requirements). Requested per-run resource overrides and pool/count spellings require coordinated API implementation; they are not current callable signatures.

RSS above 80% of the memory budget, temporary-disk usage above 80%, or excessive blob-ingest queue depth limits new concurrency. Live scaling adds capacity or drains excess workers without killing calls already running. Idle workers stay attached to a job only on nodes where that job places them.

## 6. Observation and control

Users diagnose a stalled job from normal commands rather than inspecting `/proc`, SQLite, or temporary files. Coordinator/node metrics feed SQL and CLI views without blocking commits. Progress shows total known upstream rows from the start, separately from prefetched rows; unknown live totals are not fabricated. Successful, cached, pending, and failed work remain distinct.

Status includes rolling 5- and 15-minute throughput, measured ETA, error groups, worker activity, upload queue depth and wait times, commit rate and latency, last-commit age, effective CPU and throttling, memory, disk, cache, and network traffic. An active table without a commit for 60 seconds emits `STALL DETECTED`. The live display refreshes every two seconds; read commands support `--json`.

The [CLI reference](contract/cli.md) separates available commands from the required control surface: status/top, cancellation, selective retry, nodes/leases, diagnostics, cache cleanup, cluster management, and worker scaling. `Project.cancel(job)` is the requested Python counterpart to `fg cancel`; `Job.cancel()` remains the existing entry point. Monitoring does not introduce predefined training schemas.

## 6a. Versioned Commits, Named Refs & Sound Overlays

Every `fg run` (and `Project.run_lane(..., branch=...)`) records a commit behind a durable WAL-logged ref in `fg.refs`: succeeded runs advance `refs/heads/<branch>` (default `main`), failed/partial runs record `refs/failed/<job-id>` (preserving cached checkpoints without moving the branch head), and tagged/pinned runs record `refs/tags/<tag>`. Garbage collection walks only runs reachable from live refs, pins, and tags. `fg branch [-d <name>]` lists or deletes branch refs; `fg log [--branch <name>]` inspects commit history; `Project.plan_lane(..., branch=...)` and `fg plan --branch <name>` diff against a branch's HEAD. DataFusion SQL resolves ref-qualified schemas zero-copy over the shared object store (e.g. `FROM "main".corpus m JOIN "exp/v2".corpus e ON m._id = e._id`). Combining `keep=[op]` with a SQL-predicated `refresh` slice writes to a distinct overlay edge hash without poisoning `F_v1`'s cache or global `KeepMap`, pushing simple single-table predicates down to `fg-node` per fragment.

## 7. Access and delivery

Tokens scope access to organizations. Cross-organization reads require explicit sharing. Per-project and per-table stores can belong to users while computation shares a coordinator. Join/bootstrap and catalog recovery preserve these boundaries.

Delivery order is correctness and observation first: stop dead work, clean temporary data, and expose useful metrics. Next come partial blob reads, then coordinator leases/catalog recovery, then cloud setup, resource profiles, live scaling, selective retry, and cache cleanup. Each feature needs regression and integration coverage. Reusable, optional load benchmarks compare equivalent plain scripts and report hardware-based targets; they are not mandatory on every test run.
