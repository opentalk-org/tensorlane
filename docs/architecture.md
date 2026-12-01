# Fieldgraph Architecture

Fieldgraph separates graph definition, scheduling, execution, and durable publication. The [API contract](contract/README.md) describes current behavior. This document describes the runtime and the required changes from the [design](design.md); paragraphs marked “Required” are implementation requirements, not claims of availability. Sizes below are binary units: 1 MiB = 1,048,576 bytes.

## 1. Processes and responsibilities

```text
┌────────────────────┐   definitions, jobs, metadata   ┌─────────────────────┐
│ Python client      │ ◄────────────────────────────► │ Coordinator         │
│ lazy graph refs    │                                │ fg server           │
└─────────┬──────────┘                                │ catalog + scheduler │
          │                                          └──────────┬──────────┘
          │ SQL data, blobs, actor calls                        │ leases,
          │                                                     │ publications
          ▼                                                     ▼
┌────────────────────┐   FGP / Arrow batches          ┌─────────────────────┐
│ Node data endpoint │ ◄────────────────────────────► │ Node runtime        │
│ direct or relayed  │                                │ fg node             │
└────────────────────┘                                └──────┬──────┬───────┘
                                                            │      │
                                             worker calls   │      │ object I/O
                                                            ▼      ▼
                                                ┌──────────────┐ ┌──────────────┐
                                                │ Workers      │ │ Object store │
                                                │ Python / FGP │ │ Lance, blobs │
                                                └──────────────┘ └──────────────┘
```

The node data endpoint belongs to the node runtime; it is not a separate required process. The coordinator also accesses object storage for publication and maintenance. If a client cannot reach a node directly, a ticket-authorized coordinator relay forwards its data connection.

| Component | Responsibilities |
| --- | --- |
| Python client | Builds graph references, binds arguments, computes op identities, bundles project functions, submits jobs, and reads results. Literal uploads and append collect input records; `get` and SQL conversion helpers materialize results. |
| Coordinator | Plans selected work, resolves input versions, checks recipes/access, assigns leases, fences obsolete generations, sequences table commits, and records jobs/history in SQLite or Postgres. Maintains publication queues and dependency metadata; it does not execute user Python functions. |
| Node runtime | Executes stages, manages resource budgets and workers, probes caches, reads/writes Arrow data, transfers blobs, and publishes file/coverage/call records to the coordinator. |
| Worker | Executes Python functions, generators, classes, and actor methods. Returns values, yields, errors, and logs over FGP. Worker deployment uses processes, Docker, or k3s. |
| Object store | Holds Lance data files, manifests, indexes, blob packs, and durable call/error/log datasets. Supported locations include local directories and S3-compatible storage such as R2, plus GCS. |
| Catalog | Holds project/table definitions, recipes, jobs, version records, leases/history metadata, and access-related records. It is separate from the bulk Lance datasets. |

Without `cluster=`, the Python extension hosts a coordinator project and node runtime in the client process. The default local catalog is `_catalog.sqlite` beside a local store, or a project SQLite database in the cache directory for remote storage; `FG_CATALOG` can select another catalog. Cluster mode uses separate server/node processes and a native client connection. These deployment modes share graph and execution machinery, but process lifetime and failure boundaries differ.

Required cloud lifecycle: a join token carries the server URL, auth token, CA SPKI SHA-256 pin, and optional encrypted secret-key bootstrap. SSH management installs missing `fg`/`uv`, maintains tunnels with `ServerAliveInterval` and reconnect, and drains work before node removal. Bulk writes go directly from nodes to object storage. Embedded startup owns and reaps its local runtime; environment-based cluster selection must preserve explicit overrides.

## 2. Planning and data flow

Calling an op constructs references; `p.run` builds and submits a graph. Selection includes the requested targets and required unnamed dependencies, graph members, and feedback components. Unlisted stored producers remain stored inputs rather than automatically catching up. Planning records fixed input versions and identifies live inputs.

```text
┌──────────────────────────────┐
│ Stored fragments / live edge │
└──────────────┬───────────────┘
               ▼
┌──────────────────────────────┐
│ Coverage check + cache probe │
└─────────┬──────────────┬─────┘
          │ hit          │ miss
          ▼              ▼
┌────────────────┐  ┌──────────────────────┐
│ Reuse / replay │  │ Batch / worker call  │
│ stored output │  │ retry / OOM splitting│
└─────────┬──────┘  └──────────┬───────────┘
          └──────────┬────────┘
                     ▼
┌──────────────────────────────────────────┐
│ Ordered delivery where required          │
│ downstream edges + output/cache buffering│
└────────────────────┬─────────────────────┘
                     ▼
┌──────────────────────────────────────────┐
│ Write data files / blobs to object store │
│ Publish references and progress records  │
└────────────────────┬─────────────────────┘
                     ▼
┌──────────────────────────────────────────┐
│ Coordinator sequences commit + metadata  │
│ Acknowledgements and committed notices   │
└──────────────────────────────────────────┘
```

Per-row work, expansion, streaming calls, SQL views, and actors share stage infrastructure but have distinct input and completion rules. Row-local SQL can stream; operations requiring complete input are checked against live/follow/loop dependencies. Streaming calls record consumed positions and checkpoint yields, then hit, continue, rewind, or start again on rerun.

Edges carry batches, computed cells, deletions, and progress/end markers. Backpressure, memory budgets, and disk spill limit queued execution data. Stored-edge/live-log windows use a 64 MiB allowance with per-holder batch floors; this is distinct from commit and upload sizes. Reordering preserves required reader order while other work can execute concurrently.

Required expansion path: workers send bounded child batches while a parent is running. Publication records chunk progress independently of parent completion; retries reconcile child identities and tails instead of duplicating output. A parent becomes reusable as a complete cache entry only after completion. Cancellation, job termination, and `no lease` discard affected queues and interrupt in-flight work. Nodes reclaim per-call temporary directories even if Python never runs cleanup.

Required preflight: validate secrets, environment capacity, and pinned working directories before leasing. Progress obtains known upstream totals from metadata rather than equating the prefetch window with the total. Coordinator/node metrics are sampled off the publication path and serve diagnostics without additional sequential commit requests.

The default storage read batch is 8,192 rows. Adaptive indexed reads split requests into chunks of up to 8,192 rows with concurrency eight, bisecting further on Arrow offset overflow. These are read-path settings, not stored file sizes.

## 3. Publication, caching, and recovery

Nodes write immutable objects before publishing their references. The coordinator sequences updates per table, checks producer generations and dependencies, advances committed state, and acknowledges publication. Acknowledgement/retry machinery permits resends; an obsolete lease must not publish as the current producer.

Table data, per-cell cache entries, fragment coverage, and call records serve different purposes. Cached results avoid user-function execution; coverage can avoid reading unchanged fragments altogether. Computed columns carry cache/recipe identities so stale cells can be hidden without immediately deleting their stored bytes. Placement, transport, and batch packing do not enter per-cell identity; a streaming rank-group size does.

Jobs publish incrementally. Cancellation and failure can leave committed data; there is no whole-job transaction across every table. Streaming and actor recovery use recorded inputs, yields, and call logs rather than serializing Python stack frames. Replay can execute user functions again, so external side effects are not exactly-once transactions. Metadata operations spanning storage and catalog updates also do not provide universal rollback.

Required coordinator ownership uses `<store>/_coordinator.lock`, acquired by S3 conditional PUT (`If-None-Match: *` or `If-Match: <etag>`). It records `coordinator_id`, `host`, `pid`, `started_at`, `renewed_at`, and `ttl_s: 30`. An asynchronous heartbeat renews every 10 seconds without holding the commit lock. A second live owner is refused with the holder's identity; explicit forced takeover warns and fences the prior owner. Loss of ownership must stop publication. Clean SIGTERM releases the lease.

Required catalog recovery uses SQLite WAL and online backup in 64-page steps with 5–10 ms pauses, followed by zstd level 1–3 compression on a blocking thread. Snapshotting runs every 60 seconds or a configured commit count, plus clean shutdown. Uploads hold no SQLite write lock. Files go to `_catalog/snapshots/<seq>.sqlite.zst`; `_catalog/head.json` advances by conditional write tied to the active owner. A fresh host, or a host with an older local catalog, restores the latest complete snapshot and runs `PRAGMA quick_check` before opening it. Recovery also accounts for access/job metadata outside the SQLite file. A snapshot is not a claim of zero data loss after a crash; publication and catalog reconciliation must be validated.

Maintenance compacts closed fragments, merges column files, updates indexes, and collects expired versions/cache/blob data. Running readers, open fragments, and in-flight writes participate in retention protection. Default retention is seven days and the background GC interval is one hour; explicit targeted GC has separate eligibility rules. Pinning protects the job's retained history and required versions from ordinary retention.

## 4. Transport and memory

FGP uses in-process frames for local embedded execution, shared-memory Arrow arenas with Unix-socket handles on a machine, plain Unix sockets when shared memory is unavailable, and TCP/TLS between machines. Connection setup negotiates transport. The Python/native boundary uses the Arrow C stream interface; serialization, encoding, decoding, and explicit materialization elsewhere still allocate or copy data.

TCP keepalive and user timeouts distinguish loopback from remote links:

| Connection | Keepalive idle / interval / probes | TCP user timeout |
| --- | --- | --- |
| Loopback | 2 s / 2 s / 4 | 10 s |
| Remote | 10 s / 5 s / 4 | 30 s |

These settings detect dead connections; they do not guarantee detection of a stuck application whose kernel still answers probes.

Budgets constrain runtime queues and worker placement, but do not make every operation constant-memory. Literal uploads, SQL conversion helpers, CLI SQL formatting, and catalog-backed system-table scans can collect whole inputs/results. Actor clients allow 64 unanswered calls and use a separate 64 MiB retained-argument budget; one oversized call can proceed when nothing else is retained.

Required resource enforcement reads cgroup v1/v2 CPU quota, memory, usage, and throttling, taking the tightest ancestor limits. Missing user cgroup support logs one INFO message and does not prevent startup. The node watches worker process trees and enforces `memory=` even without cgroup write privileges; exceeded limits produce the ordinary OOM split/retry signal. New concurrency is constrained by memory, disk, and ingest pressure using the [worker sizing rules](contract/workers.md#resource-sizing-requirements).

## 5. Storage layout and tables

```text
<store_root>/
├── _fieldgraph.json
├── tables/<stable id>/
├── cache/<op>.lance/
├── blobs.lance/
├── blobs/<first-hex-digit>/<uuid>.pack
└── system/
    ├── calls.lance/
    ├── calls_recent.lance/
    ├── errors.lance/
    └── logs.lance/
```

The store marker identifies the store and layout contract (version 4). Data files use Lance format 2.2. Each table is one Lance dataset under its stable table id, so a rename changes only the catalog, and plain Lance opens it. A `.lance/` path, like a table's directory, is a dataset directory containing multiple objects, not one file. Dataset objects include data files, version manifests, index segments, and metadata. Job ids can identify tagged versions. Catalog files and runtime caches have their own locations and are not all part of this layout.

Data rows use `_id` for identity and `_pos` (a lexicographically ordered list of integers) for order. `_job`, `_parent`, `_call`, `_cursor`, and `_source` record write attribution and lineage where applicable. Computed-column data can live in separate files belonging to the same fragment. Internal `__fg_*` columns hold cache and recipe information. SQL projects user-facing columns and applies current-recipe visibility.

`blobs.lance` maps content hashes to pack names, byte offsets, and lengths. A pack contains blob bytes; individual blobs are addressed through the index. Batched uploads deduplicate known content. Compaction/GC can rewrite partially live packs and remove unreferenced objects.

Required range reads add a worker-link `read_blob_range(hash, offset, len)` request over Unix/TCP. The node serves cached bytes or coalesces pack ranges through the object store and `BlockCache`. A private Path subclass carries hash, size, and link; binary open wraps a seekable `RawIOBase` in `BufferedReader` with 256 KiB read-ahead. Small files fit in one request without a temporary file. Cached repeated reads target sub-millisecond latency, subject to benchmark validation. Optional read-only FUSE exposes `<fuse_dir>/<hash>` using the same range/cache path and falls back to the Path wrapper when unavailable. Neither route changes the stored blob format.

Catalog/fleet SQL tables expose definitions, jobs, recipes, versions, workers, projects, nodes, and graph edges. Calls, errors, and logs use persisted system datasets; recent calls are combined with historical call records for querying. Views appear in `fg.tables`; there is no separate `fg.views` table. See [system tables](contract/system-tables.md) for schemas.

## 6. R2 object sizes and uploads

R2 objects do not have one uniform size. A buffer threshold, a Lance fragment target, a blob pack, and a multipart part describe different things.

| Object or setting | Size behavior |
| --- | --- |
| New stage base-data files | Flush after buffered Arrow data reaches 64 MiB, reaches the row target, or is closed by time/completion. One batch can overshoot the byte threshold. Encoding changes the final object size. |
| Initial row targets | Ordinary finite stages use 65,536 rows; source/follow stages use 2,097,152 rows. Byte/time limits can close them earlier. |
| Compacted table fragments | Target 2,097,152 rows, rising to 4,194,304 when full-fragment manifest entries exceed 200,000 bytes. An estimated 256 MiB byte cap reduces rows per fragment. This is not a strict per-object size guarantee. |
| Grouped small-blob packs | Batched file uploads group blobs individually at most 4 MiB into packs at most 32 MiB. Final groups and deduplication can produce smaller packs. |
| Larger file blobs | Files over 4 MiB are uploaded individually, with one pack approximately the file's size; packs can therefore exceed 32 MiB by a large amount. |
| Computed-column/cache files | Size depends on row count, represented columns/values, encoding, and flush/merge behavior; the base-data threshold is not a universal file limit. |
| Manifests, indexes, metadata | Variable sizes independent of the base-data and blob-pack thresholds. |

A fragment can have multiple column files; a 256 MiB fragment estimate is not equivalent to a 256 MiB limit on every file. Compaction can leave remainder fragments and preserve several fragments for parallelism. Small tables and time-triggered flushes can produce much smaller objects.

For object uploads, payloads at most 32 MiB use one PUT. Larger payloads use concurrent multipart uploads when the store supports them, with 16 MiB parts and a possibly smaller last part. Without multipart support, the whole-object path is used. Multipart completion creates one final object; the parts are not separate dataset files.

The upload byte window has a **128 MiB floor** (eight 16 MiB parts). It is a flow-control floor, not a maximum object size or a hard total-memory limit. Batched blob uploads allow up to 16 pack tasks per blob manager and four concurrently active multi-pack batches. Sixteen 32 MiB pack buffers account for up to 512 MiB of pack payload, excluding other runtime allocations.

The default commit interval is 10 seconds, adjustable with `FG_COMMIT_INTERVAL_MS`; embedded test mode defaults to 200 ms unless overridden. Base-file time flushing can extend the interval to account for observed write latency. Neither the interval nor the 64 MiB buffer threshold promises an exact R2 object size.

## 7. Workspace and dependencies

The crate and module layout, with line budgets, is in [core-model.md](core-model.md#7-line-budget-non-test-lines-400-per-file). The workspace is rooted at the repository root.
