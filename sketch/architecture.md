# System Architecture — Binaries, Crates, Client/Server & Multi-Store

Independent greenfield architecture. Standard terminology only.

## 1. Deployable Artifacts (1 Binary + Thin Worker SDKs)

```text
ARTIFACT 1: Single Static Rust Binary (one binary for laptop, server, CI, and GPU pods)
├── <cmd>            CLI client: init, fmt, check, plan, run, branch, log, diff, sql, push, pull, pin, unpin,
│                                gc, status, top, wait, cancel, retry, errors, nodes, leases, doctor, cluster, secret, token, share, store
│                      ├─ local store (./.store) / direct R2  -> runs `coord` + `node` in-process (zero `server`)
│                      └─ remote server                       -> RPC over HTTPS/TLS
├── server           Multi-project control plane (one process):
│                      ├─ bare Git repo mirror per org/project (push-on-run code sync)
│                      ├─ project & multi-bucket store registry (R2, S3, GCS, local NVMe)
│                      ├─ `coord` engine (Plan, Run, lease scheduling, fencing, atomic ref CAS, SQL, break-even GC)
│                      ├─ auth, org tokens, scoped per-store credentials, encrypted secrets
│                      └─ embedded unified Web UI (static assets compiled into the binary)
├── node             Stateless compute node (workstation, GPU cloud pod, Docker, k3s, SSH box):
│                      └─ connects to server/coord, manages Python (`uv`) & Rust (build-once cached) worker pools,
│                         cgroups/OOM, memfd/CUDA IPC, NVMe TinyLFU cache, direct S3/R2/GCS uploads, optional FUSE
├── lsp              Editor Language Server (pure Rust over Vfs, zero Python/`rustc`/DataFusion execution)
└── ui               Standalone local Web UI for offline ./.store or direct S3/R2 bucket (same embedded UI)

COMPANION SDKs (installed inside user project lockfiles)
├── py/              Thin Python package (`uv` worker + minimal client + `Blob`/`Tensor` types)
└── rs-worker/       Thin Rust op SDK crate (Arrow `RecordBatch` in/out, `Blob` range reader, CUDA refs)
```

## 2. Client vs. Coordinator / Server Boundary

Rule: **Client** owns everything touching the local Git repo & terminal; **Coordinator / Server** owns everything touching stores, shared state, credentials, and compute fleets.

| Responsibility | Client (CLI) | Coordinator / Server |
| --- | --- | --- |
| Read local Git repo, resolve `@deps`, pack `tree_blob` | **Client** (`repo` via `GitVfs`) | **Server** (stores bare Git mirror + reads `TreeBlobVfs`) |
| Parse TOML/lockfiles/pipeline/SQL/Python/Rust, typecheck, hash ops → unified `OpNode` `GraphSpec` | **Client** (`lang` over `GitVfs`) | *(Web UI runs exact same `lang` via `CompilerHook` over `TreeBlobVfs`)* |
| **Authoritative `Plan`** (missing chunks, rows, reasons, `$`) | Displays report | **Coordinator** (`coord`) |
| **`Run`**, lease scheduling, fencing, retries, cancellation | Submits & watches | **Coordinator** (`coord`) → **`node`** |
| Atomic commit & `refs/*` CAS | — | **Coordinator** (`coord`) |
| Bucket credentials & short-lived scoped tokens | User token only *(except direct-R2 local mode)* | **Server** (mints scoped per-store tokens) |
| DataFusion SQL & cross-ref queries | Sends SQL, streams Arrow batches | **Coordinator / `sql`** |
| GC & `refs/pins/*` | Sends command / views dry-run | **Coordinator / `gc`** |
| **Local mode (`./.store` or direct-R2)** | Runs `coord` + `node` **in-process** (zero `server`) | — |

## 3. Workspace Crates (13 Vertically-Owned Crates + `py/`, `rs-worker/` & `ui/`)

Each domain owns its own types, pure logic, and I/O. Every requirement in `requirements.md` has exactly one owner crate.

```text
  LAYER 0 — Pure Contract (<1,000 lines; serde + blake3 ONLY; <0.5s)
  ┌───────────────────────────────────────────────────────────────────────────────────────────────┐
  │ 1. core   IDs, unified `OpNode` Graph IR (`Input|Sql|Union|Compute{shape,runtime}`),          │
  │           `OutputData`, Commit/Ref/Pin/Plan/ResolvedTable/Telemetry/Error,                    │
  │           Traits: `Vfs`, `ObjectStore`, `CompilerHook`, `WorkerCall`                          │
  └───────────────────────────────────────────────────────────────────────────────────────────────┘
                (every crate below depends on `core`)

  LAYER 1 — Four Independent Leaf Crates (ZERO deps on each other; each compiles & tests in ~1s)
  ┌───────────────────┐  ┌───────────────────┐  ┌───────────────────┐  ┌───────────────────┐
  │ 2. lang (~3k)     │  │ 3. repo (~800L)   │  │ 4. storage (~1.5k)│  │ 5. net (~1.5k)    │
  │ pure over &dyn Vfs│  │ 1:1 Git repo root │  │ Local, S3/R2, GCS │  │ wire/RPC frames   │
  │ TOML, lock, pipe  │  │ GitVfs (no ../)   │  │ HTTP/HF, InMemory │  │ memfd, Unix, TCP  │
  │ sqlparser, .py/.rs│  │ @deps, refs/runs  │  │ multipart, ETag   │  │ TLS, relay, IPC   │
  │ typecheck, op hash│  │ TreeBlobVfs, pack │  │ CAS, outage cap   │  │ credit fc, ka/to  │
  │ OpNode IR,fmt,LSP │  │ (no AST/parsing!) │  │                   │  │                   │
  └───────────────────┘  └───────────────────┘  └───────────────────┘  └───────────────────┘

  LAYER 2 — Five Standalone Engine Crates (each tests alone with in-memory fakes)
  ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
  │ 6. gc (~1.5k)   │ │ 7. store (~3k)  │ │ 8. sql (~2.5k)  │ │ 9. exec (~3.5k) │ │ 10. coord (~3k) │
  │ deps: storage   │ │ deps: storage   │ │ deps: store     │ │ deps: store, sql│ │ deps: store,    │
  │                 │ │                 │ │                 │ │                 │ │  sql, gc, net   │
  │ refs/ walk      │ │ 4-prefix layout │ │ DataFusion ctx  │ │ uniform OpNode  │ │ Plan & Run      │
  │ break-even $    │ │ Parquet/Blobs   │ │ SELECT/EXPLAIN  │ │ drivers: Input, │ │ leases, fencing │
  │ dry-run report  │ │ ext Parquet     │ │ json/map UDFs   │ │ Sql, Union,     │ │ owner lock, CAS │
  │ 2-step delete   │ │ resolve_*()     │ │ cross-ref SQL   │ │ Compute(shapes) │ │ keep/refresh    │
  │ (NO Arrow/SQL!) │ │ append/del/sync │ │ 13 sys tables   │ │ OOM/per-val idx │ │ preflight/stall │
  └─────────────────┘ └─────────────────┘ └─────────────────┘ └─────────────────┘ └─────────────────┘

  LAYER 3 — Host & Server Shells
  ┌───────────────────────────────────────────────┐  ┌───────────────────────────────────────────────┐
  │ 11. node (~2.2k)                              │  │ 12. server (~2.5k)                            │
  │ deps: exec, storage, net                      │  │ deps: coord, store, sql, net                  │
  │                                               │  │                                               │
  │ Python (uv) & Rust (build-once blob-cached)   │  │ Bare Git push-on-run mirrors, multi-bucket    │
  │ worker pools (LIFO warm, scaling), cgroups +  │  │ registry + egress regions, org auth/sharing,  │
  │ process-tree OOM, joint RAM & 80% throttle,   │  │ encrypted secrets, join tokens, SSH tunnels,  │
  │ memfd/CUDA IPC, NVMe TinyLFU + 256K range,    │  │ rolling upgrades, HTTP API + embedded `ui/`   │
  │ FUSE, node-owned TMPDIR reaper, host metrics  │  │ (runs `CompilerHook` over `TreeBlobVfs`)      │
  └───────────────────────────────────────────────┘  └───────────────────────────────────────────────┘

  LAYER 4 — Single Binary Assembly + Companion Packages
  ┌───────────────────────────────────────────────────────────────────────────────────────────────┐
  │ 13. cli (~1.5k)   deps: all Rust crates — produces the 1 static binary:                       │
  │                   • local / direct-R2 mode: runs `coord` + `node` in-process (no `server`)    │
  │                   • subcommands: check, plan, run, branch, log, diff, sql, push, pull, pin,   │
  │                     gc, status, top, wait, cancel, retry, errors, doctor, server, node, lsp,ui│
  └───────────────────────────────────────────────────────────────────────────────────────────────┘
  ┌─────────────────────────────┐  ┌─────────────────────────────┐  ┌─────────────────────────────┐
  │ py/ (`py-ext` + Python pkg) │  │ rs-worker/ (~500L SDK crate)│  │ ui/ (static embedded assets)│
  │ • Worker: Arrow C Stream,   │  │ • `#[op]` / `#[derive]`     │  │ • Git rail + time-travel    │
  │   islice/yield-from, FD tag │  │ • Arrow RecordBatch in/out  │  │ • Code | uniform OpNode DAG │
  │ • Client: Blob/Tensor, SDK  │  │ • Blob range + CUDA refs    │  │ • Millions-row Inspector    │
  └─────────────────────────────┘  └─────────────────────────────┘  └─────────────────────────────┘
```

### Detailed Responsibility Per Crate

1. **`core` (~800L, deps: `serde`, `blake3`):**
   - Owns: `Hash`, `CommitId`, `RunId`, unified `OpNode` / `OpKind` (`Input | Sql | Union | Compute { shape, runtime }`), `ComputeShape`, `Runtime` (`Python | Rust`), `OutputData` (`Chunks | Edges | Mask | ChunkAlias`), `TypeSpec`, `CommitManifest`, `RefEntry`, `PinEntry`, `ResolvedTable`, `PlanRequest`/`PlanReport`/`StageWork`, `TelemetrySnapshot`, `Error` (with user-safe error formatting), and traits (`Vfs`, `ObjectStore`, `CompilerHook`, `WorkerCall`).
   - Never owns: Arrow arrays, DataFusion, SQLite, tokio I/O, or wire framing.
2. **`lang` (~3k, deps: `core`, `sqlparser`, lightweight `.py`/`.rs` AST parsers):**
   - Owns: 100% pure compiler over `&dyn Vfs` — parses `project.toml`, lockfiles (`uv.lock`, `Cargo.lock`), pipeline files, SQL syntax & column refs (`sqlparser`), `.py` ASTs + PEP 723, and `.rs` ASTs (`syn`) in a single pass; resolves imports; infers Python & Rust record schemas; validates strict types, SQL DDL/DML bans, `temp`-in-SQL bans, cycles outside `loop`, and single-root `1->1` lineage; memoizes per-file AST summaries; computes deterministic transitive `op_hash`es; lowers directly to the unified `OpNode` `GraphSpec`; provides `fmt` and `lsp` (`hover`, `diagnostics`, `goto-def`, `inlay hints`).
   - Never owns: host filesystem, Git commands, network, DataFusion, or executing Python/`rustc`.
3. **`repo` (~800L, deps: `core`):**
   - Owns: 1:1 Git repository boundary (`GitVfs`, rejecting `../` and host paths), external `@alias` Git checkout resolution, dirty detached Git snapshots under `refs/runs/<run_id>`, historical `TreeBlobVfs` over stored commit bundles, and packing reached virtual files into content-addressed `tree_blob`s. Zero language or AST parsing.
4. **`storage` (~1.5k, deps: `core`):**
   - Owns: `ObjectStore` implementations (`Local`, `S3`/`R2`, `GCS`, `HTTP`/`HF`, `InMemory`), `<=32 MiB` single PUT / `16 MiB` concurrent multipart (`128 MiB` window floor), `If-Match`/`If-None-Match` conditional CAS, ETag verification, bounded retry & store outage deadline (~15s + 5s in-flight).
5. **`net` (~1.5k, deps: `core`, `arrow-ipc`, `tokio`, `rustls`):**
   - Owns: RPC & stream wire framing, in-process zero-copy carrier (with fault injection for tests), `memfd` shared-memory Arrow arenas + Unix sockets, TCP+TLS with loopback/remote keepalive & user timeouts, credit-based flow control, and ticket-authorized coordinator relay.
6. **`gc` (~1.5k, deps: `core`, `storage`):**
   - Owns: `refs/` reachability walk (`heads/`, `tags/`, `pins/`, `failed/`) + active-lease protection, `manual`/`ttl`/`break_even`/`budget` economic pricing (`recompute_$ / storage_$`), surgical cache drop, `--dry-run` reports, and 2-step `tombstones.json` CAS + lease-drain `DeleteObjects`. Zero Arrow/DataFusion/SQLite deps.
7. **`store` (~3k, deps: `core`, `storage`, `arrow`, `parquet`):**
   - Owns: 4-prefix object-store engine + 3 root JSONs (`store.json`, `lock.json`, `tombstones.json`, `refs/`, `commits/` with `keep_map`/`checkpoints`/`ops`, `data/{chunks,edges,masks,index,runs}/`, `blobs/{packs,objects}/`), plain Parquet chunk/edge reading & writing with heterogeneous schema widening/null-padding & non-monotonic `take` sorting, 32-byte blob descriptors & `<=32 MiB` pack writer, canonical tar directory blobs, external Parquet zero-copy (`s3://`, `https://`, `hf://`), unified `resolve_commit()` & `resolve_graph()` over `OpNode` DAGs, editable root `append`/`upsert`/`delete` (deletion bitmaps + delta chunks), content-addressed deduped `push`/`pull`, and optional disposable local SQLite read/index cache. Zero DataFusion deps.
8. **`sql` (~2.5k, deps: `core`, `store`, `datafusion`):**
   - Owns: shared pre-warmed DataFusion `SessionContext`, `SELECT`/`EXPLAIN` execution, positional/named literal param binding, `FOR VERSION AS OF` rewrite, `SELECT *` system-column hiding, `json ->`/`->>` & `map_concat` & `IN (subquery)` extensions, Parquet zone-map pushdown, cross-ref `"main".t JOIN "exp".t` registration, and all 13 read-only system tables.
9. **`exec` (~3.5k, deps: `core`, `store`, `sql`):**
   - Owns: uniform `OpNode` execution drivers (`Input`, `Sql` delegating to `sql` with zero-copy `WHERE` bitmask / small-right & partitioned joins / incremental `GROUP BY`, `Union` zero-copy `ChunkAlias`, and runtime-agnostic `Compute` shapes: `1->1` dynamic batching & OOM split/retry, `1->N` chunked generators & partial-parent prefix reconciliation, `N->1`/`N->M` bucketed checkpoints, `actor` bounded RPC queue, `loop`, `follow` ±1 Z-set streaming), adaptive 8,192-row Arrow reads, and cost-gated per-value cache probing (`>=500 µs` remote / `>=50 µs` local with 2-batch hysteresis). Talks to Python or Rust workers strictly via `WorkerCall` (zero OS/net/Python deps).
10. **`coord` (~3k, deps: `core`, `store`, `sql`, `gc`, `net`):**
    - Owns: authoritative `Plan` & `Run` worklists over uniform `OpNode` DAGs (via `store::resolve_graph`), heartbeat capability scheduling (data locality → warm worker → headroom) & autoscaler queue metrics, signed peer tickets, lease assignment & generation fencing, single-owner `lock.json` CAS + heartbeat, atomic `refs/*` CAS commits, branch-scoped `keep_map` union-find + `refresh` overlay routing, submission preflight (`<1s` secret/env check), cancellation broadcast, editable-table commit sequencing, live metrics & 60s stall detection, and background GC scheduling. Zero HTTP, Git-host, or UI deps.
11. **`node` (~2.2k, deps: `core`, `storage`, `net`, `exec`):**
    - Owns: compute host daemon, isolated worker subprocess pools for **Python** (`uv`, LIFO warm reuse) and **Rust** (build-once worker binaries keyed by `(crate_hash, cargo_lock_hash, target_triple)` cached in `blobs/objects/` + NVMe), live worker scale/drain, cgroup v1/v2 + process-tree OOM monitor, joint lease+worker memory budgeting & 80% RAM/disk throttling, `memfd`/CUDA IPC, local NVMe TinyLFU + 256 KiB blob range `BlockCache`, optional read-only FUSE, node-owned per-call `TMPDIR` reaper, and host telemetry sampling. Plugs real Python/Rust workers into `exec` via `WorkerCall`.
12. **`server` (~2.5k, deps: `core`, `store`, `sql`, `net`, `coord`):**
    - Owns: multi-project HTTP/RPC daemon wrapping `coord`, bare Git push-on-run mirrors, project & multi-bucket store registry (with region/egress metadata), org-scoped auth tokens / node policies / cross-org sharing / encrypted secrets, join-token minting, SSH node provisioning & rolling upgrades, and HTTP API serving embedded `ui/` assets (calling `CompilerHook` over `TreeBlobVfs`).
13. **`cli` (~1.5k, deps: all Rust crates):**
    - Owns: single static binary entrypoint, CLI argument parsing & `--json`/table/CSV/NDJSON formatting, `status`/`top` (2s refresh) & `doctor`, `wait` exit codes (`0/1/2/3`), local embedded mode (`coord` + `node` in-process, zero `server`), and `server`/`node`/`lsp`/`ui` subcommands.
14. **Companion Packages (`py/`, `rs-worker/` & `ui/`):**
    - **`py/`:** thin PyO3/FFI `py-ext` (~500L, zero static TLS) + Python worker (`itertools.islice`/`yield from`, unbounded thread pool, FD 1/2 log tagging, CUDA refs) + `Blob`/`Tensor` + minimal client SDK (`open`, `append`/`upsert`/`delete`, `plan`, `run`, `sql`).
    - **`rs-worker/`:** thin Rust op macro/SDK crate (~500L) exposing Arrow `RecordBatch` in/out, `Blob` range reader, and CUDA device refs over the exact same `memfd`/Unix worker protocol.
    - **`ui/`:** static HTML/CSS/JS unified Workbench compiled directly into `server` and `cli ui`.

### Decoupling Rules
- No horizontal `model` / `logic` / `embed` god crates: every domain owns its types, pure logic, and I/O.
- All 4 Layer-1 crates (`lang`, `repo`, `storage`, `net`) have zero dependencies on one another (`lang` consumes `&dyn Vfs`, implemented by `repo`'s `GitVfs` and `TreeBlobVfs`).
- `gc` depends only on `core` + `storage` (zero Arrow/DataFusion); `store` depends only on `core` + `storage` (zero DataFusion); `sql` isolates DataFusion cleanly.
- `exec` depends only on `core` + `store` + `sql` (via `WorkerCall`), keeping every execution state machine 100% testable without processes, Python, `rustc`, cgroups, or sockets.
- `server` stays decoupled from `lang`/`repo` via `CompilerHook` in `core` plugged in by `cli`.

### Standalone Testability Matrix
Every crate compiles and tests independently (`cargo test -p <crate>`) without pulling in unrelated subsystems:

| Crate | Test Harness / Fakes Used | What Tests Verify Standalone |
| --- | --- | --- |
| `core` | pure Rust unit tests | IDs, `OpNode` IR, canonical hashing, JSON schemas, error redaction |
| `lang` | `InMemoryVfs` | TOML/lockfiles, pipeline & SQL syntax (`sqlparser`), `.py`/`.rs` ASTs & op hashes, types, cycles, `OpNode` IR, LSP |
| `repo` | temp Git repo fixtures | 1:1 repo boundary (no `../`), `@deps`, `GitVfs`, `refs/runs`, `TreeBlobVfs`, bundle pack |
| `storage` | `InMemory` + local temp dir (+ mock HTTP) | multipart, ETag/CAS conflicts, retry & 15s+5s outage cap |
| `net` | loopback sockets + in-proc fault carrier | framing, `memfd`, TLS, credit flow control, relay, keepalive |
| `gc` | `InMemory` `ObjectStore` | `refs/` walk, pins, break-even `$`, 2-step `tombstones.json` CAS |
| `store` | `InMemory` `ObjectStore` | Parquet chunk/edge I/O, packs/tar blobs, `resolve_*()`, edits, `push`/`pull` |
| `sql` | `store` on `InMemory` | DataFusion SQL, params, JSON/map UDFs, cross-ref joins, 13 sys tables |
| `exec` | `store` + fake `WorkerCall` | `Sql`/`Union`/`1->1`/`1->N`/`N->M`/`actor`/`loop`/`follow`, OOM split, per-value cache |
| `coord` | `store` + `gc` + in-proc `net` | `Plan`/`Run`, scheduling, fencing, `lock.json`, `keep`/`refresh`, cancel |
| `node` | fake `coord` + Python/Rust stub workers | `uv` & Rust binary cache pools, cgroups/OOM, NVMe TinyLFU, range cache, `TMPDIR` |
| `server` | `coord` on `InMemory` + temp bare Git | push-on-run Git mirror, multi-bucket auth/secrets, HTTP API, UI routes |
| `cli` | end-to-end local/mock server | subcommands, `--json`, `wait` exit codes, embedded mode, `doctor` |

## 4. Execution & Multi-Store Topologies

All stores (local disk, scratch bucket, production bucket) share the exact same 4-prefix layout (`refs/`, `commits/`, `data/`, `blobs/`) plus 3 root JSON files (`store.json`, `lock.json`, `tombstones.json`).

```text
  MODE A: Offline Local Dev (zero server, zero cloud)
    CLI (in-process `coord` + `node`) <──► ./.store/ (or temp --scratch dir)

  MODE B: Local Training from Remote R2/S3 (ZERO server required)
    R2 `prod@main` (read-only direct S3 GET) ──► local NVMe LRU cache ──► local GPU worker
                                                                               │
                                                    checkpoints/metrics/commit ▼
                                                                           ./.store/ (read-write)

  MODE C: Multi-Project Server + Shared GPU Fleet (optional)
    Laptop CLI ──(push-on-run Git sync + RPC)──► Server (`coord` + Registry + UI)
                                                    │ (leases + scoped per-store tokens)
                                                    ▼
                                                 Nodes (direct S3/R2/NVMe data plane)
```

### How Modes Work (Zero Pipeline Changes Between Modes)
- **Mode selection:** `cli` picks the mode strictly from the target `[stores]` entry (`path` / `--scratch` → Mode A; local `path` or direct `s3://` with remote `[inputs]` → Mode B; `server = "https://..."` → Mode C). All three speak the same `coord` RPC interface.
- **Local socket sharing (Mode A/B):** the first CLI process opening a local store hosts `coord` + `node` in-process behind `<store>/host.sock`; concurrent `top`, `sql`, or `ui` terminals attach over that socket with zero lock contention.
- **Lock-free read-only remote inputs (Mode B):** reading `{ store = "prod", ref = "main" }` opens `prod` strictly read-only (never acquires `prod/lock.json`, 0 PUTs), caches chunks/256 KiB blocks in local NVMe TinyLFU keyed by `(store_uuid, object_hash)`, and can guard against remote GC with `pin prod@<commit>` (otherwise GC'd remote inputs fail loudly with `VersionGone`).
- **Direct cloud write without a server:** `run --store prod` (or `push <branch> --to prod`) acquires `prod/lock.json` via S3 `If-Match` CAS directly from the local `coord` when no server holds the lease.
- **Zero-bucket-key clients (Mode C):** laptops hold only a user org token for `server`; `server` mints short-lived scoped bucket tokens directly to `node`s while bulk bytes stay completely off `server`.

### Multi-Store Invariants
- **Strict self-containment:** a commit in a durable store (`prod`) must never hold raw references to chunks or blobs in a less-durable store (`scratch` or laptop `./.store`).
- **Per-store GC:** garbage collection runs independently per store with no cross-bucket distributed lock.
- **Explicit cross-store inputs:** reading from another store (`{ store = "prod", ref = "main", table = "clips" }`) opens it strictly read-only, pins the resolved remote commit ID in the local commit manifest, and streams chunks through the local NVMe LRU cache.
- **Deduped `push` / `pull`:** `push` transfers only missing content-addressed chunks/blobs/commits (or `--code-only` to run on cloud GPUs); `pull` fetches a commit or SQL slice (`--slice "LIMIT 100"`) for offline debugging.
- **Dirty local runs without polluting `main`:** uncommitted edits on local/scratch/experiment branches create detached Git commit objects under hidden `refs/runs/<run_id>` refs; `main` and tagged releases can enforce clean Git commits.
- **Cross-cloud egress warning:** `Plan` warns loudly when an input store and output store sit in different cloud providers or regions.

## 5. Unified `OpNode` IR & Resolution Pipeline (`SQL`, `Plan`, and `Run`)

Every operation in the graph — `Input`, `Sql`, `Union`, and `Compute` (Python or Rust) — compiles to **one uniform `OpNode`** with one identity formula (`output_hash(node) = BLAKE3(node.op_hash, sorted(input_output_hashes))`). Table blocks (`from ...; col = ...`) are syntax sugar grouping 1 row-producing `OpNode` plus 0..K aligned column `OpNode`s. Zero-copy optimizations (`Mask`, `ChunkAlias`) live purely in `OutputData` below the DAG, so **SQL**, **Plan**, **Run**, and **UI** share identical propagation and can never disagree:

```text
  1. `repo`            Provides `&dyn Vfs` (`GitVfs` locally, `TreeBlobVfs` for historical commits in UI)
         │
         ▼
  2. `lang`            Single pure pass over `&dyn Vfs` (0 disk/git/store/DataFusion/Python/`rustc` runs)
                       parses TOML + lockfiles + pipeline + SQL (`sqlparser`) + `.py`/`.rs` ASTs ONCE
                       ──► fully typed, hashed unified `OpNode` `GraphSpec`
         │
         ▼
  3. `store::resolve`  ONE unified resolver over `OpNode`s -> `BTreeMap<TableName, ResolvedTable>`
                       ├─ `resolve_commit(commit_id)`               (committed snapshot / branch ref)
                       └─ `resolve_graph(graph, base, keep, refresh)` (live GraphSpec vs base commit)
                               │
              ┌────────────────┼────────────────┬────────────────────┐
              ▼                ▼                ▼                    ▼
        SQL (`sql`)      Plan (`coord`)   Run (`coord`)     UI (`server`)
        registers        summarizes       grants ONLY       renders uniform
        `ready_edges`    `ready_edges`    `missing_chunks`  OpNode DAG &
        in DataFusion    vs missing + $   to `node`/`exec`  inline status
                                                │
                                                ▼
  4. `exec` (on `node`) Dispatches uniform `OpNode`:
                        • `Sql`     -> `sql` (DataFusion) -> `Mask` or `Chunks`
                        • `Union`   -> zero-copy `ChunkAlias` (0 bytes written)
                        • `Compute` -> optional per-value probe -> `WorkerCall` -> Python or Rust worker
                        Writes new `data/` & `blobs/` -> `coord` commits completed map to `commits/<id>.json`
```

```rust
pub struct OpNode {
    pub id: NodeId,
    pub kind: OpKind,           // Input | Sql | Union | Compute { shape, runtime }
    pub inputs: Vec<InputRef>,  // exact upstream table/column refs (column-level DAG)
    pub schema: Schema,
    pub op_hash: Hash,          // BLAKE3 of THIS op's canonical AST/SQL/spec + reached lockfile deps
    pub persist: PersistMode,   // Stored | Ephemeral (`temp`) | Auto
}

pub enum OpKind {
    Input(InputSpec),
    Sql(SqlSpec),
    Union(UnionSpec),
    Compute { shape: ComputeShape, runtime: Runtime }, // Runtime::Python | Runtime::Rust
}

pub enum OutputData { Chunks(Vec<ChunkRef>), Edges(EdgeMap), Mask(MaskRef), ChunkAlias(Vec<ChunkRef>) }

pub struct ResolvedTable {
    pub chunks: Vec<ChunkRef>,                   // data/chunks/<hash>.parquet + optional mask
    pub columns: BTreeMap<String, ResolvedCol>,  // col -> { output_hash, ready_edges, missing_chunks }
}

pub struct PlanRequest {
    pub graph: GraphSpec,
    pub targets: Vec<Target>,
    pub branch: Option<String>,
    pub keep: Vec<String>,
    pub refresh: Vec<RefreshSlice>,
}

pub struct PlanReport {
    pub base_ref: Option<String>,
    pub base_commit: Option<CommitId>,
    pub items: Vec<PlanItem>,
    pub totals: PlanTotals,
}

pub struct PlanItem {
    pub target: NodeName,
    pub op: Option<String>,
    pub output_hash: Hash,
    pub canonical_op_hash: Hash,
    pub state: NodePlanState,
    pub chunks_total: u32,
    pub chunks_cached: u32,
    pub rows_cached: u64,
    pub rows_to_scan: u64,         // upper bound; node may hit per-value cache inside chunks
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}

pub enum NodePlanState {
    Cached,
    New,
    Partial { reasons: Vec<StaleReason> },
    Stale { reasons: Vec<StaleReason> },
}

pub enum StaleReason {
    OpCodeChanged { prev_fn: Hash, new_fn: Hash },
    ArgsOrSqlChanged,
    UpstreamChanged { deps: Vec<NodeName> },
    NewInputChunks { count: u32 },
    RefreshSlice { sql: String },
    PriorFailures { failed_rows: u64 },
}

pub struct StageWork {
    pub output_hash: Hash,
    pub canonical_op_hash: Hash,
    pub mask_hash: Hash,
    pub missing_chunks: Vec<ChunkVersion>,
}
```

## 6. Scheduling, P2P Routing, SQL Strategy & Price-Based Economics

### Job Scheduling & Placement (`coord` + `node`)
- Each `node` heartbeats live capabilities (`region`, `labels`, `free_cpu`, `free_gpu`, `free_ram`, `free_disk`, `warm_ops`, `nvme_warm_chunks`, `peer_addr`).
- `coord` filters nodes by hard constraints (GPU/CPU/RAM, `[worker.*]` match rules, security policy, region) and ranks by: (1) **data locality** (warm NVMe chunks or upstream live producer), (2) **warm worker locality** (avoids cold model reload), and (3) **headroom** (below 80% RAM/disk, lowest queue depth).
- `coord` issues fenced `Grant`s (`lease_id`, `generation`, `StageWork`, signed peer tickets, scoped store token); an optional external autoscaler watches pending queue demand.
- `node` reads tightest ancestor cgroup v1/v2 limits + GPUs, auto-sizes workers (`io` = high async, `cpu` = per-core, `gpu` = per-GPU), reuses warm `uv` Python workers (LIFO), enforces process-tree/cgroup OOM limits, and dynamically scales/splits batches.

### P2P Data Routing & `net` Carrier Negotiation
Bulk data never traverses `coord`/`server` unless a firewall requires relay; `coord` issues signed short-lived peer tickets (`peer_addr`, `ca_pin`, `token`, `relay_fallback`), and `net` negotiates the fastest carrier automatically:

```text
  Same process (embedded local)      ──► in-memory pass-by-value        (0 copy)
  Same machine (node <-> worker)     ──► memfd shared-memory + Unix     (0 copy, peer mmaps RO)
                                         └─ GPU tensors: CUDA IPC u64   (0 host-RAM copy)
                                         └─ fallback: plain Unix socket
  Cross-machine (node <-> node,      ──► direct P2P TCP + TLS 1.3       (credit flow control;
                 client <-> node)        └─ parallel streams for bulk    loopback/remote keepalive)
                                         └─ NAT/firewall fallback: ticket-authorized relay via `server`
  Durable cold data (node <-> R2/S3) ──► direct HTTP/2 range GET/PUT    (via `storage`)
```

- `temp` intermediates, `follow` live streams, fused chains, and `actor` calls route P2P `node <-> node` (0 object-store PUTs); durable outputs write directly to S3/R2 (and may simultaneously stream P2P from producer NVMe to downstream consumers).

### Direct Upload Pipeline (`node` -> Object Storage)
Bulk bytes never pass through `coord`/`server`; `node` streams outputs directly to object storage with a scoped store token from `coord`, publishing metadata atomically last:

```text
  Python worker ──(Arrow C Stream / memfd)──► `exec` / `node`
                                                   │
      ┌────────────────────────────────────────────┼───────────────────────────────────────────┐
      ▼ (scalars, strings, <=64 KiB)               ▼ (64 KiB – 4 MiB blobs)                    ▼ (>4 MiB blobs / checkpoints)
  Parquet chunk buffer (~64-128 MiB)           Pack buffer (<=32 MiB/pack,                 Stream directly to:
  -> `data/edges/<col>/<chunk>.parquet`        bounded concurrent pack writers)            `blobs/objects/<blob_hash>`
     or `data/chunks/<chunk>.parquet`          -> `blobs/packs/<hex2>/<pack_id>.pack`      (skip PUT if hash exists)
      │                                            │                                           │
      └────────────────────────────────────────────┴───────────────────────────────────────────┘
                                                   │
                                      `storage` upload rules:
                                       • <=32 MiB : 1 single PUT
                                       • >32 MiB  : 16 MiB concurrent multipart (128 MiB window floor)
                                       • 80% RAM / upload-queue depth -> backpressure new worker calls
                                       • cancel -> abort in-flight multipart uploads immediately
                                       • outage cap -> ~15s retries + 5s in-flight, then fail fast
                                                   │
                                                   ▼ (small JSON receipt ONLY — 0 bulk bytes)
                                             `coord` (fenced lease check)
                                                   │
                                                   ▼ (only AFTER all data PUTs succeed)
                                      1. PUT `commits/<commit_id>.json` (immutable)
                                      2. CAS `refs/heads/<branch>.json` (`If-Match: <prev_etag>`)
```

- **Crash safety:** a killed `node` leaves at most unreferenced orphan files that `gc` reaps; a commit never points to a missing chunk or blob.
- **Client-side uploads (`push` / `append` / `run`):** `run` uploads only a deduped `tree_blob` (few KiB); `append` writes new `data/chunks/` + commits via `coord`; `push` compares local vs remote commit manifests and copies only missing content-addressed chunks and blobs directly to the target store.

### SQL & Format Strategy (Embed DataFusion, Plain Parquet)
- Embed `datafusion` in `sql` rather than reimplementing SQL; use plain `parquet` (bundled with DataFusion) in `store` rather than a custom columnar table format so every object-store file is natively readable by DuckDB, Polars, PyArrow, and Spark.
- Do not build a second SQL engine in `exec`: pipeline SQL views delegate evaluation to `sql` (DataFusion), adding only two incremental shortcuts—(1) zero-copy `SELECT`/`WHERE` bitmasks (`data/masks/*.parquet`) and (2) per-chunk incremental append reuse—before adding stateful Z-set incremental aggregates for live `follow` streams.

### Unified Price-Based Caching & Eviction Policy
One cost model (`break_even_days = recompute_usd / (output_gb * storage_usd_per_gb_day)`, fed by `[gc.pricing]` + `[op.*] cost_per_1k_rows`) governs all 4 economic decisions:
1. **Plan time (`coord`):** estimates `$` cost of stale stages before execution.
2. **Write time (`exec` on batch #1):** measures `worker_s` and `bytes/row`; warns (or auto-routes P2P ephemeral when `store = "auto"`) on huge, dirt-cheap single-consumer intermediates (`break_even < 24h`, e.g. decoded PCM).
3. **Index & NVMe tiering (`exec` + `node`):** enables per-value cross-source indexing only when steady-state compute cost exceeds remote probe cost (`>=500 µs/row` remote / `>=50 µs/row` local, 2-batch hysteresis); NVMe TinyLFU retains highest `(reuse × remote_fetch_cost)` chunks.
4. **GC time (`gc`):** outside hard `refs/` roots (`heads/`, `tags/`, `pins/`, recent `failed/`), evicts lowest `break_even_days` objects first until within `max_storage` or `min_break_even`.
