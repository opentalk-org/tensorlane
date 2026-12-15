# System Architecture — Binaries, Crates, Client/Server & Multi-Store

Independent greenfield architecture. Standard terminology only. Concrete numeric thresholds live in `requirements.md`.

## 1. Deployable Artifacts (1 Binary + Thin Worker SDKs)

```text
ARTIFACT 1: Single Static Rust Binary (one binary for laptop, server, CI, and GPU pods)
├── <cmd>            CLI client: init, fmt, check, plan, run, branch, log, diff, sql, push, pull, pin, unpin,
│                                gc, status, top, wait, cancel, retry, errors, nodes, leases, doctor,
│                                cluster, secret, token, share, store
│                      ├─ local store (./.store) / direct R2  -> detached local host (`coord` + `node`, zero `server`)
│                      └─ remote server                       -> RPC over HTTPS/TLS
├── server           Multi-project control plane (one process):
│                      ├─ bare Git repo mirror per org/project (push-on-run code sync)
│                      ├─ project & multi-bucket store registry (R2, S3, GCS, local NVMe)
│                      ├─ `coord` engine (Plan, Run, lease scheduling, fencing, atomic ref CAS, SQL, break-even GC)
│                      ├─ auth, org tokens, scoped per-store credentials, encrypted `control/` recovery state
│                      └─ embedded unified Web UI (static assets compiled into the binary)
├── node             Stateless compute node (workstation, GPU cloud pod, Docker, k3s, SSH box):
│                      └─ connects to server/coord, manages Python (`uv`) & Rust (`cache/builds/`) worker pools,
│                         cgroups/OOM, memfd/CUDA IPC, NVMe TinyLFU cache, direct S3/R2/GCS uploads, optional FUSE
├── lsp              Editor Language Server (pure Rust over Vfs, zero Python/`rustc` execution)
└── ui               Standalone local Web UI for offline ./.store or direct S3/R2 bucket (same embedded UI)

COMPANION SDKs (installed inside user project lockfiles)
├── py/              Thin Python package (`uv` worker + minimal client + `Blob`/`Tensor` types)
└── rs-worker/       Thin Rust op SDK crate (Arrow `RecordBatch` in/out, `Blob` range reader, CUDA refs)
```

## 2. Client vs. Coordinator / Server Boundary

Rule: **Client** owns everything touching the local Git repo & terminal; **Coordinator / Server** owns everything touching stores, shared state, credentials, and compute fleets.

| Responsibility | Client (CLI) | Coordinator / Server |
| --- | --- | --- |
| Read local Git repo, resolve `@deps`, pack `tree_blob` | **Client** (`repo` via `GitVfs`) | **Server** (`repo` bare Git mirror + `store::TreeBlobVfs`) |
| Parse `project.toml`/lockfiles/pipeline/SQL/Python/Rust → Stage 1 `DesiredGraph` | **Client** (`lang` over `GitVfs`) | *(Server/UI runs exact same `lang` via `CompilerHook` over `TreeBlobVfs`)* |
| **Stage 2 Pure `ExecutionPlan`** (`plan_hash`, `WorkVolume`, reasons, `$`) | Displays report | **Coordinator** probes store → pure `plan::derive_keys` + `finalize_plan` |
| **Stage 3 Side-Effecting `Run`** (executes `ExecutionPlan.stages`, leases, fencing) | Submits & watches (`--plan <hash>`) | **Coordinator** (`coord`) → **`node`** |
| Atomic commit & `refs/*` CAS | — | **Coordinator** (`coord`) |
| Bucket credentials & short-lived scoped tokens (auto-renewed) | User token only *(except direct-R2 local mode)* | **Server** (mints scoped per-store tokens) |
| DataFusion SQL & cross-ref queries | Sends SQL, streams Arrow batches | **Coordinator / `sql`** |
| GC & `refs/pins/*` | Sends command / views dry-run | **Coordinator / `gc`** |
| **Local mode (`./.store` or direct-R2)** | Detached local host (`coord` + `node`, zero `server`) | — |

## 3. Workspace Crates (14 Vertically-Owned Crates + `py/`, `rs-worker/` & `ui/`)

Each domain owns its own types and cleanly separates **pure Sans-I/O logic** from **side effects**. Every requirement in `requirements.md` has exactly one owner crate.

```text
  LAYER 0 — Pure Contract (<1,000 lines; serde + blake3 ONLY; <0.5s)
  ┌───────────────────────────────────────────────────────────────────────────────────────────────┐
  │ 1. core   IDs, Stage-1 `DesiredGraph` (`OpNode`: Input|Sql|Union|Compute|Loop, `ActorSpec`),  │
  │           Stage-2 `ExecutionPlan` (`plan_hash`, `ResolvedGraph`, `StageWork`, `WorkVolume`),  │
  │           `UnitKey`/`ArtifactId`, Commit/Ref/Pin/Telemetry/Error,                             │
  │           Traits: `Vfs`, `ObjectStore`, `CompilerHook`, `WorkerCall`                          │
  └───────────────────────────────────────────────────────────────────────────────────────────────┘
                (every crate below depends on `core`)

  LAYER 1 — Five Independent Leaf Crates (ZERO deps on each other; each compiles & tests in ~1s)
  ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌───────────────┐
  │ 2. lang (~3k)   │ │ 3. plan (~1k)   │ │ 4. repo (~800L) │ │5. storage(~1.5k)│ │ 6. net (~1.5k)│
  │ [PURE, 0 I/O]   │ │ [PURE, 0 I/O]   │ │ [I/O leaf]      │ │ [I/O leaf]      │ │ [I/O leaf]    │
  │ Stage 1: code-> │ │ Stage 2: 2-step │ │ 1:1 Git repo    │ │ Local, S3/R2,   │ │ wire/RPC,     │
  │ `DesiredGraph`  │ │ `derive_keys` + │ │ GitVfs (no ../) │ │ GCS, HTTP/HF,   │ │ memfd, Unix,  │
  │ TOML,lock,pipe, │ │ `finalize_plan` │ │ @deps checkouts │ │ InMemory, CAS,  │ │ TCP+TLS, IPC, │
  │ sqlparser,.py/rs│ │ resolve_commit, │ │ bare Git mirror │ │ multipart, ETag │ │ relay, credit │
  │ typecheck,LSP   │ │ keep/refresh,$  │ │ tree_blob pack  │ │ S3 Date, outage │ │ fc, ka/to     │
  └─────────────────┘ └─────────────────┘ └─────────────────┘ └─────────────────┘ └───────────────┘

  LAYER 2 — Five Standalone Engine Crates (pure state machines + side-effecting I/O shells)
  ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌───────────────┐
  │ 7. gc (~1.5k)   │ │ 8. store (~2.5k)│ │ 9. sql (~2.5k)  │ │10. exec (~3.5k) │ │11. coord(~2.8)│
  │ deps: storage   │ │ deps: storage   │ │ deps: store,plan│ │ deps: store, sql│ │ deps: plan,   │
  │                 │ │  (opt: sqlite)  │ │                 │ │                 │ │  store,sql,gc,│
  │ pure: plan_gc() │ │ Parquet/Blobs   │ │ DataFusion ctx  │ │ pure: shape SM  │ │  net          │
  │ io: apply_gc()  │ │ Artifact->S3 map│ │ logical-type chk│ │  OOM/retry/idx  │ │ pure:sched SM │
  │ JSON-only walk  │ │ TreeBlobVfs     │ │ json/map UDFs   │ │ io: Input, Sql, │ │ io: Stage 3   │
  │ 2-barrier fence │ │ commits, edits  │ │ cross-ref SQL   │ │  Union, Compute,│ │  Run, CAS,    │
  │ (NO Arrow/SQL!) │ │ push/pull,cache │ │ 13 sys tables   │ │  Loop via Call  │ │  single-build │
  └─────────────────┘ └─────────────────┘ └─────────────────┘ └─────────────────┘ └───────────────┘

  LAYER 3 — Host & Server Shells
  ┌─────────────────────────────────────────────┐   ┌─────────────────────────────────────────────┐
  │ 12. node (~2.2k)                            │   │ 13. server (~2.5k)                          │
  │ deps: exec, store, storage, net             │   │ deps: coord, plan, repo, store, sql, net    │
  │                                             │   │                                             │
  │ Python (uv) & Rust (`cache/builds/`) pools  │   │ Bare Git push-on-run mirrors (`repo`),      │
  │ (LIFO warm, scale/drain), cgroups/proc-tree │   │ multi-bucket registry + egress, org auth,   │
  │ OOM, joint RAM & 80% throttle, memfd/CUDA,  │   │ encrypted `control/` recovery, token mint + │
  │ NVMe TinyLFU + 256K range, FUSE, TMPDIR     │   │ renewal, SSH/upgrades, HTTP API + `ui/`     │
  │ reaper, host metrics, temp NVMe spooling    │   │ (`CompilerHook` over `store::TreeBlobVfs`)  │
  └─────────────────────────────────────────────┘   └─────────────────────────────────────────────┘

  LAYER 4 — Single Binary Assembly + Companion Packages
  ┌───────────────────────────────────────────────────────────────────────────────────────────────┐
  │ 14. cli (~1.5k)   deps: all Rust crates — produces the 1 static binary:                       │
  │                   • local / direct-R2 mode: detached local host (`coord` + `node`, 0 `server`)│
  │                   • 32 subcommands: init, fmt, check, plan, run, branch, log, diff, sql,      │
  │                     push, pull, pin, unpin, gc, status, top, wait, cancel, retry, errors,     │
  │                     nodes, leases, doctor, cluster, secret, token, share, store,              │
  │                     server, node, lsp, ui                                                     │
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
   - Owns: `Hash`, `CommitId`, `RunId`, Stage-1 `DesiredGraph` (`OpNode` / `OpKind`: `Input | Sql | Union | Compute { shape, runtime } | Loop { body }`, `ActorSpec`, `ComputeShape`, `Runtime`), Stage-2 `ExecutionPlan` (`plan_hash`, `ResolvedGraph`/`ResolvedNode`/`ResolvedTable`, `StageWork`, `WorkKind`, `WorkVolume`, `MaskSpec`, `RowFilter`, `PlanRequest`/`PlanReport`), opaque logical handles (`UnitKey`, `ArtifactId`, `ResolvedUnits` — zero S3 paths or physical packing details), `TypeSpec`, `CommitManifest`, `RefEntry`, `PinEntry`, `TelemetrySnapshot`, `Error`, and traits (`Vfs`, `ObjectStore`, `CompilerHook`, `WorkerCall`).
   - Never owns: Arrow arrays, DataFusion, SQLite, tokio I/O, or wire framing.
2. **`lang` (~3k, deps: `core`, `sqlparser`, lightweight `.py`/`.rs` AST parsers — PURE, 0 I/O):**
   - Owns: **Stage 1** compiler over `&dyn Vfs` — parses `project.toml`, lockfiles (`uv.lock`, `Cargo.lock`), pipeline files, SQL syntax & alpha-renamed column refs (`sqlparser`), `.py` ASTs + PEP 723, and `.rs` nominal structs (`syn`) in one pass; resolves imports; validates strict types, SQL DDL/DML bans, `temp`-in-SQL bans, cycles outside `loop`, and `1->1` row-domain matching; computes deterministic `op_hash`es (folding full reached Rust crate source + `Cargo.toml` + `build.rs` + `Cargo.lock`); lowers directly to `DesiredGraph`; provides `fmt` and `lsp`.
   - Never owns: host filesystem, Git, network, store state, DataFusion, or executing Python/`rustc`.
3. **`plan` (~1k, deps: `core` ONLY — PURE Sans-I/O, 0 async, 0 clocks):**
   - Owns: **Stage 2** pure 2-step planner & resolver — `resolve_commit(manifest) -> ResolvedGraph`, `derive_keys(req, base_manifest) -> (DerivedKeys, ProbeSpec)`, and `finalize_plan(derived, probe_result, input_snapshots, pricing) -> ExecutionPlan`. Computes target closure, branch-scoped `keep_map` union-find, `refresh` overlays, chunk-independent `lineage_hash` + chunk-dependent `snapshot_hash`, schema widening reconciliation, `WorkVolume::{Exact, Dynamic}`, `$` estimates, and `plan_hash` CAS fingerprint. Zero I/O, zero `storage`, zero Arrow/DataFusion.
4. **`repo` (~800L, deps: `core` — I/O leaf):**
   - Owns: 1:1 Git repository boundary (`GitVfs`, rejecting `../` and host paths), external `@alias` Git checkout resolution, bare Git push-on-run mirror operations (used by `server`), and packing reached virtual files (including full reached Rust crate trees) into `tree_blob` archives. Zero language or AST parsing.
5. **`storage` (~1.5k, deps: `core` — I/O leaf):**
   - Owns: `ObjectStore` implementations (`Local`, `S3`/`R2`, `GCS`, `HTTP`/`HF`, `InMemory`), single-PUT / concurrent multipart uploads, `If-Match`/`If-None-Match` conditional CAS, ETag & S3 `Date`/`Last-Modified` inspection, bounded retry & store outage deadline.
6. **`net` (~1.5k, deps: `core`, `arrow-ipc`, `tokio`, `rustls` — I/O leaf):**
   - Owns: RPC & stream wire framing, in-process zero-copy carrier (with fault injection for tests), `memfd` shared-memory Arrow arenas + Unix sockets, TCP+TLS with loopback/remote keepalive & user timeouts, credit-based flow control, and ticket-authorized coordinator relay.
7. **`gc` (~1.5k, deps: `core`, `storage`):**
   - Owns: **pure** `plan_gc(live_graph: LiveObjectGraph, active_leases, pricing, now) -> GcPlan` (walks protected `refs/` + commit-inlined `blob_refs` + `break_even_days` eviction + surgical drop + `--dry-run`, never hardcoded to physical packing layouts) separated from **side-effecting** `apply_gc(storage, GcPlan)` (chunked `gc/tombstones/<epoch>.json` + 2-barrier lease drain + orphan grace window + `DeleteObjects`), plus independent TTL/LRU eviction for `cache/`. Zero Arrow/DataFusion/SQLite deps.
8. **`store` (~2.5k, deps: `core`, `storage`, `arrow`, `parquet`, optional `sqlite` feature):**
   - Owns: the **physical storage firewall** — privately maps opaque `ArtifactId`/`UnitKey` handles to physical object-store layout (`store.json`, `tombstones.json`, `leases/`, `refs/`, `commits/` with inline `blob_refs` + overflow JSON blob if >10,000 standalone blobs, `data/{chunks,edges,masks,runs}/`, `blobs/{packs,objects}/`, `gc/{lock.json,tombstones/}`, `cache/{builds,index}/`, plus any future co-packing or inline small-output optimizations without touching `lang`/`plan`/`coord`). Also owns `TreeBlobVfs`, plain Parquet I/O (heterogeneous schema widening, non-monotonic `take` sorting), 48-byte blob descriptors & packs, canonical tar directory blobs, external Parquet/JSONL zero-copy, editable root `append`/`upsert`/`delete`, deduped `push`/`pull`, and optional disposable SQLite read cache. Zero planning logic, zero DataFusion deps.
9. **`sql` (~2.5k, deps: `core`, `store`, `plan`, `datafusion`):**
   - Owns: shared pre-warmed DataFusion `SessionContext` registering `ResolvedGraph.tables`, zero-I/O `validate_logical_plan` for complex SQL expression return-type checks over empty schemas, `SELECT`/`EXPLAIN` execution, param binding, `FOR VERSION AS OF` rewrite, `SELECT *` system-column hiding, `json ->`/`->>` & `map_concat` & `IN (subquery)` extensions, Parquet zone-map pushdown, cross-ref `"main".t JOIN "exp".t`, and all 13 read-only system tables (`jobs`, `refs`, `pins`, `ops`, `calls`, `errors`, `logs`, `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`).
10. **`exec` (~3.5k, deps: `core`, `store`, `sql`):**
    - Owns: **pure** compute-shape state machines (dynamic batching, OOM split/retry backoff, `1->N` prefix reconciliation & invalid-tail rejection, `N->M` bucket checkpointing, `actor` queue bounds, `loop` iteration control, `follow` ±1 Z-set step, per-value cache hysteresis) cleanly separated from the **side-effecting** `OpNode` shell (`Input`, `Sql` -> `sql`, `Union` -> `ChunkAlias`, `Compute` / `Loop` -> `WorkerCall` + `store` I/O, adaptive Arrow reads). Zero OS/net/Python/`rustc` deps.
11. **`coord` (~2.8k, deps: `core`, `plan`, `store`, `sql`, `gc`, `net`):**
    - Owns: **Stage 3** side-effecting orchestrator (never duplicates planning!) — loads manifests, runs pure 2-step `plan::derive_keys` → batched existence/eviction/failed-progress probe → `plan::finalize_plan`, serves `Plan` RPC from `ExecutionPlan.report`, and on `Run` registers a renewable `leases/<coord_id>.json` heartbeat (S3 `Date` + monotonic TTL guard) + verifies optional `expected_plan_hash` (`PlanStale` on drift) then executes `ExecutionPlan.stages` directly (streaming `WorkVolume::Dynamic` downstream nodes chunk-by-chunk as upstream commits). Splits **pure** `select_node(stage, heartbeats)` ranking from side-effecting lease grants, single-flight Rust build leases, fencing, handshake peer tickets, preflight, cancellation (`<2s`), atomic per-branch `refs/*` CAS commits, live `runs/` tailing, 60s stall detection, and exclusive `gc/lock.json` GC scheduling. Zero HTTP, Git-host, or UI deps.
12. **`node` (~2.2k, deps: `core`, `store`, `storage`, `net`, `exec`):**
    - Owns: compute host daemon, isolated worker subprocess pools for **Python** (`uv`, LIFO warm reuse) and **Rust** (`cache/builds/<build_key>` + NVMe), live worker scale/drain, cgroup v1/v2 + process-tree OOM monitor, joint lease+worker RAM budgeting & 80% throttle, `memfd`/CUDA IPC, local NVMe TinyLFU + 256 KiB blob range `BlockCache`, bounded NVMe spooling for `temp` P2P streams, optional read-only FUSE (`mmap`), node-owned `TMPDIR` reaper, and host telemetry. Plugs real Python/Rust workers into `exec` via `WorkerCall`.
13. **`server` (~2.5k, deps: `core`, `plan`, `repo`, `store`, `sql`, `net`, `coord`):**
    - Owns: multi-project HTTP/RPC daemon wrapping `coord`, bare Git push-on-run mirrors (`repo`), project & multi-bucket store registry (with region/egress metadata), encrypted `control/` persistence & fresh-host recovery (org tokens, node policies, cross-org shares, key-wrapped secrets), scoped token minting + background renewal, Mode C 3-step `push` orchestration, join-token minting, SSH node provisioning & rolling upgrades, and HTTP API serving embedded `ui/` assets (calling `CompilerHook` over `store::TreeBlobVfs`).
14. **`cli` (~1.5k, deps: all Rust crates):**
    - Owns: single static binary entrypoint, CLI parsing & `--json`/table/CSV/NDJSON formatting, `status`/`top` & `doctor`, `wait` exit codes (`0/1/2/3`), detached idle-timeout local host launcher (`coord` + `node`, zero `server`), and `server`/`node`/`lsp`/`ui` subcommands.
15. **Companion Packages (`py/`, `rs-worker/` & `ui/`):**
    - **`py/`:** thin PyO3/FFI `py-ext` (~500L, zero static TLS) + Python worker (`itertools.islice`/`yield from`, unbounded thread pool, FD 1/2 log tagging, CUDA refs) + `Blob`/`Tensor` + minimal client SDK (`open`, `append`/`upsert`/`delete`, `plan`, `run`, `sql`, `status`, `wait`, `cancel`).
    - **`rs-worker/`:** thin Rust op macro/SDK crate (~500L) exposing Arrow `RecordBatch` in/out, `Blob` range reader, and CUDA device refs over the exact same `memfd`/Unix worker protocol.
    - **`ui/`:** static HTML/CSS/JS unified Workbench compiled directly into `server` and `cli ui`.

### Decoupling, Sans-I/O & Optimization Firewall Rules
- **The Optimization Firewall:** any optimization for S3 PUT/GET count, RTT, compression, co-packing small chunks/edges, inlining tiny `<4 KiB` outputs, local NVMe/SQLite caching, per-value index LSM compaction, or wire transport (multi-stream TCP/QUIC/RDMA) MUST live strictly inside `storage`, `store`, `net`, or `node` — never requiring a change to `lang`, `plan`, or `coord`. `plan` and `coord` speak only opaque `UnitKey`/`ArtifactId` handles, and `gc::plan_gc` consumes an abstract `LiveObjectGraph` built from commits.
- **Separate side effects from logic everywhere:** pure decision logic (`lang`, `plan`, `gc::plan_gc`, `coord::select_node`, `exec` state machines) takes plain values and returns plans/decisions with zero I/O, async, or wall clocks; thin imperative shells perform reads, RPCs, uploads, and CAS writes.
- **No horizontal god crates:** every domain owns its types, pure logic, and I/O shell.
- All 5 Layer-1 crates (`lang`, `plan`, `repo`, `storage`, `net`) have zero dependencies on one another (`lang` consumes `&dyn Vfs`; `plan` consumes only `core` data).
- `gc` depends only on `core` + `storage` (zero Arrow/DataFusion); `store` depends only on `core` + `storage` (zero DataFusion or planning logic); `sql` isolates DataFusion cleanly.
- `exec` depends only on `core` + `store` + `sql` (via `WorkerCall`), keeping every execution state machine 100% testable without processes, Python, `rustc`, cgroups, or sockets.
- `server` stays decoupled from `lang` via `CompilerHook` in `core` plugged in by `cli` (and calls `store::TreeBlobVfs` directly).

### Standalone Testability Matrix
Every crate compiles and tests independently (`cargo test -p <crate>`) without pulling in unrelated subsystems:

| Crate | Test Harness / Fakes Used | What Tests Verify Standalone |
| --- | --- | --- |
| `core` | pure Rust unit tests | IDs, `DesiredGraph`/`ExecutionPlan` IR, canonical hashing, error redaction |
| `lang` | `InMemoryVfs` (0 I/O) | Stage 1: TOML/lockfiles, pipeline & `sqlparser`, `.py`/`.rs` ASTs, op hashes, types, cycles, LSP |
| `plan` | plain Rust structs (0 I/O, 0 async) | Stage 2: `resolve_commit`, 2-step `derive_keys`/`finalize_plan`, `lineage_hash`/`snapshot_hash`, `plan_hash`, `WorkVolume::Dynamic` |
| `repo` | temp Git repo fixtures | 1:1 repo boundary (no `../`), `@deps`, `GitVfs`, bare mirror, `tree_blob` pack |
| `storage` | `InMemory` + local temp dir (+ mock HTTP) | multipart, ETag/CAS conflicts, S3 `Date` header, retry & outage cap |
| `net` | loopback sockets + in-proc fault carrier | framing, `memfd`, TLS, credit flow control, relay, keepalive |
| `gc` | plain structs (`plan_gc`) + `InMemory` (`apply_gc`) | JSON blob-ref walk, pins, `break_even_days`, 2-barrier tombstones, orphan grace, `cache/` TTL |
| `store` | `InMemory` `ObjectStore` | `ArtifactId`->physical map, Parquet chunk/edge I/O, 48B blob descriptors, `TreeBlobVfs`, edits, `push`/`pull` |
| `sql` | `store` on `InMemory` + `plan` | DataFusion SQL, `validate_logical_plan`, params, JSON/map UDFs, cross-ref joins, 13 sys tables |
| `exec` | pure SM unit tests + fake `WorkerCall` | `Sql`/`Union`/`1->1`/`1->N`/`N->M`/`actor`/`loop`/`follow`, OOM split, per-value cache |
| `coord` | pure `select_node` + `store`/`gc`/in-proc `net` | Stage 3: `ExecutionPlan` run, `PlanStale` CAS, single-flight build, fencing, `leases/` & `gc/lock.json`, cancel |
| `node` | fake `coord` + Python/Rust stub workers | `uv` & `cache/builds/` pools, cgroups/OOM, NVMe TinyLFU + `temp` spool, range cache, `TMPDIR` |
| `server` | `coord` on `InMemory` + temp bare Git | bare Git mirror, encrypted `control/` recovery, Mode C `push`, token renewal, HTTP API, UI routes |
| `cli` | end-to-end local/mock server | 32 subcommands, `--json`, `wait` exit codes, detached local host, `doctor` |

## 4. Execution & Multi-Store Topologies

All stores (local disk, scratch bucket, production bucket) share the exact same object-store layout (`requirements.md` §7).

```text
  MODE A: Offline Local Dev (zero server, zero cloud)
    CLI ──► detached local host (`coord` + `node`) <──► ./.store/ (or temp --scratch dir)

  MODE B: Local Training from Remote R2/S3 (ZERO server required)
    R2 `prod@main` (read-only direct S3 GET) ──► local NVMe LRU cache ──► local GPU worker
                                                                               │
                                                    checkpoints/metrics/commit ▼
                                                                           ./.store/ (read-write)

  MODE C: Multi-Project Server + Shared GPU Fleet (optional)
    Laptop CLI ──(push-on-run Git sync + RPC)──► Server (`coord` + Registry + `control/` + UI)
                                                    │ (leases + auto-renewed scoped tokens)
                                                    ▼
                                                 Nodes (direct S3/R2/NVMe data plane)
```

### How Modes Work (Zero Pipeline Changes Between Modes)
- **Mode selection:** `cli` picks the mode strictly from the target `[stores]` entry (`path` / `--scratch` → Mode A; local `path` or direct `s3://` with remote `[inputs]` → Mode B; `server = "https://..."` → Mode C). All three speak the same `coord` RPC interface.
- **Detached local host (Mode A/B):** opening a local store auto-spawns a lightweight detached daemon (`flock` on `<store>/host.lock`, `<store>/host.sock`, auto-exits after 60s idle with 0 clients) so a short foreground CLI command exiting never kills concurrent `run` or `ui` sessions; on daemon crash, running jobs fail and the next opener reclaims `host.lock`.
- **Lock-free read-only remote inputs (Mode B):** reading `{ store = "prod", ref = "main" }` opens `prod` strictly read-only (0 lease files, 0 PUTs), caches chunks/256 KiB blocks in local NVMe TinyLFU keyed by `(store_uuid, object_hash)`, and can guard against remote GC with `pin prod@<commit>` (otherwise GC'd remote inputs fail loudly with `VersionGone`).
- **Multi-writer direct cloud writes without a server:** multiple users can run `run --store prod --branch exp/<user>` or `push` concurrently onto separate branches of the same S3/R2 bucket with zero server: each local `coord` registers its own `leases/<coord_id>.json` heartbeat and commits via per-branch `If-Match` CAS on `refs/heads/<branch>.json`, sharing the entire `data/` + `blobs/` cache automatically (only `gc/lock.json` is exclusive; Mode C `server` additionally deduplicates *in-flight* work across users).
- **Zero-bucket-key clients (Mode C):** laptops hold only a user org token for `server`; `server` mints short-lived scoped bucket tokens (auto-renewed for multi-hour jobs) directly to `node`s and Mode C `push` uses 3-step `PlanPush` (diff + scoped PUT token) → direct client-to-S3 PUT → `CommitPush` via `server` `coord`.

### Multi-Store Invariants
- **Strict self-containment:** enforced via `[stores].durability = "local" | "scratch" | "durable"` (recorded in `store.json`) — a commit in a more-durable store must never reference chunks or blobs in a less-durable store.
- **Per-store GC:** garbage collection runs independently per store with no cross-bucket distributed lock.
- **Explicit cross-store inputs:** remote inputs are strictly read-only, pin the resolved remote commit ID in the local commit manifest, and stream through local NVMe LRU.
- **Deduped `push` / `pull`:** default `push` transfers only missing content-addressed chunks, blobs, and commits (`--code-only` skips data); `pull --slice` writes a new local input commit so sliced outputs never collide with full commits.
- **Dirty local runs without polluting local `.git`:** uncommitted edits snapshot into content-addressed `tree_blob` (and optional server bare Git mirror under `refs/runs/<run_id>`), never writing refs into the developer's local `.git/refs/`; `[project].require_clean_git_refs` rejects dirty runs on protected refs.
- **Cross-cloud egress warning:** `Plan` warns loudly when an input store and output store sit in different cloud providers or regions (`[stores].region` locally or `server`'s registry).

## 5. Three-Stage Pipeline: Code -> `DesiredGraph` -> `ExecutionPlan` -> Side Effects

Logic and side effects are strictly separated into **3 explicit stages** so `Plan` and `Run` can never drift:
- **Stage 1 (`lang`, pure):** Pipeline code → **`DesiredGraph`** (*what should exist* — total DAG of uniform `OpNode`s + `ActorSpec`s, 0 store knowledge).
- **Stage 2 (`plan`, pure 2-step Sans-I/O):** `plan::derive_keys` → 1 batched store/eviction/failed-progress probe in `coord` → `plan::finalize_plan` → **`ExecutionPlan`** (*what needs to run & on what data*, with `plan_hash` CAS guard and `WorkVolume::{Exact, Dynamic}`, 0 I/O inside `plan`).
- **Stage 3 (`coord` + `node`/`exec` + `store`, side effects):** `Plan` returns `ExecutionPlan.report` + `plan_hash`; `Run` registers `leases/<coord_id>.json`, verifies optional `expected_plan_hash` (`PlanStale` on drift), and executes `ExecutionPlan.stages` directly.

```text
  STAGE 1 — "What SHOULD exist" (PURE: `lang` over `&dyn Vfs`, 0 store/git/DataFusion/Python/`rustc` runs)
    Pipeline + project.toml + lockfiles + SQL (`sqlparser`) + `.py`/`.rs` ASTs (`GitVfs` or `TreeBlobVfs`)
      ──► `DesiredGraph` (strict DAG of `OpNode`s: `Input|Sql|Union|Compute|Loop{body}` + `actors`)
                │
                ▼  (Stage 2 step 1: `plan::derive_keys` -> 1 batched `store` probe for existence/eviction/failed)
  STAGE 2 — "What NEEDS to run & on what data" (PURE Sans-I/O: `plan`, 0 I/O, 0 async, 0 clocks)
    `plan::resolve_commit(manifest)` / `plan::finalize_plan(derived, probe, input_snapshots, pricing)`
      ──► `ExecutionPlan { plan_hash, resolved: ResolvedGraph, stages: Vec<StageWork>, report }`
                │
        ┌───────┴───────────────┬───────────────────────┬───────────────────────┐
        ▼                       ▼                       ▼                       ▼
  SQL (`sql`)             Plan (`coord`)          Run (`coord` — STAGE 3)  UI (`server`)
  registers               returns `report`        registers `leases/` +    renders each
  `resolved.tables`       + `plan_hash`           `expected_plan_hash`     `ResolvedNode`
  in DataFusion           (0 writes, 0 locks)     executes `plan.stages`   status & diff
                                                        │
                                                        ▼
  STAGE 3 — Side-Effecting Execution (`exec` on `node` + `store`)
    • `Sql`     -> `sql` (DataFusion) -> `Masks` or `Chunks`
    • `Union`   -> zero-copy `ChunkAlias` (0 bytes written)
    • `Compute` -> optional per-value probe -> `WorkerCall` -> Python or Rust worker
    • `Loop`    -> encapsulated iteration driver -> `Checkpoints` + final `Chunks`
    Writes `data/` & `blobs/` directly -> `coord` commits `commits/<id>.json` (with inline `blob_refs`) + `refs/` CAS
    (re-resolves and streams `WorkVolume::Dynamic` downstream nodes chunk-by-chunk as upstream commits)
```

```rust
pub struct DesiredGraph {                        // STAGE 1 output ("what SHOULD exist")
    pub nodes: BTreeMap<NodeId, OpNode>,         // strict DAG (cycles live inside `OpKind::Loop`)
    pub actors: BTreeMap<ActorId, ActorSpec>,    // stateful RPC services (separate from table OpNodes)
    pub tables: BTreeMap<TableName, TableView>,  // table -> { row_node, column_nodes: (NodeId, Option<PortId>) }
}

pub struct OpNode {
    pub id: NodeId,
    pub kind: OpKind,
    pub inputs: BTreeMap<SlotKey, InputRef>,     // slot-tagged (pos/kw for Compute, $in0.. for Sql, (idx,src) for Union)
    pub outputs: BTreeMap<PortId, Schema>,       // multi-port (single port, destructured cols, or multi-type yields)
    pub op_hash: Hash,                           // canonical AST/SQL/crate + lockfile deps + constructor args
    pub persist: PersistMode,                    // Stored | Ephemeral (`temp`) | Auto
}

pub enum OpKind {
    Input(InputSpec),
    Sql(SqlSpec),
    Union(UnionSpec),
    Compute { shape: ComputeShape, runtime: Runtime }, // Runtime::Python | Runtime::Rust
    Loop { body: Box<DesiredGraph>, stop_cond: String, max_iters: u32 },
}

// Logical handles in `core` / `plan` / `coord` — ZERO S3 paths or physical packing details!
// `store` privately maps `ArtifactId` -> single Parquet, co-packed bundle, mask, inline JSON, or SQLite cache.
pub enum UnitKey { Chunk(Hash), Global, Bucket(BucketKey) }
pub struct ArtifactId(pub Hash);
pub type ResolvedUnits = BTreeMap<(Option<PortId>, UnitKey), ArtifactId>;

pub struct ExecutionPlan {                       // STAGE 2 output ("what NEEDS to run & on what data")
    pub plan_hash: Hash,                         // BLAKE3(graph, base_ref/commit, tombstones_etag, inputs, targets, keep, refresh, stages)
    pub resolved: ResolvedGraph,
    pub stages: Vec<StageWork>,                  // exact topological worklist executed directly by `Run`
    pub report: PlanReport,
}

pub struct ResolvedGraph {
    pub nodes: BTreeMap<NodeId, ResolvedNode>,       // EVERY OpNode (Input, Sql, Union, Compute, Loop)
    pub tables: BTreeMap<TableName, ResolvedTable>,  // thin projection over `nodes` for DataFusion
}

pub struct ResolvedNode {
    pub canonical_op_hash: Hash,                 // post branch-scoped `keep_map` union-find
    pub lineage_hash: Hash,                      // chunk-independent: BLAKE3(canonical_op_hash, slot_tagged_input_lineages, refresh_overlay)
    pub snapshot_hash: Hash,                     // chunk-dependent:   BLAKE3(lineage_hash, ordered_input_chunk_versions_and_masks)
    pub ready: ResolvedUnits,                    // opaque `(port, UnitKey) -> ArtifactId` already present in `store`
    pub state: NodePlanState,                    // Cached | New | Partial { reasons } | Stale { reasons }
}

pub struct ResolvedTable {
    pub row_node: NodeId,
    pub columns: BTreeMap<String, (NodeId, Option<PortId>)>,
}

pub struct PlanRequest {
    pub graph: DesiredGraph,
    pub targets: Vec<Target>,
    pub branch: Option<String>,
    pub keep: Vec<String>,
    pub refresh: Vec<RefreshSlice>,
    pub expected_plan_hash: Option<Hash>,        // set by `run --plan <hash>` -> `PlanStale` on drift
}

pub enum WorkVolume {
    Exact { chunks: u32, rows_upper_bound: u64 }, // upper bound; worker may hit per-value cache
    Dynamic { blocked_by: Vec<NodeId> },          // upstream 1->N / Sql / Source is stale
}

pub struct StageWork {
    pub node_id: NodeId,
    pub lineage_hash: Hash,
    pub canonical_op_hash: Hash,
    pub work: WorkKind,                          // Chunked(Vec<ChunkVersion>) | Source | Bucketed | Loop | Actor | LiveStream
    pub mask: MaskSpec,                          // None | Hash(Hash) | PushdownSql(String)
    pub row_filter: RowFilter,                   // All | OnlyFailedRows (`retry --only-errors`)
    pub checkpoints: BTreeMap<BucketKey, CheckpointRef>,
}
```

## 6. Scheduling, P2P Routing, Direct Uploads, SQL Strategy & Economics

### Job Scheduling & Placement (`coord` + `node`)
- Each `node` heartbeats live capabilities (`region`, `labels`, `free_cpu`, `free_gpu`, `free_ram`, `free_disk`, `warm_ops`, `nvme_warm_chunks`, `peer_addr`, `can_build_rust`).
- `coord` (`select_node`, pure) filters by hard constraints (`[worker.*]` assignments override `profile` hints; hardware, security policy, region) and ranks by: (1) **data locality**, (2) **warm worker locality**, and (3) **headroom**. For uncached Rust ops, `coord` single-flights 1 build lease on a builder node (`cache/builds/<build_key>`) before issuing execution leases.
- `node` sizes implicit profile workers from remaining capacity after explicit `[worker.*]` placements, reuses warm Python (`uv`) and Rust (`cache/builds/`) workers (LIFO), keeps idle job affinity only on nodes where that job places workers, enforces cgroup/process-tree OOM limits, and dynamically scales/splits batches.

### P2P Data Routing & `net` Carrier Negotiation
Bulk data never traverses `coord`/`server` unless behind a firewall; `coord` issues handshake-only signed peer tickets (`peer_addr`, `ca_pin`, `token`, `relay_fallback`, auto-renewed on reconnect), and `net` picks the fastest carrier:

```text
  Same process (embedded local)      ──► in-memory pass-by-value        (0 copy)
  Same machine (node <-> worker)     ──► memfd shared-memory + Unix     (0 copy, peer mmaps RO)
                                         ├─ GPU tensors: CUDA IPC u64   (0 host-RAM copy)
                                         └─ fallback: plain Unix socket
  Cross-machine (node <-> node,      ──► direct P2P TCP + TLS 1.3       (credit flow control;
                 client <-> node)        ├─ parallel streams for bulk    loopback/remote keepalive)
                                         └─ NAT/firewall fallback: ticket-authorized relay via `server`
  Durable cold data (node <-> R2/S3) ──► direct HTTP/2 range GET/PUT    (via `storage`)
```

- `temp` intermediates, `follow` live streams, and `actor` calls route P2P `node <-> node` (0 object-store PUTs); `temp` producers spool bounded chunks on local NVMe until downstream commits (replaying upstream only if the producer dies).

### Direct Upload Pipeline (`node` -> Object Storage)
Bulk bytes never pass through `coord`/`server`; `node` streams outputs directly to object storage with an auto-renewed scoped store token from `coord`, publishing metadata atomically last:

```text
  Python/Rust worker ──(Arrow C Stream / memfd)──► `exec` / `node`
                                                   │
      ┌────────────────────────────────────────────┼───────────────────────────────────────────┐
      ▼ (scalars, strings, <=64 KiB)               ▼ (64 KiB – 4 MiB blobs)                    ▼ (>4 MiB blobs / checkpoints)
  Parquet chunk buffer (~64-128 MiB)           Pack buffer (<=32 MiB/pack,                 Stream directly to:
  -> `data/edges/<lineage_hash>/<chunk>.parquet` bounded concurrent pack writers)          `blobs/objects/<blob_hash>`
     or `data/chunks/<chunk_hash>.parquet`     -> `blobs/packs/<hex2>/<pack_id>.pack`      (skip PUT unless tombstoned)
  (referenced `pack_id`s & `blob_hash`es reported in JSON receipt -> inlined in `commits/<id>.json`, 0 extra PUTs)
      │                                            │                                           │
      └────────────────────────────────────────────┴───────────────────────────────────────────┘
                                                   │
                                      `storage` upload rules (`requirements.md` §7):
                                       • single PUT / concurrent multipart + 80% RAM backpressure
                                       • cancel -> abort in-flight multipart (<2s); outage cap fails fast
                                                   │
                                                   ▼ (small JSON receipt ONLY — 0 bulk bytes)
                                             `coord` (fenced lease + S3 Date monotonic TTL guard)
                                                   │
                                                   ▼ (only AFTER all data PUTs succeed)
                                      1. PUT `commits/<commit_id>.json` (immutable)
                                      2. CAS `refs/heads/<branch>.json` (`If-Match: <prev_etag>`)
```

- **Crash & GC safety:** a killed `node` leaves at most unreferenced orphans reaped after the orphan grace window; a commit rejected for hitting a tombstoned hash instructs `node` to force-PUT without `HEAD` skip.
- **Observability & per-value cache:** `data/runs/<run_id>/{calls,errors,logs}/<seg>.parquet` and `cache/index/<op_hash>/<shard>/<seg>.parquet` write immutable append-only segments (with live in-memory tailing in `coord`).

### SQL & Format Strategy (Embed DataFusion, Plain Parquet)
- Embed `datafusion` in `sql` rather than reimplementing SQL; use plain `parquet` in `store` so every file is natively readable by DuckDB, Polars, PyArrow, and Spark.
- Do not build a second SQL engine in `exec` or a second SQL typechecker in `lang`: `lang` uses `sqlparser` for syntax/DDL/column/`temp` checks, `sql::validate_logical_plan` checks complex SQL expression return types with 0 I/O, and `exec` delegates SQL `OpNode` evaluation to `sql` (adding per-chunk `Masks` and incremental append/Z-set reuse).

### Unified Price-Based Caching & Eviction Policy
One cost model (`break_even_days = recompute_usd / (output_gb * storage_usd_per_gb_day)`) governs all 4 economic decisions:
1. **Plan time (`plan`):** estimates `$` cost of stale stages before execution (`None` on cold ops with no history or `cost_per_1k_rows`).
2. **Write time (`exec` on batch #1):** warns (or auto-routes ephemeral when `store = "auto"`) on non-target, single-consumer, non-SQL intermediates with `>1 MiB/row` and `break_even_days < 1`.
3. **Index & NVMe tiering (`exec` + `node`):** enables per-value indexing in `cache/index/` only above the latency threshold (with 2-batch hysteresis); NVMe TinyLFU retains highest `(reuse × remote_fetch_cost)` chunks.
4. **GC time (`gc`):** outside protected `refs/` roots + commit-inlined `blob_refs` (`LiveObjectGraph`), evicts lowest `break_even_days` objects first until within `max_storage` or `min_break_even` (`cache/` uses separate TTL/LRU eviction).
