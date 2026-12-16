# System Architecture — Binaries, Crates, Client/Server & Multi-Store

Independent greenfield architecture. See [requirements](requirements.md) for invariants and [performance](performance.md) for request budgets, measurements and acceptance criteria.

## 1. Deployable Artifacts (1 Binary + Thin Worker SDKs)

```text
ARTIFACT 1: Single Static Rust Binary (one binary for laptop, server, CI, and GPU pods)
├── <cmd>            CLI client (`docs/cli.md` — 24 client subcommands + `server` + `node` = 26 total):
│                      init, fmt, check, lsp, fetch, pull, push, branch, reset, log, diff, pin, gc, plan, run,
│                      retry, cancel, wait, status (`-w`/`--errors`), sql, ui, doctor, secret, auth
│                      ├─ local store (./.tensorlane) -> detached local host (`coord` + `node`, zero `server`)
│                      └─ remote `tl server`          -> RPC over HTTPS/TLS (`tl auth login`)
├── server           Team & multi-project control plane (owns ALL remote stores; GitHub owns code):
│                      ├─ project Git repos + cloud-bucket registry (R2, S3, GCS — holds keys & scoped tokens)
│                      ├─ `coord` engine (Plan, Run, scheduling, fencing, ref updates, SQL, break-even GC)
│                      ├─ auth, org tokens, presigned/scoped data-plane URLs, encrypted `control/` state
│                      └─ embedded unified Web UI (static assets compiled into the binary)
├── node             Stateless compute node (workstation, GPU cloud pod, Docker, k3s, SSH box):
│                      └─ connects to server/coord, manages Python (`uv`) & Rust (`cache/builds/`) worker pools,
│                         cgroups/OOM, memfd/CUDA IPC, NVMe TinyLFU cache, direct S3/R2/GCS uploads, optional FUSE
├── lsp              Editor Language Server (pure Rust over Vfs: `semanticTokens`, diagnostics, `hover`, `goto-def`, `inlayHints`; 0 Python/`rustc` runs)
└── ui               Standalone local Web UI for offline ./.tensorlane (`tl server` embeds the same UI)

COMPANION SDKs (installed inside user project lockfiles)
├── py/              Thin Python package (`uv` worker + minimal client + `Blob`/`Tensor` types)
└── rs-worker/       Thin Rust op SDK crate (Arrow `RecordBatch` in/out, `Blob` range reader, CUDA refs)
```

## 2. Server and coordinator

The CLI, SDK and Workbench use one store API. The local host embeds one `tl-coord` and one `tl-node`. A `tl server` process embeds one `tl-coord` instance per store and accepts connections from joined nodes. The same coordinator implementation owns each store in either deployment.

**No forwarding protocol.** Decode an incoming operation once at the process boundary. The server authenticates the caller, authorizes access to the requested project and store, then calls the owning coordinator directly with the typed request and trusted caller context. Return typed results, errors and events through the original connection, encoding each once on exit. Never serialize between server and coordinator, construct a second request envelope, open a loopback socket or proxy through a local host.

| Owner | Responsibility |
| --- | --- |
| Client | Select the endpoint, delegate Git and source work to `repo` and `lang`, submit the operation and render results. Each run gets one unique Git commit. |
| Server | Host Git, the store registry, access policies, bucket keys, scoped credentials, encrypted recovery state and UI. Open the pushed Git snapshot via `GitVfs::at_commit(git_sha)` and use the `CompilerHook` supplied by `cli` for hosted and historical compilation. |
| Coordinator | Own live state, call `plan::derive_keys`, probe in bulk and call `plan::finalize_plan`. Check the expected hash, schedule leases, handle completion, subscriptions and cancellation, and control publication, SQL, pins and GC. |
| Node | Execute assigned work through `exec` and worker pools. Transfer data directly and return handles, metrics and progress. |
| Transport | `net` carries the same operations, replies, typed errors and stream events over Unix sockets or TCP/TLS. In-process calls pass values directly. |

Local and remote runs share the same handlers, scheduler, lease and completion rules, retries, cancellation and conditional publication. Local execution must exercise the node interface even when the node shares a process with its coordinator. Pass authorized capabilities and placement constraints as inputs. Keep deployment switches out of the scheduler and executor. See [deployment parity tests](project.md#deployment-parity-tests) and [request counts](performance.md).

## 3. Workspace Crates (14 Vertically-Owned Crates + `py/`, `rs-worker/` & `ui/`)

Each domain owns its own types and cleanly separates **pure Sans-I/O logic** from **side effects**. Every requirement in `requirements.md` has exactly one owner crate.

```text
  LAYER 0 — Pure Contract (<=1,200 lines; serde + blake3 ONLY; <0.5s)
  ┌───────────────────────────────────────────────────────────────────────────────────────────────┐
  │ 1. core   IDs (`LineageId`), Stage-1 `DesiredGraph` (`OpNode`: Input|Sql|Union|Compute|Loop),   │
  │           Stage-2 `ExecutionPlan` (`plan_hash`, `ResolvedGraph`, `StageWork`, `WorkVolume`),  │
  │           `UnitKey`/`ArtifactId`, Commit/Ref/Pin/Telemetry/Error,                             │
  │           Traits: `Vfs`, `ObjectStore`, `CompilerHook`, `SqlLogicalValidator`, `WorkerCall`   │
  └───────────────────────────────────────────────────────────────────────────────────────────────┘
                (every crate below depends on `core`)

  LAYER 1 — Five Independent Leaf Crates (ZERO deps on each other; each compiles & tests in ~1s)
  ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌───────────────┐
  │ 2. lang (~3k)   │ │ 3. plan (~1k)   │ │ 4. repo (~800L) │ │5. storage(~1.5k)│ │ 6. net (~1.5k)│
  │ [PURE, 0 I/O]   │ │ [PURE, 0 I/O]   │ │ [I/O leaf]      │ │ [I/O leaf]      │ │ [I/O leaf]    │
  │ Stage 1: code-> │ │ Stage 2: 2-step │ │ 1:1 Git repo    │ │ Local, S3/R2,   │ │ wire/RPC,     │
  │ `DesiredGraph`  │ │ `derive_keys` + │ │ GitVfs (no ../) │ │ GCS, HTTP/HF,   │ │ memfd, Unix,  │
  │ TOML,lock,.tlane│ │ `finalize_plan` │ │ @deps + run git │ │ InMemory, CAS,  │ │ TCP+TLS, IPC, │
  │ sqlparser,.py/rs│ │ resolve_commit, │ │ refs/tl/runs/*  │ │ multipart, ETag │ │ relay, credit │
  │ typecheck,LSP   │ │ keep/refresh,$  │ │ local overrides │ │ retry & outage  │ │ fc, ka/to     │
  └─────────────────┘ └─────────────────┘ └─────────────────┘ └─────────────────┘ └───────────────┘

  LAYER 2 — Five Standalone Engine Crates (pure state machines + side-effecting I/O shells)
  ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐ ┌───────────────┐
  │ 7. gc (~1.5k)   │ │ 8. store (~2.5k)│ │ 9. sql (~2.5k)  │ │10. exec (~3.5k) │ │11. coord ~2.8k│
  │ deps: storage   │ │ deps: storage   │ │ deps: store,plan│ │ deps: store, sql│ │ deps: plan,   │
  │                 │ │  (opt: sqlite)  │ │                 │ │                 │ │  store,sql,gc,│
  │ pure: plan_gc() │ │ Parquet/Blobs   │ │ DataFusion ctx  │ │ pure: shape SM  │ │  net          │
  │ io: apply_gc()  │ │ Artifact->S3 map│ │ logical-type chk│ │  OOM/retry/idx  │ │ pure:sched SM │
  │ JSON-only walk  │ │ Commit refs/git │ │ json/map UDFs   │ │ io: Input, Sql, │ │ io: Stage 3   │
  │ orphan grace    │ │ 1->N range idx  │ │ cross-ref SQL   │ │  Union, Compute,│ │  Run, CAS,    │
  │ (NO Arrow/SQL!) │ │ push/pull,cache │ │ 13 sys tables   │ │  Loop via Call  │ │  single-build │
  └─────────────────┘ └─────────────────┘ └─────────────────┘ └─────────────────┘ └───────────────┘

  LAYER 3 — Host & Server Shells
  ┌─────────────────────────────────────────────┐   ┌─────────────────────────────────────────────┐
  │ 12. node (~2.2k)                            │   │ 13. server (~2.5k)                          │
  │ deps: exec, store, storage, net             │   │ deps: coord, plan, repo, store, storage,    │
  │                                             │   │  sql, net                                   │
  │ Python (uv) & Rust (`cache/builds/`) pools  │   │ Git bare repos + store registry, org        │
  │ (LIFO warm, scale/drain), cgroups/proc-tree │   │ auth/sharing, encrypted `control/` recovery │
  │ OOM, joint RAM & 80% throttle, memfd/CUDA,  │   │ state, scoped token + `MintPartUrls`,       │
  │ NVMe TinyLFU + 256K range, FUSE, TMPDIR     │   │ 3-step `push`, live worker scaling, HTTP    │
  │ reaper, host metrics, temp NVMe spooling    │   │ API + `ui/` (`CompilerHook` + `GitVfs`)     │
  └─────────────────────────────────────────────┘   └─────────────────────────────────────────────┘

  LAYER 4 — Single Binary Assembly + Companion Packages
  ┌───────────────────────────────────────────────────────────────────────────────────────────────┐
  │ 14. cli (~1.5k)   deps: all Rust crates — produces the 1 static binary:                       │
  │                   • local (`./.tensorlane`): detached host (`coord` + `node`, zero `server`)    │
  │                   • 26 subcommands (`docs/cli.md`): init, fmt, check, lsp, fetch, pull, push, │
  │                     branch, reset, log, diff, pin, gc, plan, run, retry, cancel, wait, status,  │
  │                     sql, ui, doctor, secret, auth, server, node                                 │
  └───────────────────────────────────────────────────────────────────────────────────────────────┘
  ┌─────────────────────────────┐  ┌─────────────────────────────┐  ┌─────────────────────────────┐
  │ py/ (`py-ext` + Python pkg) │  │ rs-worker/ (~500L SDK crate)│  │ ui/ (static embedded assets)│
  │ • Worker: Arrow C Stream,   │  │ • `#[op]` / `#[derive]`     │  │ • Git rail + time-travel    │
  │   islice/yield-from, FD tag │  │ • Arrow RecordBatch in/out  │  │ • Code | uniform OpNode DAG │
  │ • Client: Blob/Tensor, SDK  │  │ • Blob range + CUDA refs    │  │ • Millions-row Inspector    │
  └─────────────────────────────┘  └─────────────────────────────┘  └─────────────────────────────┘
```

### Detailed Responsibility Per Crate

1. **`core` (<=1,200L, deps: `serde`, `blake3`):**
   - Owns: `Hash`, `CommitId`, `RunId`, Stage-1 `DesiredGraph` (`OpNode` / `OpKind`: `Input | Sql | Union | Compute { shape, runtime } | Loop { body }`, `ActorSpec`, `ComputeShape`, `Runtime`), Stage-2 `ExecutionPlan` (`plan_hash`, `ResolvedGraph`/`ResolvedNode`/`ResolvedTable`, `StageWork`, `WorkKind`, `WorkVolume`, `MaskSpec`, `RowFilter`, `PlanRequest`/`PlanReport`), opaque logical handles (`UnitKey`, `ArtifactId`, `ResolvedUnits` — zero S3 paths or physical packing details), `TypeSpec`, `SourceMap`, `KeepMap`, `CacheRule`, `TuneHints`, `CommitManifest`, `RefEntry`, `PinEntry`, `TelemetrySnapshot`, `Error`, and traits (`Vfs`, `ObjectStore`, `CompilerHook`, `SqlLogicalValidator`, `WorkerCall`).
   - Never owns: Arrow arrays, DataFusion, SQLite, tokio I/O, or wire framing.
2. **`lang` (~3k, deps: `core`, `sqlparser`, lightweight `.py`/`.rs` AST parsers — PURE, 0 I/O):**
   - Owns: **Stage 1** compiler over `&dyn Vfs` — parses **all non-gitignored `.tlane` files across the repository** (always full-repo compilation on `tl check`, `tl lsp`, `tl ui`, `tl sql`, `tl plan`, `tl run`, `tl pin`, `tl diff` — yielding `1` or `N` independent or connected graphs with no single-file assumption and no hardcoded `pipeline.tlane` default), `tl.toml`, lockfiles (`tl.lock`, `uv.lock`, `Cargo.lock`), SQL syntax & alpha-renamed column refs (`sqlparser`), `.py` ASTs + PEP 723, and `.rs` ASTs (`syn`) in one pass; resolves imports and enforces the repo boundary (all `.tlane`, `.py`, and `.rs` files and transitive imports live in non-gitignored repo paths or locked `@dep` commits; rejects `sys.path`/`#[path]`/`include!`/`Cargo.toml` path escapes); addresses tables uniformly by repo + `.tlane` path + variable name (`<file>.tlane:<var>` / `<repo>:<file>.tlane:<var>` via per-file `SourceMap` — zero `pub` keyword and zero repo-wide global variable namespace, rejecting only same-file symbol collisions); generates and enforces typed Python/Rust structs (`--codegen`, strict shallow primitives/lists/flat records only — zero `dict`, `dict[...]`, `Any`, `total=False`); validates strict types, SQL DDL/DML bans, `temp`-in-SQL bans, cycles outside `loop`, and `1->1` row-domain matching; invokes injected `&dyn SqlLogicalValidator` for complex SQL expression return types; computes deterministic `op_hash`es (stripping execution-only `tune` hints while folding full reached Rust crate source + `Cargo.toml` + `build.rs` + `Cargo.lock`); lowers directly to hash-addressed `DesiredGraph` + ephemeral in-memory `SourceMap` (keeping `let` names strictly out of engine/storage); provides `fmt` and `lsp`.
   - Never owns: host filesystem, Git, network, store state, DataFusion, or executing Python/`rustc`.
3. **`plan` (~1k, deps: `core` ONLY — PURE Sans-I/O, 0 async, 0 clocks):**
   - Owns: **Stage 2** pure 2-step planner & resolver — `resolve_commit(manifest)` + `rekey_source_map(&DesiredGraph, &mut SourceMap, &KeepMap)` (topologically rekeying historical `commit.keep_map` including `Loop.body` for `tl sql`/`tl ui`/`tl diff` over `GitVfs::at_commit`), `derive_keys(req, base_manifest) -> (DerivedKeys, ProbeSpec)`, and `finalize_plan(derived, probe_result, input_snapshots, pricing) -> ExecutionPlan`. Computes target closure (isolating independent repo graphs, starting actors only for non-cached closure stages, and hoisting `Loop`-inner actors cleanly), branch-scoped `keep_map` union-find, `refresh` overlays, chunk-independent `lineage_hash` + chunk-dependent `snapshot_hash`, schema widening reconciliation, `WorkVolume::{Exact, Dynamic}`, `$` estimates, and target-closure `plan_hash` CAS fingerprint. Zero I/O, zero `storage`, zero Arrow/DataFusion.
4. **`repo` (~800L, deps: `core` — I/O leaf):**
   - Owns: 1:1 Git repository boundary (`GitVfs` including `GitVfs::at_commit(git_sha)`, rejecting `../`, symlinks escaping root, gitignored `.py`/`.rs` imports, out-of-repo `.py`/`.tlane`/`.rs` paths, and host paths), creating 1 new unique run Git commit per `tl run` on `refs/tl/runs/<run_id>` even on clean trees (`dirty_worktree = false/true` vs `HEAD`, or root commit on unborn `HEAD`; `.gitignore`-filtered temp index + `<=10 MiB` untracked guard), external `@alias` Git checkout resolution (`tl.lock` SHAs + local `[deps.override]` in Mode A, mirrored cleanly on `tl server`), Git keep-refs (`refs/tl/runs/*`), and Git push/fetch transport (`gix`). Zero language AST parsing.
5. **`storage` (~1.5k, deps: `core` — I/O leaf):**
   - Owns: `ObjectStore` implementations (`Local`, `S3`/`R2`, `GCS`, `HTTP`/`HF`, `InMemory`), single-PUT / concurrent multipart uploads (with `MintPartUrls` / per-part presigned URLs), `If-Match`/`If-None-Match` conditional CAS, ETag inspection, bounded retry & store outage deadline.
6. **`net` (~1.5k, deps: `core`, `arrow-ipc`, `tokio`, `rustls` — I/O leaf):**
   - Owns: RPC & stream wire framing, in-process zero-copy carrier (with fault injection for tests), `memfd` shared-memory Arrow arenas + Unix sockets, TCP+TLS with loopback/remote keepalive & user timeouts, credit-based flow control, and ticket-authorized coordinator relay.
7. **`gc` (~1.5k, deps: `core`, `storage`):**
   - Owns: **pure** `plan_gc(live_graph: LiveObjectGraph, active_runs, pricing, now) -> GcPlan` (walks protected `refs/` + active runs/`pending_uploads`/`skipped_units` + commit-inlined `blob_refs` + `break_even_days` eviction + surgical drop + `--dry-run`, and identifies orphaned `refs/tl/runs/*` for `coord`/`repo` cleanup, never hardcoded to physical packing layouts) separated from **side-effecting** `apply_gc(storage, GcPlan)` (runs exclusively inside the store's owning `coord`, writing fail-closed `gc/tombstones/<epoch>.json` *before* `DeleteObjects` after the `>=1h` orphan grace window), plus independent TTL/LRU eviction for `cache/`. Zero Arrow/DataFusion/SQLite/Git deps.
8. **`store` (~2.5k, deps: `core`, `storage`, `arrow`, `parquet`, optional `sqlite` feature):**
   - Owns: the **physical storage firewall** — privately maps opaque `ArtifactId`/`UnitKey` handles to physical object-store layout (`store.json`, `refs/`, `commits/` with inline `blob_refs` + overflow JSON blob if >10,000 standalone blobs, `data/{chunks,edges,masks,runs}/`, `blobs/{packs,objects}/`, `gc/tombstones/`, `cache/{builds,index}/`, plus any future co-packing or inline small-output optimizations without touching `lang`/`plan`/`coord`). Also owns plain Parquet I/O (heterogeneous schema widening, non-monotonic `take` sorting, O(1) `1->N` parent-to-child chunk range index), 52-byte blob descriptors (`pack_id == 0` standalone sentinel) & packs, canonical tar directory blobs, external Parquet/JSONL zero-copy, editable root `append`/`upsert`/`delete`, deduped `fetch`/`push`/`pull`, and optional disposable SQLite read cache. Zero planning logic, zero DataFusion deps.
9. **`sql` (~2.5k, deps: `core`, `store`, `plan`, `datafusion`):**
   - Owns: shared pre-warmed DataFusion `SessionContext` registering `ResolvedGraph` + `SourceMap` tables, `SqlLogicalValidator` (`validate_logical_plan` over empty schemas), `SELECT`/`EXPLAIN` execution, param binding, `FOR VERSION AS OF` rewrite, `SELECT *` system-column hiding, `json ->`/`->>` & `map_concat` & `IN (subquery)` extensions, Parquet zone-map pushdown, cross-ref `"main"."<file>.tlane:<var>" JOIN "exp"."<file>.tlane:<var>"`, virtual `_source` mapping (`LineageId` -> `<file>.tlane:<var>`/hex via `SourceMap`), read-time column alias projections, and all 13 read-only system tables (`jobs`, `refs`, `pins`, `ops`, `calls`, `errors`, `logs`, `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`).
10. **`exec` (~3.5k, deps: `core`, `store`, `sql`):**
    - Owns: **pure** compute-shape state machines (dynamic batching, OOM split/retry backoff, `1->N` prefix reconciliation & invalid-tail rejection, `N->M` bucket checkpointing, `actor` queue bounds, `loop` iteration control, `follow` ±1 Z-set step, per-value cache hysteresis) cleanly separated from the **side-effecting** `OpNode` shell (`Input`, `Sql` -> `sql`, `Union` -> `ChunkAlias`, `Compute` / `Loop` -> `WorkerCall` + `store` I/O, adaptive Arrow reads). Zero OS/net/Python/`rustc` deps.
11. **`coord` (~2.8k, deps: `core`, `plan`, `store`, `sql`, `gc`, `net`):**
    - Owns: **Stage 3** orchestration, live state and subscriptions for one store — loads manifests, runs pure 2-step `plan::derive_keys` → batched existence/eviction/failed-progress probe → `plan::finalize_plan`, serves `Plan` RPC from `ExecutionPlan.report`, and on `Run` checks optional `expected_plan_hash` (`PlanStale` on drift) then executes `ExecutionPlan.stages` directly (re-probing store/tombstones when streaming `WorkVolume::Dynamic` downstream chunks). Splits **pure** `select_node(stage, heartbeats)` ranking from side-effecting worker lease grants (with cross-user subscriber refcounting), single-flight matching-ABI Rust build leases, `pending_uploads`/`skipped_units`/`eviction_epoch` fencing, cluster-wide `store = "auto"` batch-#1 locking, handshake peer tickets, preflight, cancellation (`<2s`), atomic per-branch `refs/` updates + `refs/failed/<run_id>` on mid-run head drift, live `runs/` tailing, 60s stall detection, and owning-`coord` GC scheduling. Zero HTTP or UI deps.
12. **`node` (~2.2k, deps: `core`, `store`, `storage`, `net`, `exec`):**
    - Owns: compute host daemon, isolated worker subprocess pools for **Python** (`uv`, LIFO warm reuse) and **Rust** (`cache/builds/<build_key>` + NVMe), live worker scale/drain, cgroup v1/v2 + process-tree OOM monitor, joint lease+worker RAM budgeting & 80% throttle, `memfd`/CUDA IPC, local NVMe TinyLFU + 256 KiB blob range `BlockCache`, bounded NVMe spooling for `temp` P2P streams, optional read-only FUSE (`mmap`), node-owned `TMPDIR` reaper, and ABI/hardware heartbeats. Plugs real Python/Rust workers into `exec` via `WorkerCall`.
13. **`server` (~2.5k, deps: `core`, `plan`, `repo`, `store`, `storage`, `sql`, `net`, `coord`):**
    - Owns: multi-project control-plane daemon embedding one `coord` instance per store, **bare Git hosting per project** (peer remote alongside GitHub; stores `refs/tl/runs/*` keep-refs), store registry (bucket credentials, overriding/initializing `store.json` region/egress metadata), KEK-encrypted `control/` persistence & recovery state (org tokens, node policies, cross-org shares, wrapped secrets, `active_runs`), scoped token/`MintPartUrls` presigned URL minting, 3-step `push`/`fetch`, join-token minting, configuring heavy `sql` offload through `coord`, and HTTP API serving embedded `ui/` assets (calling `CompilerHook` over `GitVfs`).
14. **`cli` (~1.5k, deps: all Rust crates):**
    - The single static binary wires the existing crates together. Its thin client handles 26 [commands](cli.md), flags, mode selection, local credentials, launchers (detached host, `server`, `node`, `lsp`, `ui`), output formats (JSON, table, CSV, NDJSON) and exit codes. Delegate local Git and compiler work to `repo` and `lang`. Keep store preparation, planning, scheduling, run journals and publication out of command handlers.
15. **Companion Packages (`py/`, `rs-worker/` & `ui/`):**
    - **`py/`:** thin PyO3/FFI `py-ext` (~500L, zero static TLS) + Python worker (`itertools.islice`/`yield from`, unbounded thread pool, FD 1/2 log tagging, CUDA refs) + `Blob`/`Tensor` + minimal client SDK (`open`, `append`/`upsert`/`delete`, `plan`, `run`, `sql`, `status`, `wait`, `cancel`).
    - **`rs-worker/`:** thin Rust op SDK crate (~500L) exposing Arrow `RecordBatch` in/out, `Blob` range reader, and CUDA device refs for plain `pub fn` Rust ops over the exact same `memfd`/Unix worker protocol.
    - **`ui/`:** static HTML/CSS/JS unified Workbench (using Tree-sitter + `tl-lang` tokens for Code view) compiled directly into `server` and `cli ui`.
    - **`editors/`:** `tree-sitter-tlane/` (`grammar.js`, `queries/{highlights,injections}.scm` for `` sql`...` `` SQL injection) plus thin VS Code / Zed / Neovim extension wiring to `tl lsp`.

### Decoupling, Sans-I/O & Optimization Firewall Rules
- **Optimization Firewall.** `coord` minimizes logical round trips by batching probes, scheduling ready work, sharing live state and choosing durability boundaries. `store` and `storage` minimize physical requests through layout, compression, packing, inlining, indexes, caches and write combining. `net` owns transport reuse and multiplexing. `node` owns worker reuse and dispatch. Physical optimizations must leave `lang`, `plan` and `coord` unchanged. Keep `UnitKey` and `ArtifactId` opaque and pass an abstract `LiveObjectGraph` to `gc::plan_gc`.
- **Separate side effects from logic everywhere:** pure decision logic (`lang`, `plan`, `gc::plan_gc`, `coord::select_node`, `exec` state machines) takes plain values and returns plans/decisions with zero I/O, async, or wall clocks; thin imperative shells perform reads, RPCs, uploads, and CAS writes.
- **No horizontal god crates:** every domain owns its types, pure logic, and I/O shell.
- All 5 Layer-1 crates (`lang`, `plan`, `repo`, `storage`, `net`) have zero dependencies on one another (`lang` consumes `&dyn Vfs`; `plan` consumes only `core` data).
- `gc` depends only on `core` + `storage` (zero Arrow/DataFusion); `store` depends only on `core` + `storage` + `arrow`/`parquet` (zero DataFusion or planning logic); `sql` isolates DataFusion cleanly.
- `exec` depends only on `core` + `store` + `sql` (via `WorkerCall`), keeping every execution state machine 100% testable without processes, Python, `rustc`, cgroups, or sockets.
- `server` stays decoupled from `lang` via `CompilerHook` in `core` plugged in by `cli` (reading commits cleanly via `GitVfs::at_commit(git_sha)`).

### Standalone Testability Matrix
Every crate compiles and tests independently (`cargo test -p <crate>`) without pulling in unrelated subsystems:

| Crate | Test Harness / Fakes Used | What Tests Verify Standalone |
| --- | --- | --- |
| `core` | pure Rust unit tests | IDs, `DesiredGraph`/`ExecutionPlan` IR, canonical hashing, error redaction |
| `lang` | `InMemoryVfs` (0 I/O) | Stage 1: TOML/lockfiles, pipeline & `sqlparser`, `.py`/`.rs` ASTs, op hashes, types, cycles, LSP + `semanticTokens` |
| `plan` | plain Rust structs (0 I/O, 0 async) | Stage 2: `resolve_commit`, 2-step `derive_keys`/`finalize_plan`, `lineage_hash`/`snapshot_hash`, `plan_hash`, `WorkVolume::Dynamic` |
| `repo` | temp Git repo fixtures | 1:1 repo boundary (no `../`), `@deps`, `[deps.override]`, `GitVfs::at_commit`, shadow `refs/tl/runs/*`, Git push/keep-refs |
| `storage` | `InMemory` + local temp dir (+ mock HTTP) | multipart, `MintPartUrls` / ETag CAS conflicts, retry & outage cap |
| `net` | loopback sockets + in-proc fault carrier | framing, `memfd`, TLS, credit flow control, relay, keepalive |
| `gc` | plain structs (`plan_gc`) + `InMemory` (`apply_gc`) | JSON blob-ref walk, pins, `break_even_days`, `gc/tombstones/`, orphan grace, `cache/` TTL |
| `store` | `InMemory` `ObjectStore` | `ArtifactId`->physical map, Parquet chunk/edge I/O, 52B (`pack_id == 0`) descriptors, `1->N` index, edits, `fetch`/`push`/`pull` |
| `sql` | `store` on `InMemory` + `plan` | DataFusion SQL, `validate_logical_plan`, params, JSON/map UDFs, cross-ref joins, 13 sys tables |
| `exec` | pure SM unit tests + fake `WorkerCall` | `Sql`/`Union`/`1->1`/`1->N`/`N->M`/`actor`/`loop`/`follow`, OOM split, per-value cache |
| `coord` | pure `select_node` + `store`/`gc`/in-proc `net` | Stage 3: `ExecutionPlan` run, `PlanStale` CAS, single-flight build, `eviction_epoch` fencing, cancel |
| `node` | fake `coord` + Python/Rust stub workers | `uv` & `cache/builds/` pools, cgroups/OOM, NVMe TinyLFU + `temp` spool, range cache, `TMPDIR` |
| `server` | embedded `coord` and real joined nodes | authorized direct calls, zero internal codecs, registry, recovery, 3-step `push`, scoped transfers, HTTP/UI |
| `cli` | built binary, real local host and server | 26 subcommands, `--json`, `wait` exit codes, detached host, `doctor`, one logical submission and live subscriptions |

## 4. Execution & Two-Mode Topology (Local `./.tensorlane` vs. Remote `tl server`)

One `tl` binary serves all three roles. Local mode is a single-machine cluster. Brackets enclose one process. The node link carries leases, completions and events in both modes. Both modes use the same object layout and [service contracts](#2-server-and-coordinator).

```text
Local    [tl <cmd>] <--host.sock--> [host: coord <--> node]
                                             |          |
                                             +-- disk --+

Hosted   [tl <cmd>] <--HTTPS/TLS--> [tl server: auth -> coord] <--TLS--> [tl node]
                                                          |                  |
                                                    refs / commits     chunks / blobs
                                                          +----- bucket -----+
```

### How Modes Work (Zero Pipeline Changes Between Modes)
- **Mode selection:** `cli` picks the mode strictly from `--store <path|remote:proj>` / `TL_STORE` (`./.tensorlane` default or `<path>` → Mode A; `<remote>:<project>` or `https://...` → Mode B). Both speak the exact same `coord` RPC interface; laptops never specify raw `s3://` `--store` URLs or hold raw bucket write/delete keys.
- **Detached local host (Mode A):** opening `./.tensorlane` auto-spawns a lightweight detached daemon (`flock` on `<store>/host.lock` acquired before `unlink`/`bind` `host.sock`, auto-exits after 60s idle with 0 clients) so a short foreground CLI command exiting never kills concurrent `run` or `ui` sessions; on daemon crash, running jobs fail and the next opener reclaims `host.lock`.
- **Lazy zero-copy remote reads (`tl fetch` into Mode A):** `tl fetch <remote:proj> [branch]` downloads `refs/remotes/<remote_hash>/<branch>.json` (~16 KB) from `tl server` into `./.tensorlane` (plus Git tracking refs when fetched) and records `origin_stores` so `sql`/`plan`/`run` stream upstream chunks zero-copy via presigned range GETs into local NVMe TinyLFU keyed by `(store_uuid, object_hash)`, while writing new checkpoints/metrics/commits strictly to `./.tensorlane`. Opt-in `[deps]` `store = true` resolves via configured `tl server` registry (or local `host.sock` RPC via `[deps.override]` during Mode A 2-repo dev). `tl pin <remote:proj>:<file>.tlane:<var>` / `tl pin <commit> --store <remote:proj>` pins commits/paths via `tl server`.
- **Remote coordination (Mode B).** Each remote store has one owning `coord` instance inside `tl server` (zero S3 `leases/*.json`, zero `gc/lock.json`). Multiple users run and push against the same server safely: `coord` deduplicates identical *in-flight* work (with subscriber refcounting on cancel), fails concurrent same-branch mid-run head drift deterministically to `refs/failed/<run_id>` so chunks aren't wasted, persists `active_runs` in `control/` across restarts, runs GC inside the same owning `coord` after the `>=1h` orphan grace window (only `tl server` ever calls `DeleteObjects`), and fences active nodes via `pending_uploads`/`skipped_units`/`eviction_epoch`.
- **Direct S3/R2/GCS data transfers.** Laptops hold only a user org token (`tl auth login https://...`); `tl server` mints short-lived scoped tokens / per-part presigned URLs (`MintPartUrls`) directly to `node`s and Mode B `push` (`PlanPush` → direct S3 PUT → `CommitPush`), so bulk Parquet/blob bytes never bottleneck `tl server`.

### Multi-Store & Git Sync Invariants
- **Strict self-containment:** durability (`"local" | "durable"`) is auto-inferred from local `path` vs `tl server` cloud store (or overridden in `store.json` + managed via `tl gc --config`) — a commit in a `durable` store must never reference chunks or blobs in a `local` store.
- **Per-store GC:** garbage collection runs independently inside each store's owning `coord` (zero cross-bucket locks, configured in `<store>/store.json`, excluding external `origin_store` chunks from local GC budget/deletion).
- **Explicit read-only upstream links:** remote `fetch` pointers and `[deps]` stores are strictly read-only, resolve `@dep` commits by matching `base_git_sha == tl.lock.sha` (latest clean succeeded commit on dep's branch), pin resolved remote commit IDs in `origin_stores`, and stream through local NVMe LRU.
- **Deduped `push` / `pull`:** `push` transfers missing local/reachable chunks, blobs, and commits (failing loudly if promoting to a third server that lacks an unpulled `origin_store` unless chunks were pulled locally first, and rewriting destination self-contained refs); `pull --slice` writes a new local input commit so sliced outputs never collide with full commits.
- **Strict 1:1 Run-to-Git commit (`1 tl run = 1 new git_sha`, `git commit != run`):** `tl server` is also a Git server alongside GitHub `origin` (for PRs/code review):
  - Every `tl run [-m "<msg>"]` creates a brand-new unique Git commit under `refs/tl/runs/<run_id>` (parent = `HEAD`, never mutating `HEAD`/branches) **even when the working tree is clean** (`dirty_worktree = false` on clean tree, `true` with `.gitignore` + `<=10 MiB` guard when dirty), and records both `git_sha` and `base_git_sha` (`HEAD`). Remote `tl run --store <remote:proj>` pushes `refs/tl/runs/<run_id>` to `tl server` without touching shared Git branches.
  - **Merge/rebase/reset safety:** Cache keys (`op_hash`, `lineage_hash`) ignore `git_sha` and Git branch names (`git merge`/`rebase`/squash never nuke cached data); live Tensorlane commits keep `refs/tl/runs/*` pinned so `git gc` or `git push -f` never deletes referenced code; deleting Git branches never deletes `.tensorlane` data and vice versa; `[project].require_clean_git_refs` rejects dirty runs (`dirty_worktree == true`) and `[deps.override]` on `main`/`v*`.
- **Cross-cloud egress warning:** `Plan` warns loudly when a fetched/`@dep`/external input location and target `--store` (`store.json` `provider`/`region` or server registry) sit in different cloud providers or regions.

## 5. Three-Stage Pipeline: Code -> `DesiredGraph` -> `ExecutionPlan` -> Side Effects

Logic and side effects are strictly separated into **3 explicit stages** so `Plan` and `Run` can never drift:
- **Stage 1 (`lang`, pure):** Pipeline code → **`DesiredGraph`** (*what should exist* — total DAG of uniform `OpNode`s + `ActorSpec`s, 0 store knowledge).
- **Stage 2 (`plan`, pure 2-step Sans-I/O):** `plan::derive_keys` → 1 batched store/eviction/failed-progress probe in `coord` → `plan::finalize_plan` → **`ExecutionPlan`** (*what needs to run & on what data*, with `plan_hash` CAS guard and `WorkVolume::{Exact, Dynamic}`, 0 I/O inside `plan`).
- **Stage 3 (event-driven execution).** `Plan` returns the report and hash. `Run` checks any `expected_plan_hash` (`PlanStale` on drift) and dispatches ready work from `ExecutionPlan.stages`. Nodes run independently and return output handles. Completions and committed chunks unlock dependent work immediately. Bounded background tasks perform I/O. A slow job, upload or subscriber must never block unrelated ready work, cancellation or status. See [dispatch and completion](performance.md#dispatch-and-completion).

```text
  STAGE 1 — "What SHOULD exist" (PURE full-repo pass: `lang` over `&dyn Vfs`, 0 store/git/DataFusion/Python/`rustc` runs)
    all repo `.tlane` + `tl.toml` + lockfiles + SQL (`sqlparser`) + in-repo `.py`/`.rs` ASTs (`GitVfs::at_commit`)
      ├──► `DesiredGraph` (1 or `N` independent/connected graphs; `LineageId` = H(op, inputs) ONLY — zero `let` names!)
      └──► `SourceMap` (ephemeral in-RAM `(file, var) <-> (NodeId, Option<PortId>)`; never persisted in store/commits)
                │
                ▼  (Stage 2 step 1: `plan::derive_keys` -> 1 batched `store` probe for existence/eviction/failed)
  STAGE 2 — "What NEEDS to run & on what data" (PURE Sans-I/O: `plan`, 0 I/O, 0 async, 0 clocks)
    `plan::resolve_commit(manifest)` / `plan::finalize_plan(derived, probe, input_snapshots, pricing)`
      ──► `ExecutionPlan { plan_hash, resolved: ResolvedGraph, stages: Vec<StageWork>, report }`
                │
        ┌───────┴───────────────┬───────────────────────┬───────────────────────┐
        ▼                       ▼                       ▼                       ▼
  SQL (`sql`)             Plan (`coord`)          Run (`coord` — STAGE 3)  UI (`server`)
  maps `SourceMap`        returns `report`        checks `expected_plan_hash` renders nodes
  names -> `resolved`     + `plan_hash`           & executes `plan.stages`   + `SourceMap`
  in DataFusion           (0 writes, 0 locks)     (in-flight tracked in coord) status & diff
                                                        │
                                                        ▼
  STAGE 3 — Side-Effecting Execution (`exec` on `node` + `store`)
    • `Sql`     -> `sql` (DataFusion) -> `Masks` or `Chunks`
    • `Union`   -> zero-copy `ChunkAlias` (0 bytes written; virtual `_source` = writer `LineageId`)
    • `Compute` -> optional per-value probe -> `WorkerCall` -> Python or Rust worker
    • `Loop`    -> encapsulated iteration driver -> `Checkpoints` + final `Chunks`
    Nodes write outputs directly -> coord receives handles -> store persists manifest + conditional ref update
    (re-resolves and streams `WorkVolume::Dynamic` downstream nodes chunk-by-chunk as upstream commits)
```

```rust
pub struct DesiredGraph {                        // STAGE 1 output (ZERO `let` variable names!)
    pub nodes: BTreeMap<NodeId, OpNode>,         // `NodeId = LineageId` (H(op, slot inputs)); cycles inside `Loop`
    pub actors: BTreeMap<ActorId, ActorSpec>,    // stateful RPC services (keyed by op_hash; separate from OpNodes)
}

pub struct PortRef {
    pub row: InputRef,                           // node and optional output port
    pub columns: BTreeMap<String, InputRef>,     // each input may also select a column ordinal
    pub schema: Schema,                          // display names belong to this projection
}

pub struct OpNode {
    pub id: NodeId,                              // content-addressed `LineageId`
    pub kind: OpKind,
    pub inputs: BTreeMap<SlotKey, InputRef>,     // slot-tagged (pos/kw for Compute, $in0.. for Sql, pos 0.. for Union)
    pub actors: Vec<ActorId>,                    // stateful RPC actors referenced (orders `WorkKind::Actor` first; `deterministic` flag controls caching)
    pub outputs: BTreeMap<PortId, Schema>,       // multi-port (single port, destructured cols, or multi-type yields)
    pub op_hash: Hash,                           // canonical AST/SQL/crate + lockfile deps + constructor args
    pub persist: PersistMode,                    // Stored | Ephemeral (`temp`) | Auto (`Stored > Auto > Ephemeral` on shared `NodeId`)
    pub hints: TuneHints,                        // resolved `.tlane` `tune` hints (stripped from `op_hash` & `lineage_hash`)
}

pub enum OpKind {
    Input(InputSpec),                           // Version { source: TargetPort, reference: String }
    Sql(SqlSpec),
    Union,
    Compute { shape: ComputeShape, runtime: Runtime, call: Box<CallSpec> },
    Loop { body: Box<DesiredGraph>, stop_cond: Option<String>, max_iters: Option<u32>, bindings: LoopBindings },
}

// Only `store` maps logical artifact IDs to physical paths and packing layouts.
pub enum UnitKey { Chunk(Hash), Global, Bucket(BucketKey) }
pub struct ArtifactId(pub Hash);
pub type ResolvedUnits = BTreeMap<(Option<PortId>, UnitKey), ArtifactId>; // reject duplicate keys on decode

pub struct TargetPort {
    pub node: NodeId,
    pub port: Option<PortId>,                   // None = default/row; expanded from <table>, <table>.<col>, or <table>[Port]
}

pub struct ExecutionPlan {                       // STAGE 2 output ("what NEEDS to run & on what data")
    pub plan_hash: Hash,                         // BLAKE3(target_closure_subgraph, base_ref/commit, eviction_epoch, input_snapshots, targets, cache, stages)
    pub resolved: ResolvedGraph,
    pub stages: Vec<StageWork>,                  // exact topological worklist executed directly by `Run`
    pub report: PlanReport,
}

pub struct ResolvedGraph {
    pub nodes: BTreeMap<NodeId, ResolvedNode>,       // EVERY OpNode (Input, Sql, Union, Compute, Loop)
}

pub struct ResolvedNode {
    pub canonical_op_hash: Hash,                 // post branch-scoped `keep_map` union-find
    pub lineage_hash: Hash,                      // chunk-independent: BLAKE3(canonical_op_hash, slot_tagged_input_lineages)
    pub snapshot_hash: Hash,                     // chunk-dependent:   BLAKE3(lineage_hash, ordered_input_chunks_with_writers_masks_overlays)
    pub ready: ResolvedUnits,                    // opaque `(port, UnitKey) -> ArtifactId` already present in `store`
    pub state: NodePlanState,                    // Cached | New | Partial { reasons } | Stale { reasons }
}

pub struct PlanRequest {
    pub graph: DesiredGraph,                     // full-repo N-graph forest compiled by `lang`
    pub targets: Vec<TargetPort>,                // explicit `<file>.tlane[:target]` or preset resolved via `SourceMap`; planner walks ONLY target closure
    pub branch: Option<String>,
    pub from_ref: Option<String>,                // seeds new branch from local/remote ref (`--from`)
    pub follow: bool,                            // incremental live stream mode (`--follow`)
    pub retry: Option<RetrySpec>,                // `tl retry [run_id] [--only-errors] [--filter]`
    pub cache: Vec<CacheRule>,                   // parsed from `--cache "<KEEP|UNKEEP|REFRESH|UNREFRESH ...>"` via `SourceMap` + DataFusion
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
    pub work: WorkKind,                          // Chunked(Vec<ChunkVersion>) | Dynamic | Source | Bucketed | Loop | Actor | LiveStream
    pub volume: WorkVolume,
    pub mask: MaskSpec,                          // None | Hash(Hash) | PushdownSql(Vec<SliceAction>)
    pub row_filter: RowFilter,                   // All | OnlyFailedRows | RetrySql { predicate, only_errors }
    pub checkpoints: BTreeMap<BucketKey, CheckpointRef>,
}
```

Each stage carries its own ordered SQL actions. For each row the last matching `Refresh` or `Unrefresh` wins. A whole-table clear can remove a flat overlay during planning. Generators also need a stage to restore saved parent ranges. Retry filters intersect with `only_errors` when both are supplied.

## 6. Scheduling, P2P Routing, Direct Uploads, SQL Strategy & Economics

### Job Scheduling & Placement (`coord` + `node`)
- Each `node` heartbeats live capabilities + ABI (`region`, `labels`, `abi_tuple`, `free_cpu`, `free_gpu`, `free_ram`, `free_disk`, `warm_ops`, `nvme_warm_chunks`, `peer_addr`, `can_build_rust`).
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
                                         └─ NAT/firewall fallback: outbound producer tunnel via `server`
  Durable cold data (node <-> R2/S3) ──► direct HTTP/2 range GET/PUT    (scoped tokens / `MintPartUrls`)
```

- `temp` intermediates, `follow` live streams, and `actor` calls route P2P `node <-> node` (0 object-store PUTs); `temp` producers spool bounded chunks on local NVMe until downstream commits (replaying upstream + re-dialing producer ticket only if the producer dies).

### Direct Upload Pipeline (`node` -> Object Storage)
Nodes stream outputs directly to object storage. For remote writes, the server mints scoped credentials for the lease. The coordinator publishes metadata after the uploads succeed.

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
                                                   ▼ (small JSON receipt + `pending_uploads`/`skipped_units` check)
                                             `coord` (inside `tl server` or the local host)
                                                   │
                                                   ▼ (only AFTER all data PUTs succeed)
                                      1. PUT `commits/<commit_id>.json` (immutable, transitive `blob_refs`)
                                      2. Atomic ref update `refs/heads/<branch>.json` (`refs/tl/runs/<run_id>` Git keep-ref)
```

- **Crash & GC safety:** a killed `node` leaves at most unreferenced orphans reaped after `>=1h` orphan grace window; `pending_uploads` registered before large writes protects >1h uploads/pushes, `skipped_units` registered against `eviction_epoch` before freeing RAM protects `HEAD` dedup, and `apply_gc` writes `gc/tombstones/<epoch>.json` *before* `DeleteObjects`. Only `tl server` (or local `host.lock` owner) holds `DeleteObjects` keys.
- **Observability & per-value cache:** `data/runs/<run_id>/{calls,errors,logs}/<seg>.parquet` and `cache/index/<op_hash>/<shard>/<seg>.parquet` write immutable append-only segments (with live in-memory tailing in `coord`).

### SQL & Format Strategy (Embed DataFusion, Plain Parquet)
- Embed `datafusion` in `sql` rather than reimplementing SQL; use plain `parquet` in `store` so every file is natively readable by DuckDB, Polars, PyArrow, and Spark.
- Do not build a second SQL engine in `exec` or a second SQL typechecker in `lang`: `lang` uses `sqlparser` for syntax/DDL/column/`temp` checks, injected `core::SqlLogicalValidator` (`sql::validate_logical_plan`) checks complex SQL expression return types with 0 I/O, and `exec` delegates SQL `OpNode` evaluation to `sql` (adding per-chunk `Masks` and incremental append/Z-set reuse).

### Unified Price-Based Caching & Eviction Policy
One cost model (`break_even_days = recompute_usd / (output_gb * storage_usd_per_gb_day)`) governs all 4 economic decisions:
1. **Plan time (`plan`):** estimates `$` cost of stale stages before execution (`None` on cold ops with no history or `cost_per_1k_rows`).
2. **Write time (`exec` on batch #1):** warns (or auto-routes ephemeral when `store = "auto"`) on non-target, single-consumer, non-SQL intermediates with `>1 MiB/row` and `break_even_days < 1`.
3. **Index & NVMe tiering (`exec` + `node`):** enables per-value indexing in `cache/index/` only above the latency threshold (with 2-batch hysteresis); NVMe TinyLFU retains highest `(reuse × remote_fetch_cost)` chunks.
4. **GC time (`gc`):** outside protected `refs/` roots + commit-inlined `blob_refs` (`LiveObjectGraph`), evicts lowest `break_even_days` objects first until within `max_storage` or `min_break_even` (`cache/` uses separate TTL/LRU eviction).
