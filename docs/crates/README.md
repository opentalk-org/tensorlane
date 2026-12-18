# Crate ownership

**This is the target design.** The [generated API and dependency graph](../api.md#crate-dependencies) lists the current public signatures, source locations and reverse imports of the workspace libraries and standalone bindings. See [process boundaries](../architecture.md#process-boundaries) for deployment and [storage](../storage.md) for the transactional model.

| If you are changing… | Start here | Keep out |
| --- | --- | --- |
| The meaning of a pipeline | [lang](#tl-lang) and [graph](#tl-graph) | Storage, jobs and runtime versions |
| Which work can be reused | [plan](#tl-plan) | Data reads and worker placement |
| How to answer metadata questions | [store](#tl-store) using [catalog](#tl-catalog) records | Cache policy and job events |
| Durable catalog, versioned files and recovery | [store](#tl-store) over [storage](#tl-storage) | Scheduler policy and authorization decisions |
| What runs where and when | [coord](#tl-coord) | Per-row state and worker processes |
| How one assignment runs | [node](#tl-node) and [exec](#tl-exec) | Publication and branch resolution |
| Python argument and result conversion | [python](#tl-python) inside the worker | Placement, retries and durable state |
| A user operation | [api](#tl-api), its owner and [cli](#tl-cli) | A second server-to-owner protocol |

## Target imports

Each row lists **all direct production dependencies inside the workspace**. Import names omit `tl-`. An empty row permits no workspace dependency. Click a package for its input, output and I/O contract. The [current map](../api.md#crate-dependencies) remains the reference for the existing manifests.

| Package | Direct workspace imports |
| --- | --- |
| [tl-core](#tl-core) | — |
| [tl-source](#tl-source) | `core` |
| [tl-graph](#tl-graph) | `core` |
| [tl-run](#tl-run) | `core` |
| [tl-api](#tl-api) | `core`, `run` |
| [tl-work](#tl-work) | `core`, `graph`, `run` |
| [tl-catalog](#tl-catalog) | `core`, `graph`, `run`, `work` |
| [tl-job](#tl-job) | `core`, `api`, `graph`, `run`, `work` |
| [tl-lang](#tl-lang) | `core`, `source`, `graph` |
| [tl-plan](#tl-plan) | `core`, `graph`, `run`, `work`, `catalog` |
| [tl-gc](#tl-gc) | `core`, `run`, `catalog` |
| [tl-python](#tl-python) | — |
| [tl-exec](#tl-exec) | `core`, `graph`, `run`, `work` |
| [tl-sql](#tl-sql) | `core`, `api`, `graph`, `run`, `work` |
| [tl-repo](#tl-repo) | `core`, `source`, `run` |
| [tl-storage](#tl-storage) | `core` |
| [tl-store](#tl-store) | `core`, `graph`, `run`, `work`, `catalog`, `storage` |
| [tl-net](#tl-net) | `core` |
| [tl-coord](#tl-coord) | `core`, `api`, `source`, `graph`, `run`, `work`, `catalog`, `job`, `repo`, `lang`, `plan`, `store`, `sql`, `gc` |
| [tl-node](#tl-node) | `core`, `source`, `graph`, `run`, `work`, `job`, `repo`, `store`, `sql`, `exec`, `net` |
| [tl-server](#tl-server) | `core`, `api`, `run`, `job`, `repo`, `storage`, `store`, `net`, `coord` |
| [tl-cli](#tl-cli) | `core`, `api`, `run`, `source`, `repo`, `lang`, `sql`, `net` |
| [tl](#tl) | `cli`, `server`, `node` |

The proposal adds `tl-api` and extends the local `tl` launcher to start services. It retains `tl-catalog` for immutable facts so executing a stage requires no dependency on planning probes. The client drops from 15 imports to eight. Assembly moves to the processes that own each operation.

| Measure | Current manifests | Target including launcher |
| --- | ---: | ---: |
| Libraries, including the Python extension | 21 | 22 |
| Executables | 1 | 1 |
| Direct workspace imports | 76 | 93 |
| Longest dependency path, packages counted | 7 | 8 |

One longest target path is `tl → server → coord → plan → catalog → work → graph → core`. These are build dependencies. Each store submission makes one call from the client to the host. The server calls the coordinator directly. Measure [provider requests and serial waits](../requirements.md#measurements-by-boundary) separately.

**How to read a boundary.** An import permits naming public types. A live handle supplies authority. For example, `node` imports `store` for an assigned reader and writer. Only the project owner holds a publication handle. Keep public signatures in `lib.rs`, name imported types explicitly and keep implementations private. Preserve the distinction between an available trait and a working provider in the [evidence checklist](../requirements.md).

## Source and computation

### tl-core

[Current API](../api.md#tl-core). Keep `Error`, `Result`, ordered collections, hashing and repository-relative path validation. Inputs are ordinary values. Results are validated paths, digests or redacted errors. No I/O. Both source loading and target selection use `repo_path`. Putting it in `source` would give the planner access to `Vfs`.

### tl-source

[Current API](../api.md#tl-source). `Vfs` exposes a single immutable listing and reads repository-relative bytes from that view. `InMemoryVfs` supplies the same contract from memory. The repository adapter handles Git, visibility and filesystem access. The compiler can read an assigned snapshot without gaining checkout, write or transfer operations.

### tl-graph

[Current API](../api.md#tl-graph). Own schemas, invocation and loop descriptions, `LineageId`, anonymous port references and the rules for inserting nodes. `Compilation` pairs `DesiredGraph` with the local `SourceMap`. Only the graph is serializable. Keep artifact IDs, worker assignments, parser trees and I/O outside this library.

### tl-lang

[Current API](../api.md#tl-lang). `Frontend::compile(&dyn Vfs) → Result<Compilation>` checks one snapshot with a supplied schema validator. Both the offline client and the owner bind the same SQL validation function. Editors take checked names from `Compilation.names`. Formatting and code generation return content to the caller. No ambient filesystem, Git, catalog or worker access.

### tl-repo

[Current API](../api.md#tl-repo). Resolve a working tree or exact revision and dependency pins to a `Vfs`. Capture one distinct `GitRun` per run, retain its revision, transfer Git objects and release a checked keep-ref. This crate owns Git, working-tree and remote I/O. Support protected Git revisions at [backup watermarks](../storage.md#recovery-and-migration) and verify them before release. Give a node only the assigned revision and pins. Source policy belongs to the project.

The [Git integration checklist](../requirements.md#git-integration) tracks the remaining work for the CLI, project service, nodes and store owner.

## IDs, snapshots and work

### tl-run

[Current API](../api.md#tl-run). Keep `RunId`, `CommitId`, `StoreId`, `ArtifactId`, `GitRevision`, `GitRun` and `RunRef`. These identify a run, its source and its data. Validate values without opening Git or storage. A run record is provenance. It cannot authorize the caller or decide retention.

### tl-work

[Current API](../api.md#tl-work). Describe logical reads, executable stages and their results. Keep `UnitKey`, `ChunkVersion`, overlays, checkpoints, `StageWork`, work kind and volume, filters, `Scan`, `Destination`, `UnitReceipt` and measured telemetry. `UnitReceipt` binds shared execution, dependencies, attempt and [all-port coverage](../storage.md#output-completion) to a map of `PortReceipt` values. Coverage carries order and routes. Each port carries a count, artifact, offsets and optional blob root. Keep logical scopes independent of frames and files. Use checked 64-bit logical counts and ranges. Page work and receipt details under byte limits. No object keys, jobs, catalog probes or I/O.

### tl-catalog

[Current API](../api.md#tl-catalog). Keep this crate as **read-only metadata values** shared across decision and provider code. A resolved table refers to `work` chunks. A resolved node records versions, available units and reasons. A borrowed `BaseSnapshot` exposes only planning fields. `ProbeSpec` and its answers describe one metadata exchange over projected roots, completion summaries, availability generations and sparse exceptions. Replace the fully resident `LiveObjectGraph` with inventory snapshot IDs and bounded pages of logical references. No provider traits, SQL sessions, retention algorithm or full manifest.

The direction `catalog → work` matters. A planner consumes both. A worker can name its units and receipts without importing the catalog. The trade-off is that both `gc` and `plan` can name inventory and probe records. Their functions receive only the facts they need.

### tl-plan

[Current API](../api.md#tl-plan) · [Preparation](../runtime.md#preparation) · [Regression tests](../../crates/tl-plan/tests/invalidation.rs)

| Entry point | Receives | Returns |
| --- | --- | --- |
| `PlanRequest::bind` | Compilation, selectors, branch, optional cache text and optional archived compilation with its base | Request with anonymous targets and ordered cache rules |
| `derive_keys` | Request and pinned base | Opaque continuation borrowing the base and one `ProbeSpec` |
| `finalize_plan` | Continuation, probe answers, input snapshots and pricing | `ExecutionPlan` with resolved versions, selected graph, ordered stages, report and admission hash |
| `resolve_historical` | Archived base, recompiled graph and mutable source map | Borrowed node index and names rebound in place |

The owner performs catalog I/O between the two planning calls. The planner has no source, store or job dependency. `ExecutionPlan.active` identifies the full graph for publication. Its executable graph contains only selected work. The probe types currently live in `tl-work` pending the [catalog split](#tl-catalog). [Version checks](../../crates/tl-plan/src/planning/versions.rs) bind projections and replay facts. [Reuse decisions](../../crates/tl-plan/src/planning/decisions.rs) propagate logical versions forward and trace demand backward from selected ports. [Scheduling](../../crates/tl-plan/src/planning/schedule.rs) emits required work and retained execution references. The [admission hash](../../crates/tl-plan/src/planning/fingerprint.rs) includes the destination generation and owner term.

### tl-job

[Current API](../api.md#tl-job). Own capacities, heartbeats, leases, assignments, worker events and the two interfaces `Dispatch` and `WorkerEvents`. Validate the assigned revision, units, sequence and receipt scope. Today a compute assignment carries one operation and its work. Support a validated group of compatible operations with per-operation grants and receipts. Distinguish unresolved prerequisites from an admitted channel with unknown final length. A separate [read-only query assignment](../runtime.md#sql-execution) uses typed query parameters and scoped scan grants. Node and host adapters perform transport. No scheduler, full plan or provider in this crate.

## Data access and execution

### tl-storage

[Current API](../api.md#tl-storage). Providers operate on physical keys, ranges, versions and upload parts. They return bytes, metadata and conditional write results. Separate read, write, multipart and exclusive delete capabilities. Stream immutable uploads and verify versions and ranges. Keep Lance, Arrow and Parquet layout, graph semantics, refs and eviction decisions outside providers.

### tl-store

[Current API](../api.md#tl-store). Own the catalog **provider**, immutable manifests, refs, pins, transfers, edits, artifact layout and maintenance. Answer a probe against one captured base, stream a requested scan and return a `PortReceipt` for each persisted destination. Validate complete units and referenced pages before publication. Only the owner can publish conditionally or reclaim under a fence. Keep job events, planning algorithms and retention policy outside the store.

Implement the [transactional catalog](../storage.md#layout) in this crate. Pair SQLite WAL with disk or R2 for local durability. Use synchronously replicated PostgreSQL for durable hosting. Persist shared metadata pages, terms, ref generations, inventory, accepted progress, grants and protections. Commit headers and destination moves atomically. Support verified export, restoration, legacy import and migration from SQLite to PostgreSQL without rewriting R2 objects. Map immutable logical artifacts to Lance extents, Arrow maps, state, telemetry and generation-checked blob ranges. Preserve `CommitManifest` as a logical view over immutable roots. Supply [bounded pages](../storage.md#bounded-metadata) to history, scans, transfers and GC. Store durable traversal progress and generation-specific deletion records.

### tl-gc

[Current API](../api.md#tl-gc). Replace the whole-graph input and unbounded removal set of `RetentionPolicy::plan_gc` with pure steps over bounded inventory pages, protected roots, active runs, policy and supplied time. Return traversal requests, candidate batches and Git release candidates. Preserve global budget order and exclude foreign bytes. The owner drives scratch I/O and translates candidates into store-owned removal batches for [fenced application](../runtime.md#reclamation). The store never imports `tl-gc`. No clock reads, storage handles, Git calls or deletion in this crate.

### tl-sql

[Current API](../api.md#tl-sql). Schema validation maps a normalized SELECT and input schemas to an output schema with no I/O. Pipeline evaluation takes `SqlSpec` and ordered Arrow streams. Interactive queries take `api::Query`, owned bindings for authorized versions and a lazy `work::Scan` callback. Return a bounded Arrow stream. Verify [whole-plan eligibility](../runtime.md#sql-execution) for incremental evaluation and propagate predicate, selection and overlay visibility together. No catalog provider, checkout, writer or mutable ref lookup.

### tl-exec

[Current API](../api.md#tl-exec). `Machine::step(InputEvent) → actions` is pure. A driver interprets actions for a borrowed `Task` using assigned streams, an ordered SQL view, worker calls and progress reporting. It returns a `Report`. No job identity, lease, selection of physical locations or store handle. Request a worker session only for steps that invoke user code. Drive independent slot continuations, detach, release and EOF. Validate parent coverage, route identity, sampled versions and [checkpoint continuity](../runtime.md#checkpoints-and-replay) across retries.

### tl-python

[Source](../../crates/tl-python/src/lib.rs) · [Worker protocol](../runtime.md#native-python-worker) · [Build and test](../requirements.md#python-worker). The Python worker imports `tensorlane_native` from the `tl-python` wheel. This standalone PyO3 crate has its own Cargo lockfile and no internal crate imports. Only worker environments need this wheel. No other crate should link Python.

Consume bound Arrow slots and output schemas. Own native row calls, lazy projections, key grouping, synchronous iterator consumption, value validation, Arrow builders and IPC encoding. The Python adapter resolves imports, classes, annotations, async tasks, actor state hooks and the control socket. The node owns the worker session. The execution driver owns logical call identity, progress and recovery. Capture mutable yields before advancing and flush the first item promptly. Keep the worker’s in-memory grouping bytes local. Durable identities use the versioned storage codec.

### tl-net

[Current API](../api.md#tl-net). Connect peers and carry bounded frames, cancellation and credit over local or remote transports. Endpoints own typed request and job codecs. The transport has no dependency on client operations, jobs or the scheduler. Same-process calls pass Rust values directly. Use [scoped pools](../runtime.md#connection-reuse-and-parallelism) to reuse authenticated sockets and carry independent streams over one or several TCP connections. Support authenticated relay fallback. Enforce [frame and byte limits](../runtime.md#credit-and-window-sizing) per stream and per pool. Releasing a buffer returns credit only.

## Operations and processes

### tl-api

**Proposed library.** Define the typed request and response values shared by clients and handlers. Keep selections, query parameters, plan summaries, status and subscription events here. Use public IDs from `run`. Exclude credentials, trusted callers, Git capture records, jobs, physical paths, provider handles and full plans. Arrow streams remain streams. No transport, dispatcher or I/O.

For example, `Project::plan` takes a trusted caller and the public selection, revision and preconditions. It projects the internal plan into public estimates, reasons, volumes and hash once. The server returns that same summary. No client can submit a `PlanRequest` or an `ExecutionPlan`.

| Target call inside the host | What leaves the owner | What the owner retains |
| --- | --- | --- |
| `project.plan(&caller, selection)` | Public plan summary | The owner discards the preview plan after summarizing it. |
| `project.run(&caller, submission)` | Run ID and subscription | Verified revision, expected head, plan, leases and journal |
| `project.sql(&caller, query)` | Result schema and lazy Arrow stream | Authorized immutable bindings and read protections until stream close |
| `project.gc(&caller, request)` | Preview or cleanup result | Active protections, inventory cursor and authority to apply a fenced deletion |

These are independent calls. A run requires no preview. Reject undeclared fields and opaque option maps. Stream events and Arrow data through the original session.

### tl-coord

[Current API](../api.md#tl-coord). One `Project` per store owns authorization of resolved resources, source checks, compilation, preparation, query binding, placement, accepted events, publication and GC admission. It holds scoped providers and calls them directly. A preview returns a summary. A run returns a subscription. SQL returns a protected stream. The scheduler and `select_node` take facts and return decisions without I/O.

Capture one immutable base for binding and probing. Hold the fenced owner term. Apply [cost policy](../runtime.md#cache-and-cost) within hard constraints, reserve stream capacity and distinguish speculative work from publishable receipts. Keep the continuation and executable plan inside the owner. Enqueue independent assignments without waiting for completion. Journal accepted events, then notify subscribers and release ready work. A blocked provider must leave status, cancellation and unrelated work responsive. See [admission and completion](../runtime.md#admission-and-completion).

### tl-node

[Current API](../api.md#tl-node). Bind feedback before the first heartbeat. Admit assignments for the correct lease and revision. Stage the scoped snapshot, own worker pools and IPC, supply `exec` with data streams and worker sessions, then report sequenced progress and completion. Validate grants for direct storage and peer I/O. Budget memory across workers, queues, shared buffers, GPU staging, spool and uploads. Co-locate compatible calls and overlap fan-out with durable writes. No scheduler, branch publication, deletion or unrestricted repository handle.

### tl-server

[Current API](../api.md#tl-server). Host both the detached local session and the team session. Authenticate, authorize, select the project, call its method with the trusted caller and decoded arguments, then return its result. Own the registry, recovery startup, upload grants and joined node connections. Fence a previous owner and reconcile the [protected recovery point](../storage.md#recovery-and-migration) with surviving nodes before admission or GC. No duplicate command enum, internal RPC, compiler hook or implicit fallback worker.

### tl-cli

[Current API](../api.md#tl-cli). Parse arguments, resolve local settings and credentials, run offline source tools, submit public operations and render responses. CLI flags, terminal formatting and timeout exit codes stay local. The client can write generated files or acquire a repository snapshot. Store operations go through the selected session. No owner, worker pool, maintenance handle or planner.

### tl

The [launcher](../../crates/tl/src/main.rs) runs the local repository tools with the `tl-cli` assembly feature disabled. The proposed service launcher will select the client, detached local host, team server or joined node role. Pass an embedded node endpoint to the local host at startup. The team host binds joined endpoints. The launcher owns process startup and shutdown. Its handlers live in the libraries above. See [the deployment paths](../architecture.md#process-boundaries).

## Where the existing types go

Move declarations and callers together. Keep each shared type defined once. The [generated index](../api.md) describes the source side of each move.

| Today | Target | What crosses the boundary |
| --- | --- | --- |
| `run::Caller` | `coord` | The server binds an authenticated principal and store. Resource policy is installed at startup. |
| `run::{LiveObjectGraph, LiveArtifact}` | `catalog` | Paged inventory facts supplied by the store, including the snapshot and observed epoch. |
| `run::{Eviction, Retention, GcPlan}` | `gc` | Pure policy and bounded candidate batches replace a single removal set. |
| `run::Reclaimed` | `store` | Actual cleanup result. The owner retains the proposed Git releases until cleanup and a liveness recheck succeed. |
| `work` snapshot and probe records | `catalog` | `BaseSnapshot`, `KeepMap`, `Resolved*`, `NodePlanState`, `Reason`, `ProbeSpec`, `ProbeResult`, `TableRoot`, `Completion`, `Changes`, `Observations`, `Origin`, `ExternalSource`, `InputSnapshots` and `Pricing`. |
| `catalog` provider and durable records | `store` | `Scoped`, `Catalog`, `PlanningBase`, `CommitManifest`, refs, pins, `Head`, publication, transfers and edits. The provider lends a narrow base to the planner. |
| `catalog::CatalogView` | `sql` | The owner binds allowed names, versions, schemas and scans and holds the read protection for the stream lifetime. |
| `catalog::{Query, Parameters, Scalar}` and `cli::{Target, Selection}` | `api` | Typed user input. Paths are repository-relative. Cache text stays ordered. |
| `coord::{RunState, Status, PlanSummary}` | `api` | Public outcomes and estimates. Replace internal `PlanReport`, graph, state and work types with the public fields the client needs. |
| `coord::Dispatch` and `node::WorkerEvents` | `job` | Assign and cancel in one direction, heartbeat and report in the other. The owner accepts events before journaling. |
| `cli::project` and `server::SourcePolicy::compile_at` | `coord::Project` | Inject policy at startup, verify provenance and open the snapshot before compiling. Remove `CompilerHook` when its last caller moves. |
| `cli::query`, `cli::collect` and `coord::StoreApi` family | `coord::Project` | One method per operation. The server invokes the method directly for both deployments. |
| `cli::node` and `cli::execute_compute` | `node` | Bind the event sink, validate the assignment, acquire a session and supply the execution driver. |

## Migration and proof

Follow the [eight milestones](../requirements.md#milestones) in order. Change the [dependency check](../../scripts/dag.py) with each actual manifest change. Keep the current checks until their callers move. Refresh the [API index](../api.md) with `uv run scripts/api.py` after each public change.

| Milestone | Change and evidence |
| --- | --- |
| 1 | Preserve [compiler exclusions](../../crates/tl-lang/tests/boundaries.md) and check a snapshot without Git or a store. |
| 2 | Exercise the offline launcher and schema validator. Keep [planning](../../crates/tl-plan/tests/boundaries.md) independent of source, jobs and providers. Leave planning facts in `work` while `catalog` still exposes provider traits. |
| 3 | Introduce public values with the first session. Move providers and [manifest tests](../../crates/tl-catalog/tests/contracts.rs) to store, then move planning facts and their consumers to the now pure catalog. Move [query tests](../../crates/tl-cli/tests/assembly/streams.rs) to coord. Test a protected lazy read through the local host using SQLite, immutable Lance payloads and generation-checked ranges. |
| 4 | Move [worker tests](../../crates/tl-cli/tests/assembly/worker.rs) to node and [deployment assembly](../../crates/tl-cli/tests/assembly/main.rs) to server and launcher. Verify the [Python baseline](../requirements.md#python-parity), a cold lease, a zero-object-request hit, an isolated edit, stale hash rejection and progress during slow I/O. |
| 5 | Verify streaming backpressure, prefix recovery, checkpoint replay and actor lifecycle with real workers. |
| 6 | Move [maintenance tests](../../crates/tl-cli/tests/assembly/maintenance.rs) to coord. Check [scale and memory limits](../requirements.md#scale-verification), cross-partition protections, interrupted sweeps, dry runs, epoch drift, tombstone ordering and reupload. |
| 7 | Require [deployment parity](../requirements.md#deployment-parity-tests), denial before owner entry, zero internal codec calls, request counts, fenced PostgreSQL failover, clean-host restore and cancellation across processes. |
| 8 | Exercise the Workbench through the same public operations, including stream cancellation and released read protections. |

Replace the conflicting [coordinator](../../crates/tl-coord/tests/boundaries.md), [server](../../crates/tl-server/tests/boundaries.md) and [node](../../crates/tl-node/tests/boundaries.md) import tests as ownership changes. Preserve rejection of raw journal events. Verify forbidden imports separately from handle scope. For instance, the client must fail to import the store, while a node with a scoped writer must fail to publish or delete.
