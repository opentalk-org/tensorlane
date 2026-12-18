# Crate ownership

Use the [generated API and dependency graph](../api.md#crate-dependencies) for current signatures and imports. The [local assembly](../architecture.md#assembly) shows which handlers the executable uses. Each section below explains what the crate owns, what it may access and which work remains.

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

The table defines the intended direct production imports after migration. Names omit `tl-`. An empty row permits no workspace dependency. The [current map](../api.md#crate-dependencies) comes from Cargo. [Boundary checks](../../scripts/dag.py) enforce today's edges, including optional imports.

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

The engine has 21 workspace libraries, one [launcher](#tl) and a separately built [Python extension](#tl-python). The workspace also builds the two [Rust operator packages](#rust-operator-records). The [CLI manifest](../../crates/tl-cli/Cargo.toml) has the eight imports listed above. The previous optional assembly feature added eight more. The [client boundary tests](../../crates/tl-cli/tests/boundaries.md) now check those exclusions.

| Internal imports across the 23 engine manifests | Direct edges | Longest path in packages |
| --- | ---: | ---: |
| Prior assembly, including optional dependencies | 91 | 9 |
| Current | 88 | 8 |
| Target | 93 | 8 |

The current path `tl → server → coord → plan → catalog → work → graph → core` also occurs in the target. The former assembly feature added `cli` between `tl` and `server`. A build edge does not imply a network hop. Each store submission makes one client request and the server calls the coordinator directly. Measure [provider requests and serial waits](../requirements.md#measurements-by-boundary) separately.

**How to read a boundary.** An import permits naming public types. A live handle supplies authority. For example, `node` imports `store` for an assigned reader and writer. Only the project owner holds a publication handle. Keep public signatures in `lib.rs`, name imported types explicitly and keep implementations private. Preserve the distinction between an available trait and a working provider in the [evidence checklist](../requirements.md).

## Source and computation

### Rust operator records

Generated operator code uses [rs-worker](../api.md#rs-worker). Its only workspace dependency is the [rs-worker-derive](../api.md#rs-worker-derive) procedural macro. Neither imports an engine crate. Engine crates do not link the SDK. This adds one edge to the [combined graph](../api.md#crate-dependencies), for 89 direct edges across 25 manifests. The longest path stays the same.

On Linux the SDK also implements [typed calls](../../crates/rs-worker/src/process.rs) and [Arrow IPC](../../crates/rs-worker/src/ipc.rs) in a standalone operator executable. The [generated wrapper](../../crates/tl-lang/src/leaf/rust/worker.rs) binds a checked signature to these calls. The [node](#tl-node) runs the binary under an execution lease. The scheduler resolves missing binaries before joining the [live chain](../runtime.md#live-streams). The [SDK](../../crates/rs-worker/src/groups.rs) uses Arrow selection to gather grouped records from ordinal membership supplied by the execution driver. The SDK has no dependency on the planner or store.

The derive implements `Record` for concrete structs with named fields. `FIELD_NAMES` contains the unescaped names in declaration order. `from_fields` and `into_fields` move values between the struct and its typed tuple. [Record tests](../../crates/rs-worker/tests/records.rs) exercise owned fields, raw identifiers, half precision and checked ranges over in-memory bytes. Compiling a leaf against these types is separate from admitting a worker or granting it a payload range.

### tl-core

[Current API](../api.md#tl-core). Keep `Error`, `Result`, ordered collections, hashing and repository-relative path validation. Inputs are ordinary values. Results are validated paths, digests or redacted errors. No I/O. Both source loading and target selection use `repo_path`. Putting it in `source` would give the planner access to `Vfs`.

### tl-source

[Current API](../api.md#tl-source). `Vfs` exposes a single immutable listing and reads repository-relative bytes from that view. `InMemoryVfs` supplies the same contract from memory. The repository adapter handles Git, visibility and filesystem access. The compiler can read an assigned snapshot without gaining checkout, write or transfer operations.

### tl-graph

[Current API](../api.md#tl-graph). Own schemas, invocation and loop descriptions, `LineageId`, anonymous port references and the rules for inserting nodes. `Compilation` pairs `DesiredGraph` with the local `SourceMap`. Only the graph is serializable. Keep artifact IDs, worker assignments, parser trees and I/O outside this library.

### tl-lang

[Current API](../api.md#tl-lang). `Frontend::compile(&dyn Vfs) → Result<Compilation>` checks one snapshot with a supplied schema validator. The owner uses `Frontend::compile_proposal` to preserve distinct historical occurrences during selection. Both the offline client and the owner bind the same SQL validation function. Editors take checked names from `Compilation.names`. Formatting and code generation return content to the caller. No ambient filesystem, Git, catalog or worker access.

### tl-repo

[Current API](../api.md#tl-repo). [Initialize](../cli.md#initialize-a-project) a Git checkout and atomically write missing project files. Freeze a proposed source with [`GitRepository::proposal`](../../crates/tl-repo/src/preview.rs) and reopen it with `at_preview`. Resolve a working tree or exact revision and dependency pins to a `Vfs`. Capture one distinct `GitRun` per run, retain its revision, transfer Git objects and release a checked keep-ref. This crate owns Git, working-tree and remote I/O. Support protected Git revisions at [backup watermarks](../storage.md#recovery-and-migration) and verify them before release. Give a node only the assigned revision and pins. Source policy belongs to the project.

The [Git integration checklist](../requirements.md#git-integration) tracks the remaining work for the CLI, project service, nodes and store owner.

## IDs, snapshots and work

### tl-run

[Current API](../api.md#tl-run). Keep `RunId`, `CommitId`, `StoreId`, `ArtifactId`, `GitRevision`, `Preview`, `GitRun` and `RunRef`. These identify a run, its source and its data. Validate values without opening Git or storage. A run record is provenance. It cannot authorize the caller or decide retention.

### tl-work

[Current API](../api.md#tl-work). Describe logical reads, executable stages and their results. Keep `UnitKey`, `ChunkVersion`, overlays, checkpoints, `StageWork`, work kind and volume, filters, `Scan`, `Destination`, `UnitReceipt` and measured telemetry. `UnitReceipt` binds shared execution, dependencies, attempt and [all-port coverage](../storage.md#output-completion) to a map of `PortReceipt` values. Coverage carries order and routes. Each port carries a count, artifact, offsets and optional blob root. Keep logical scopes independent of frames and files. Use checked 64-bit logical counts and ranges. Page work and receipt details under byte limits. No object keys, jobs, catalog probes or I/O.

### tl-catalog

[Current API](../api.md#tl-catalog). Pure metadata values include `TableRoot`, `Completion`, `BaseSnapshot`, `ResolvedNode`, `ProbeSpec`, `ProbeResult`, `InputSnapshots`, `Changes`, observations, origins and pricing. A change can include narrower projected masks alongside its aggregate position index. [`Projection`](../../crates/tl-catalog/src/projection.rs) describes the slots, grouping keys and fingerprints shared by proof writers and the planner. The planner decides which facts permit reuse. Provider traits and commit manifests live in `tl-store`. No I/O.

The dependency `catalog → work` lets a worker use stage and receipt types without importing planning probes. The target GC design adds bounded inventory records here. Current GC still consumes `tl_run::LiveObjectGraph`.

### tl-plan

[Current API](../api.md#tl-plan) · [Preparation](../runtime.md#preparation) · [Regression tests](../../crates/tl-plan/tests/invalidation.rs)

| Entry point | Receives | Returns |
| --- | --- | --- |
| `parse_cache` | Ordered cache text | Borrowed statements for owner validation and planner binding |
| `PlanRequest::bind` | Compilation, selectors, branch, optional cache text and optional archived compilation with its base | Request with anonymous targets and ordered cache rules |
| `PlanRequest::selected_versions` | Selected proposal | Input occurrences grouped by archive reference |
| `PlanRequest::bind_versions` | Proposal, local names and selected archive ports with commit IDs | Compilation with remapped names and consumers, ready for final selection |
| `PlanRequest::base_nodes` and `additional_nodes` | Bound selection and, for the latter, a pinned base | Initial and extra canonical node IDs to load |
| `derive_keys` | Request and pinned base | Opaque continuation borrowing the base and one `ProbeSpec` |
| `finalize_plan` | Continuation, probe answers, input snapshots and pricing | `ExecutionPlan` with resolved versions, selected graph, ordered stages, report and admission hash |
| `ExecutionPlan::stream_stage` | Blocked stage and proposed live producer | Provisional stage only for an eligible new input with no prior result, mask or checkpoint |
| `ExecutionPlan::assignment_stage` | Ready stage index in an admitted plan | Stage for dispatch with assigned row or group domains, or a selection that still needs paging |
| `ExecutionPlan::complete_stage` | Verified `StageCompletion` | Newly runnable stage indices after propagation |
| `restore_versions` | Archived proposal and recorded historical inputs | Compilation with the original producers and immutable commits |
| `resolve_historical` | Archived base, recompiled graph and mutable source map | Borrowed node index and names rebound in place |

The owner performs catalog I/O between the two planning calls. The planner has no source, store or job dependency. `ExecutionPlan.active` identifies the full graph for publication. Its executable graph contains only selected work. Probe records live in [`tl-catalog`](#tl-catalog). [Version checks](../../crates/tl-plan/src/planning/versions.rs) bind projections and replay facts. [Reuse decisions](../../crates/tl-plan/src/planning/decisions.rs) propagate logical versions forward and trace demand backward from selected ports. The [sparse selection](../../crates/tl-plan/src/planning/sparse.rs) uses the same field sets at initial planning and after a parent completes. [Scheduling](../../crates/tl-plan/src/planning/schedule.rs) emits required work and retained execution references. The [admission hash](../../crates/tl-plan/src/planning/fingerprint.rs) includes the destination generation and owner term.

### tl-job

[Current API](../api.md#tl-job). Own capacities, heartbeats, leases, assignments and ordered worker events. `Dispatch` assigns and cancels work. `WorkerEvents` returns heartbeats and reports. The owner validates events before journaling. Validate the assigned revision, units, sequence and receipt scope. `StartActor` carries a frozen declaration and must report readiness before successful completion. Today a compute assignment carries one operation and its work. Support a validated group of compatible operations with per-operation grants and receipts. Distinguish unresolved prerequisites from an admitted channel with unknown final length. A separate [read-only query assignment](../runtime.md#sql-execution) uses typed query parameters and scoped scan grants. Node and host adapters perform transport. No scheduler, full plan or provider in this crate.

## Data access and execution

### tl-storage

[Current API](../api.md#tl-storage). Providers operate on physical keys, ranges, versions and upload parts. They return bytes, metadata and conditional write results. Separate read, write, multipart and exclusive delete capabilities. Stream immutable uploads and verify versions and ranges. Keep Lance, Arrow and Parquet layout, graph semantics, refs and eviction decisions outside providers. [`Local::open`](../../crates/tl-storage/src/local/mod.rs) returns the filesystem provider and a separate delete capability. Local tests cover generation checks, bounded transfers and multipart uploads. Remote object providers remain open.

### tl-store

[Current API](../api.md#tl-store). Own the catalog provider, immutable metadata, edits, proofs, refs and publication. A [service log](../storage.md#local-actor-log) grants one writer for a Python actor lifetime. `Store<Local>` supplies a `PlanningBase`, extends that immutable selection with `Catalog::load_selected` and answers one `Catalog::probe`. It returns protected snapshots and a scoped `QueryAccess` for lazy SQL scans. `JobAccess::subscribe` connects [live projections](../runtime.md#live-streams) to one or more provisional consumers. The store can queue a deferred reader within the same limits. The store binds parent completion, actor journals and loop checkpoints to the assigned work. A live loop grant limits `JobAccess::capture_positions` to its own input slots. `DenseWriter` persists an assigned destination and returns a port receipt. [`AssignedStreams::persist_outputs`](../../crates/tl-store/src/lib.rs) seals a parent-ordered bundle under one generation. `Store::map_step` opens a selected unit. `Store::seal_job` consumes the owner’s grant and returns a [private continuation or complete proof](../runtime.md#workers-and-delivery). Only the owner may publish or reclaim under a fence. The exclusive owner can install [site terms](../runtime.md#cache-and-cost) with `Store::set_operation_policies`. Keep scheduling, job events and retention decisions outside the store.

See the [SQLite adapter and schema](../storage.md#local-implementation) for live capabilities. Hosted providers, [migration](../storage.md#recovery-and-migration), transfers, complete routing proofs and [paged maintenance](../runtime.md#reclamation) still require integration.

### tl-gc

[Current API](../api.md#tl-gc). Replace the whole-graph input and unbounded removal set of `RetentionPolicy::plan_gc` with pure steps over bounded inventory pages, protected roots, active runs, policy and supplied time. Return traversal requests, candidate batches and Git release candidates. Preserve global budget order and exclude foreign bytes. The owner drives scratch I/O and translates candidates into store-owned removal batches for [fenced application](../runtime.md#reclamation). The store never imports `tl-gc`. No clock reads, storage handles, Git calls or deletion in this crate.

### tl-sql

[Current API](../api.md#tl-sql). [DataFusion](../../crates/tl-sql/src/engine.rs) implements the query engine and ordered pipeline views. Schema validation maps a normalized SELECT and input schemas to an output schema with no I/O. Pipeline evaluation takes `SqlSpec` and ordered Arrow streams. For an interactive `api::Query`, [PreparedQuery](../../crates/tl-sql/src/selection.rs) parses and binds literals and lists external table names by qualifier. The owner selects the authorized immutable views for those names. `DataFusion::query_prepared` consumes the parsed query, those views and a lazy `work::Scan` callback. Use `Engine::query` with preselected views. [InputSchema::with_extensions](../../crates/tl-sql/src/aligned.rs) assembles an ordered projection over stored fields of a common domain. Return a bounded Arrow stream. Verify [whole-plan eligibility](../runtime.md#sql-execution) for incremental evaluation and propagate predicate, selection and overlay visibility together. No catalog provider, checkout, writer or mutable ref lookup.

### tl-exec

[Current API](../api.md#tl-exec). `Machine::step(InputEvent) → actions` is pure. The driver contract interprets actions for a borrowed `Task` using assigned streams, an ordered SQL view, worker calls and progress reporting. It returns a `Report`. No job identity, lease, selection of physical locations or store handle. The [current driver](../../crates/tl-exec/src/driver.rs) covers a subset of Python and Rust operations. [Finite collection execution](../../crates/tl-exec/src/groups.rs) derives expected membership from assigned slots, including empty ranks, before validating worker output. For inline input, `Streams::literal` invokes the [scoped decoder](../../crates/tl-store/src/data/literal.rs) over immutable source rows. It refuses replacement batches. [Relational execution](../../crates/tl-exec/src/relational.rs) supplies the ordered projections for SQL and Union. The [optional row index](../storage.md#optional-value-reuse) only lives inside an eligible assignment. Per-argument [cursors](../../crates/tl-exec/src/cursors.rs) pull independent pages. The [loop evaluator](../../crates/tl-exec/src/feedback/step.rs) runs a closed feedback body against the previous snapshot and composes filter ordinals across projected inputs. Full progress, retry and delivery behavior remains open. Request a worker session only for steps that invoke user code. Drive independent slot continuations, detach, release and EOF. Validate parent coverage, route identity, sampled versions and [checkpoint continuity](../runtime.md#checkpoints-and-replay) across retries.

### tl-python

[Source](../../crates/tl-python/src/lib.rs) · [Worker protocol](../runtime.md#native-python-worker) · [Build and test](../requirements.md#python-worker). The Python worker imports `tensorlane_native` from the `tl-python` wheel. This standalone PyO3 crate has its own Cargo lockfile and no internal crate imports. Only worker environments need this wheel. No other crate should link Python.

Consume bound Arrow slots and output schemas. Own native row calls, lazy projections, key grouping, synchronous iterator consumption, value validation, Arrow builders and IPC encoding. The Python adapter resolves imports, classes, annotations, async tasks, actor state hooks and the control socket. The node owns the worker session. The execution driver owns logical call identity, progress and recovery. Capture mutable yields before advancing and flush the first item promptly. Keep the worker’s in-memory grouping bytes local. Durable identities use the versioned storage codec.

### tl-net

[Current API](../api.md#tl-net). `HostSocket` keeps a long local socket path anchored to its directory. Connect peers and carry bounded frames, cancellation and credit over local or remote transports. Endpoints own typed request and job codecs. The transport has no dependency on client operations, jobs or the scheduler. Same-process calls pass Rust values directly. Use [scoped pools](../runtime.md#connection-reuse-and-parallelism) to reuse authenticated sockets and carry independent streams over one or several TCP connections. Support authenticated relay fallback. Enforce [frame and byte limits](../runtime.md#credit-and-window-sizing) per stream and per pool. Releasing a buffer returns credit only.

## Operations and processes

### tl-api

[Current API](../api.md#tl-api). `Request` selects a store and an `Operation`. `Plan` carries a source identity, override identities, a `Selection`, branch settings and lock policy. `Query` carries SQL and scalar parameters. `OpenActor` names a declaration and requests a scoped peer. `Reply` frames session state and completion. `RunState` and `Status` describe outcomes and progress. Keep public `tl_api::PlanSummary` separate from `tl_coord::PlanSummary` for prebound requests. [Plan summaries and Arrow data](../architecture.md#assembly) travel on the original stream. No trusted caller, callbacks, job assignments, physical paths, full plan or I/O.

| Host operation | Leaves the owner | Stays in the owner |
| --- | --- | --- |
| `Project::plan(&caller, plan)` | `tl_api::PlanSummary` | The owner discards the executable preview after rendering names, bounds and reasons. |
| `Project::edit(&caller, request, rows)` | Data commit ID | Bind the editable declaration before pulling the body, stage the edit and publish under the original fence. |
| `Project::sql(&caller, branch, query)` | Arrow batches | `QueryResult` holds the snapshot and admission permit until release. |
| `Project::health(&caller)` | Current `Health` and optional updates | Watch channel and project admission state |
| `Project::run(&caller, run)` | Run summary or admission ID on detach | Revision, expected head, plan and local assignments. Complete recovery remains open. |
| `Project::retry(&caller, retry)` | Linked run summary | Reopen a failed run and reuse eligible complete assignments through [run admission](../../crates/tl-coord/src/project/run/admit.rs). |
| `Project::observe(&caller, branch, run)` | Initial snapshot and coalesced progress | Bounded live registration and durable terminal outcome. |
| `Project::cancel(&caller, id)` | Whether cancellation took effect | Fence between the last cancellable work and publication. |
| `Project::log(&caller, branch, limit)` | History entries | Bounded traversal of the immutable parent chain. |
| `Project::refs(&caller)` | Name, commit and update time | Continuation and version for each branch page |
| `Project::change_branch(&caller, name, change)` | New head or absence | Protected names, generation, grants, epoch, strict ancestry and availability |
| Future `Project::gc` | Preview or cleanup result | Active protections, inventory cursor and authority to apply fenced deletion |

### tl-coord

[Current API](../api.md#tl-coord). [`Project`](../../crates/tl-coord/src/project.rs) authorizes scope and owns compilation, preview, local runs and observation, SDK edits, actor startup, history, query binding and health for one store. It calls providers directly. [`owner::finish`](../../crates/tl-coord/src/owner.rs) also serves `Coordinator`, the library interface for already bound requests. [`ranges::WorkCursor`](../../crates/tl-coord/src/ranges.rs) checks bounded pages against an admitted stage. A [selected row map](../../crates/tl-coord/src/project/run/selection.rs) advances that cursor with each accepted block. The [scheduler](../../crates/tl-coord/src/project/run/compute.rs) reserves slots for live chains and sibling branches or defers a temporary reader. It releases provisional completion after parent acceptance and binds the [closed identity](../../crates/tl-coord/src/project/schedule/unit.rs). Reusable worker pools remain open.

**Execution target.** Keep `Scheduler::transition` and `select_node` pure. Capture one immutable base for binding and probing. Hold the fenced owner term. Apply [cost policy](../runtime.md#cache-and-cost) within hard constraints, reserve stream capacity and distinguish speculative work from publishable receipts. Keep the continuation and executable plan inside the owner. Enqueue independent assignments without waiting for completion. Journal accepted events, then notify subscribers and release ready work. A blocked provider must leave status, cancellation and unrelated work responsive. See [admission and completion](../runtime.md#admission-and-completion).

### tl-node

[Current API](../api.md#tl-node). Today `WorkerProfile::from_compute` validates a supplied assignment and derives a profile. `bind` attaches the event sink before the heartbeat. `execute_compute` passes the lease and pinned revision to the pool. The [worker test](../../crates/tl-node/tests/worker.rs) supplies the pool and driver. The [embedded launch](../../crates/tl-node/src/assigned.rs) starts a separate [process](../../crates/tl-node/src/process/stage.rs) for Python or Rust computation. The [Rust builder](../../crates/tl-node/src/build/mod.rs) accepts a build lease and returns a binary identity. One process can handle multiple scalar invocations. A successor can restore an actor from its assigned predecessor journal. The [actor service](../../crates/tl-node/src/process/service.rs) runs a separate Python worker for an SDK handle. Local SQL and Union assignments consume projected slots without starting a Python process. The [interactive query worker](../../crates/tl-node/src/query.rs) owns a DataFusion context and bounded delivery. The [loop host](../../crates/tl-node/src/assigned/feedback.rs) lends Python and Rust sessions and an ordered SQL view to the execution driver and seals through assigned streams. The local adapter implements `Driver` and sends [sequenced events](../../crates/tl-node/src/assigned/events.rs) through `Progress`. Pool reuse and the common dispatch path remain open. Bind feedback before the first heartbeat. Admit assignments for the correct lease and revision. Stage the scoped snapshot, own worker pools and IPC, supply `exec` with data streams and worker sessions, then report sequenced progress and completion. Validate grants for direct storage and peer I/O. Budget memory across workers, queues, shared buffers, GPU staging, spool and uploads. Co-locate compatible calls and overlap fan-out with durable writes. No scheduler, branch publication, deletion or unrestricted repository handle.

### tl-server

[Current API](../api.md#tl-server). [`serve_local`](../../crates/tl-server/src/local.rs) owns startup, recovery, socket lifetime and local authentication. The [session](../../crates/tl-server/src/session.rs) selects the project and calls its method with a trusted caller. Team sessions must reuse this dispatch. Hosted recovery, upload grants and joined node connections need integration. Fence the previous owner and reconcile the [protected recovery point](../storage.md#recovery-and-migration) before admission or GC.

### tl-cli

[Current API](../api.md#tl-cli). Parse settings, run repository tools, construct public operations and render responses. `Session` owns client framing, cancellation and stream lifetimes over `tl-net`. The production client has no owner, pool, maintenance handle or planner. The [exit code function](../../crates/tl-cli/src/lib.rs) takes the public run state.

### tl

The [launcher](../../crates/tl/src/main.rs) selects the private detached `tl-server` role or hands execution to the [client parser](../../crates/tl-cli/src/args.rs). Its direct engine imports are `cli`, `server` and `node`. It wires the embedded node into the private host. Team server and joined node roles are [deployment targets](../architecture.md#process-boundaries).

## Where the existing types go

These are remaining moves. The [index](../api.md) already reflects the catalog split, public operation types, protected SQL views and local project handlers. Move declarations and callers together.

| Today | Target | What crosses the boundary |
| --- | --- | --- |
| `run::Caller` | `coord` | The server binds an authenticated principal and store. Resource policy is installed at startup. |
| `run::{LiveObjectGraph, LiveArtifact}` | `catalog` | Paged inventory facts supplied by the store, including the snapshot and observed epoch. |
| `run::{Eviction, Retention, GcPlan}` | `gc` | Pure policy and bounded candidate batches replace a single removal set. |
| `run::Reclaimed` | `store` | Actual cleanup result. The owner retains the proposed Git releases until cleanup and a liveness recheck succeed. |
| `coord::SourcePolicy::verified_snapshot` | `coord::Project` | Hosted admission must check provenance before opening a snapshot and compile it through the same verified source path as local preview. |
| `coord::Coordinator` and `coord::StoreApi` family | `coord::Project` | SQL already has a project handler. Move remaining consumers, runs and maintenance to this boundary. |

## Migration and proof

Follow the [eight milestones](../requirements.md#milestones) in order. Change the [dependency check](../../scripts/dag.py) with each actual manifest change. Keep the current checks until their callers move. Refresh the [API index](../api.md) with `uv run scripts/api.py` after each public change.

| Milestone | Change and evidence |
| --- | --- |
| 1 | Preserve [compiler exclusions](../../crates/tl-lang/tests/boundaries.md) and check a snapshot without Git or a store. |
| 2 | Exercise the offline launcher and schema validator. Keep [planning](../../crates/tl-plan/tests/boundaries.md) independent of source, jobs and providers. |
| 3 | Verify [manifest records](../../crates/tl-store/tests/contracts.rs), [project queries](../../crates/tl-coord/tests/sql_reads.rs) and [protected local reads](../../crates/tl/tests/host.rs) over SQLite, Lance and generation-checked ranges. |
| 4 | Verify [init](../../crates/tl/tests/init.rs) and [preview](../../crates/tl/tests/host/plan.rs) before compute. Keep [worker tests](../../crates/tl-node/tests/worker.rs) in node and [deployment assembly](../../crates/tl/tests/assembly/main.rs) in the launcher with [server authorization tests](../../crates/tl-server/src/local/tests.rs). Verify the [Python baseline](../requirements.md#python-parity), a cold lease, a zero-object-request hit, an isolated edit, stale hash rejection and progress during slow I/O. |
| 5 | Verify streaming backpressure, prefix recovery, checkpoint replay and actor lifecycle with real workers. |
| 6 | Move [maintenance tests](../../crates/tl/tests/assembly/maintenance.rs) to coord. Check [scale and memory limits](../requirements.md#scale-verification), cross-partition protections, interrupted sweeps, dry runs, epoch drift, tombstone ordering and reupload. |
| 7 | Require [deployment parity](../requirements.md#deployment-parity-tests), denial before owner entry, zero internal codec calls, request counts, fenced PostgreSQL failover, clean-host restore and cancellation across processes. |
| 8 | Exercise the Workbench through the same public operations, including stream cancellation and released read protections. |

Replace the conflicting [coordinator](../../crates/tl-coord/tests/boundaries.md), [server](../../crates/tl-server/tests/boundaries.md) and [node](../../crates/tl-node/tests/boundaries.md) import tests as ownership changes. Preserve rejection of raw journal events. Verify forbidden imports separately from handle scope. For instance, the client must fail to import the store, while a node with a scoped writer must fail to publish or delete.
