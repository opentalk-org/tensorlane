# Tensorlane architecture

Start with [the local walkthrough](cli.md#walkthrough), [language](language.md), [storage](storage.md) or [runtime contracts](runtime.md). The [API index](api.md) lists current Rust declarations and imports. The [crate guide](crates/README.md) explains ownership and planned changes. The [checklist](requirements.md) tracks acceptance evidence.

The built launcher initializes a checkout, runs offline tools, previews work, queries local snapshots and runs a subset of stored and [streaming graphs](runtime.md#live-streams). The [local assembly](#assembly) connects real Git, SQLite, Lance and DataFusion. Full execution, reclamation policy, hosted deployment and Workbench integration are [later milestones](requirements.md#milestones).

## Planning and reads

```text
                  tl-coord::Project
                  /               \
         plan(Plan)              sql(branch, Query)
             |                          |
     open proposed Git tree      protect branch head
             |                          |
             +---- tl-lang::Frontend ---+
                  Compilation
                { graph, names }
             |                          |
  bind targets and cache rules   rebind archived names
  read selected seed metadata    resolve stored ports
             |                          |
  tl-plan::derive_keys           tl-sql::DataFusion
             |                          |
  tl-store::Catalog::probe       lazy projected scans
             |                          |
  tl-plan::finalize_plan         protected Arrow stream
             |                          |
       ExecutionPlan                QueryResult
             |
   tl-api::PlanSummary
```

For comparisons with history, read the immutable seed header before binding. Both paths use the same schema validator. SQL [preparation](../crates/tl-sql/src/selection.rs) resolves references and excludes local CTE aliases before the owner selects table proofs. A literal query needs no archived source. The [runtime guide](runtime.md#preparation) gives the precise read order.

**Source semantics.** The compiler needs an immutable source snapshot and a schema-only SQL validator. Its graph carries anonymous lineage and typed dependencies. Names belong to a separate source map. The compiler cannot acquire a store, an assignment or artifact handles. [Language lowering](language.md#lowering-to-stage-1-desiredgraph) explains how expressions become nodes.

**Logical work.** The planner never fetches a table. Its continuation borrows the pinned base and holds the selected graph. The owner reads the selected base metadata, issues one logical probe and supplies the results, including immutable input versions. Execution requires a matching expected hash if the caller supplied one. The base used for binding and the destination head used for publication must stay consistent through admission. See [planning and runs](runtime.md#preparation).

**Execution target.** Only selected work enters scheduling. Dynamic stages learn their volume from verified upstream progress. An admitted [open stream](runtime.md#live-streams) can carry values before its final length is known. The owner dispatches independent ready work without waiting for unrelated I/O. A cache hit can leave no stages and still requires the run's distinct revision and durable publication.

**Historical reads.** Recompile the recorded source. `resolve_historical` applies the archived KEEP map to the names and returns the node index supplied with the pinned base. The owner resolves the required metadata separately. A [historical read](runtime.md#historical-reads) needs neither a new work plan nor worker leases.

## Process boundaries

```text
tl launcher
   +-- init, check, fmt, lsp --> tl-cli --> repository and language tools
   |
   +-- plan, sql --> tl-cli::Session --> tl-net (Unix socket)
                                             |
                                      detached tl process
                                             |
                                  tl-server session and registry
                                             | direct Rust call
                                      tl-coord::Project
                                             |
                                 Git, catalog and query services
```

The local host serves reads, branch changes, SDK edits and a subset of stored and streaming graphs. A future remote client connects over TLS to the same session entry point. Local execution uses an embedded node. A team server will dispatch to joined nodes. Both deployments must call the same project handlers.

The client resolves paths, credentials and presentation. A host authenticates the connection and selects [one owner](../crates/tl-server/src/lib.rs) for the store. `Registry::authorize` returns `(&Self::Owner, Caller)`. The project rechecks resolved resource permissions, store identities and provenance. The host calls that same owner directly for each request and subscription. No internal RPC, second command enum or codec pass is allowed.

**Execution target.** The coordinator owns admission, placement, subscriber counts, the accepted event journal and conditional publication. Only it can publish or authorize exclusive reclamation. It tracks logical handles and progress with zero per-row state. Nodes own pools, isolation, IPC and hardware. Workers exchange bulk data directly with storage or peers. Queries use the [read path](runtime.md#historical-reads) and require scheduling only for remote compute.

## Storage boundaries

The target [storage model](storage.md#layout) separates a transactional record of the graph from the bytes traveling between workers.

```text
                  project owner
                /       |      \
       retained Git   catalog   grants and receipts
                        |                |
                refs → commits      node ⇄ node
                         |            |      |
                   shared roots       |      |
                         └─ extents → disk or R2
```

- **Catalog.** Choose the catalog independently of the payload provider. SQLite supports local projects and [hosted tests with R2](storage.md#layout). Durable hosting uses synchronously replicated PostgreSQL. The owner checks completion and availability under a single fence and [publishes](storage.md#publication) the commit, ref move and terminal outcome in one transaction. A cache hit can still require Git and database work.
- **Payloads.** The store maps immutable IDs to standalone Lance files, Arrow maps, state and blob ranges. A [function edge](storage.md#values-and-functions) connects ordered projected inputs to every output port. Logical versions survive repacking. A change to an unrelated column leaves the consumer's projection intact.
- **Delivery.** Nodes pass owned values or Arrow buffers in process, share memory or compatible GPU allocations locally and transfer directly between authenticated peers across hosts. A writer can persist the same data concurrently. The owner handles grants and receipts. See [transport](runtime.md#transport).
- **Recovery.** Git, the catalog and protected payload generations form one [recovery point](storage.md#recovery-and-migration). Optional value indexes, local NVMe and worker memory can be discarded without losing committed history.

### Capacity

[50 billion rows per table](requirements.md#scale-verification) is an acceptance target. Limit resident state to selected graph metadata, bounded caches and active work. A commit opens through roots. Page work, receipt exceptions, transfer sets and inventory under explicit byte budgets. Full scans may scale in time and storage. Even a full scan must keep the runtime's live memory bounded. See [storage](storage.md#bounded-metadata) for the sizing example and [worker admission](runtime.md#memory-and-throughput) for materialized inputs.

## Optimization firewall

| Change | Owner | Invariant |
| --- | --- | --- |
| Coalesce probes and overlap independent work | Coordinator | Same selected work, lease checks and publication fences |
| Change vector width, concurrency or worker reuse | Node and execution driver | Same logical identities, results and per-parent recovery |
| Change packing, indexes, caches or upload layout | Store and storage providers | Same `UnitKey`, `ArtifactId` and receipt semantics |
| Change carrier, pooling or framing | Transport | Same authenticated operation, ordering and bounded credit |

Each persisted port produces a `PortReceipt` with artifact ID, row count, offsets and optional blob root. In a [dense result](../crates/tl-store/src/data/writer.rs) a nonempty port whose schema can contain blobs carries the root of its block links. This includes nullable fields and lists. A zero-row port has no blocks. The [structural check](../crates/tl-work/src/proof.rs) rejects missing, empty or unexpected roots. The [local tests](../crates/tl-store/tests/publication/receipts.rs) follow the links in a stopped catalog. The [owner grant](../crates/tl-store/src/data/assignment.rs) compares every submitted receipt with the writer’s recorded result, including the blob root. Independent remote validation and recovery of partial bundles remain open. A [unit receipt](../crates/tl-work/src/lib.rs) binds all required ports, including empty ones, to a logical unit, execution, dependencies, attempt and coverage proof. Only the store resolves `UnitKey` and `ArtifactId` into physical locations. The owner supplies root summaries to the planner and bounded logical inventory pages to the retention policy. The [reclamation fence](runtime.md#reclamation) protects readers, pending writes and live runs. [Performance tests](requirements.md#performance) measure logical waits and physical requests separately.

## Current interfaces

[`tl-catalog`](api.md#tl-catalog) defines immutable versions, projected dependencies, completion and probe records. [`tl-store`](api.md#tl-store) owns `PlanningBase`, `CommitManifest`, `Head` and the provider traits. [`tl-work`](api.md#tl-work) carries stages, masks, bounded work indexes, scans and receipts. The planner consumes logical facts. It has no connection to the database or object store.

The [local implementation](storage.md#local-implementation) persists shared pages and answers selected probes. Ordinary previews can avoid a full manifest read. [GC](../crates/tl-gc/src/lib.rs) still takes an entire inventory. Full snapshots, output routing, non-dense completion and recovery need further [scale and correctness evidence](requirements.md#scale-verification). The planner preserves a selected refresh executable across KEEP. For [predicate refresh](runtime.md#workers-and-delivery) the assigned node evaluates SQL. Its store grant maps decisions to immutable blocks and merges the result without sending positions to the owner. Independent overrides of sites sharing one canonical ID still require [occurrence and port information](runtime.md#cache-programs).

The [catalog](../crates/tl-catalog/tests/boundaries.md), [server](../crates/tl-server/tests/boundaries.md), [node](../crates/tl-node/tests/boundaries.md), [compiler](../crates/tl-lang/tests/boundaries.md), [planner](../crates/tl-plan/tests/boundaries.md), [store](../crates/tl-store/tests/boundaries.md), [SQL](../crates/tl-sql/tests/boundaries.md), [execution](../crates/tl-exec/tests/boundaries.md), [coordinator](../crates/tl-coord/tests/boundaries.md) and [transport](../crates/tl-net/tests/boundaries.md) tests include imports that Rust must reject. No feature or re-export in `tl-core` exposes the later phases.

## Operation calls

The compiler resolves [invocation scope and delivery](language.md#pick-the-scope) into [`tl_graph::CallSpec`](../crates/tl-graph/src/lib.rs) on a compute node. The scope includes the effective window size (`@batch=N`) or rank partition (`@ranks=N`). For `@batch<=N`, the scope stays `Row` and the worker reads the resolved width from `OpNode.hints["batch"]`. The call also records input order (`@order`), result mode (`Single`, `List`, `Iterator` or `Independent`) and ordered emitted key fields (`@key`). Ordinary keyword arguments are bound separately. Every source reference lives in `OpNode.inputs`. An `Arg::Input` binds a projected value to a domain slot and a delivery mode. This lets the planner rekey one visible set of references without inspecting Python signatures.

For `reconcile(orders.amount, payments.amount cogroup by orders.user_id == payments.uid)` the compiled graph contains these slots.

| Slots | Meaning |
| --- | --- |
| `pos:0`, `pos:1` | Amount projections, delivered as a list and an iterator |
| `group:0`, `group:1` | Independent source rows |
| `group:0.by:0`, `group:1.by:0` | First key column in each domain |

Both global clauses lower to `Global`. Each independent participating domain gets one slot. Keyed calls prepend the grouping fields to each port's schema. For the example above the output columns are `user_id` and `value`.

An empty port name identifies a single table. Positional tuples use zero-based numeric port names. `Independent` denotes a tuple of separate lists. Type alternatives use record names and can change each port's row count even when the operation returns one record. The [execution binding](../crates/tl-exec/src/lib.rs) supplies every output schema to the worker. [Routing tests](../py/tests/test_routing.py) check selection, alignment and per-port identities.

A `Ranks` scope carries the partition count and assignment policy (`RoundRobinV1`). Each table input specifies a domain, delivery mode and projection. A projection identifies one column slot or maps the fields of a record to slots. Aligned row calls use `row`. A shared input uses a separate slot such as `side:pos:1`. References include source lineage, port and column ordinal. Grouping and output key identity use ordinals so a display rename alone does not invalidate work.

For [standalone Rust](cli.md#standalone-rust-workers), the launcher supplies a build endpoint and an execution endpoint on the same node. The [scheduler](../crates/tl-coord/src/project/schedule.rs) can dispatch unrelated work while a build is pending. The [SDK](crates/README.md#rust-operator-records) links into the operator. The owner receives the accepted binary identity and schedules a separate execution lease with the input and output grants.

For a [local actor](runtime.md#actors-and-loops), `$actor` names a hidden state dependency. The job carries the previous execution identity. The assigned node loads its last state from the store. Only data slots enter the Arrow argument list.

For [SDK actors](cli.md#sdk), the [owner](../crates/tl-coord/src/project/service.rs) authorizes startup, binds one immutable assignment and consumes sequenced readiness and completion events. The store pairs the immutable assignment and its journal grant in a single activation. A private peer connects the SDK directly to the assigned node. The node records ordered batches using a scoped store grant. The owner handles no method arguments, state or results.

In a local [feedback assignment](runtime.md#actors-and-loops), the node lends Python and Rust sessions and a SQL view to the driver. The driver owns the iteration order, filters and exports. Only the assigned store capability can resolve outer positions or seal checkpoints.

The [Python worker](../py/tensorlane/worker.py) imports [tl-python](crates/README.md#tl-python) in its own process. An Arrow input batch crosses the PyArrow boundary once. Native cursors project rows on demand. A synchronous generator writes to typed Arrow builders before its next call. The event loop passes each async yield to those same builders. The [native worker protocol](runtime.md#native-python-worker) preserves parent IDs, output ports and key scope across frame boundaries.

The [adapter](../py/tensorlane/_values.py) reads input metadata. `tl.lengths` gives the true lengths of differently sized domains inside the batch. Padding never becomes a group member. `tl.latest` maps a sampled side slot to one zero-based selection per logical invocation in dispatch order. Without a selection the worker takes the last available row. The caller owns version pinning and replay. The worker emits `tl.group`, `tl.window`, `tl.rank` or `tl.parent` metadata as appropriate. For a global call or an active keyed iterator, `tl.more` lists iterator slots with more pages. On demand the worker requests a slot with an `I` frame and the host sends the next Arrow batch. Removing that slot from the continuation list closes its cursor. With a complete input, `tl.order` can replay a recorded permutation per domain for `@order="ready"`. A paged input arrives in delivery order. The execution driver must record that order and the actual side versions. [Task::input_digest](../crates/tl-exec/src/lib.rs) combines those facts with the projected slot digests and logical identity of a single invocation. [Worker tests](../py/tests/test_invocations.py) exercise the compiled cogroup, batched list expansion and invalid emissions through a real subprocess.

## Assembly

The [launcher](../crates/tl/src/main.rs) links the client library `tl-cli` and uses `tl-server` for the private host role. It supplies [the embedded node](../crates/tl-node/src/assigned.rs) for local execution. [Repository tools](../crates/tl-cli/src/tools.rs) run in the client. A [session](../crates/tl-cli/src/session.rs) connects to a private socket or launches the same executable with its working directory bound to the checkout. The store directory is separate. [Startup](../crates/tl-server/src/local.rs) opens `Store<Local>`, performs recovery and creates one `Project`.

The [server session](../crates/tl-server/src/session.rs) checks the protocol version and calls `Registry::authorize` for each request. The local registry grants Read, Run and Edit to a matching UID and store. The server calls `Project::plan`, `Project::run`, `Project::retry`, `Project::edit`, `Project::observe`, `Project::cancel`, `Project::refs`, `Project::change_branch`, `Project::log`, `Project::sql` or `Project::health` with the trusted caller. The owner offloads Git and query binding to blocking tasks. A [node worker](../crates/tl-node/src/query.rs) in the same process receives a prepared query, selected schemas and a scoped reader. It owns DataFusion execution and bounded delivery. Branch listing requires Read and each page checks a version fence. Reset and deletion require Edit. History and terminal lookups still read bounded SQLite metadata synchronously. A reset currently follows parent links in one transaction. Eight preview and SQL slots stay separate from the eight run admissions and four local execution slots. Health subscribers receive coalesced snapshots without catalog polling.

[Protocol version 2](../crates/tl-api/src/lib.rs) has four ordered streams per connection, each with a four-frame and 1 MiB credit window. Stream zero is reserved for short control operations. Each other stream carries one operation at a time. SQL uses Arrow IPC fragments tagged 0. SDK edits use NDJSON fragments tagged 2 and a final byte count tagged 3. Plans use JSON fragments tagged 1 with a 16 MiB summary limit. `Done` confirms a complete response. `Failed` or a lost connection invalidates a partial response. A stream cancellation releases only its listener. A separate `CancelRun` request requires Run permission.

The [launcher tests](../crates/tl/tests/assembly/main.rs) assemble a `Coordinator`, compiler and dispatch endpoint. The [node tests](../crates/tl-node/tests/worker.rs) exercise a supplied worker pool. The [client test](../crates/tl-cli/tests/assembly/main.rs) checks request fields, a denial and a fragmented reply on one connection. Those fixtures exercise future admission and execution boundaries separately from the [binary tests](../crates/tl/tests/host.rs).

## Source handoff

[`GitRepository::proposal`](../crates/tl-repo/src/preview.rs) freezes the source and any local dependency overrides. Only `Preview::Commit` or `Preview::Tree` identities cross the session. The project reopens each identity under its configured checkout, validates pins, mounts dependencies and uses `Frontend::new(tl_sql::validate_view)` to compile the proposal. [Version binding](runtime.md#preparation) resolves selected historical occurrences before deriving a catalog probe. The [source map](api.md#tl-graph) supplies display labels and historical binding names. The executable graph remains anonymous.

`Frontend::check` adds warning passes. [Editor requests](language.md#diagnostics-and-tooling) use snapshots with unsaved buffers. SQL validation sees normalized queries and input schemas. It needs no store access.

A run requires [Git capture](../crates/tl-repo/src/history.rs) and a distinct `GitRun` even for a full cache hit. Hosted admission also requires Git transfer and [source policy checks](requirements.md#git-integration). A preview identity cannot substitute for run provenance.

## Planner entry points

[`tl-plan`](api.md#tl-plan) owns binding, pure planning, historical resolution and incremental propagation. The [project preview](../crates/tl-coord/src/project/preview.rs) and the library's `Coordinator::prepare` converge at [`owner::finish`](../crates/tl-coord/src/owner.rs). It extends the selected base if needed, issues one probe and returns an `ExecutionPlan` with its fenced head and base. The project [renders public names and estimates](../crates/tl-coord/src/project/summary.rs) and discards the plan. The separate admission interface passes the plan to a supplied scheduler. See [preparation](runtime.md#preparation).

### Reads, computation and retention

| Consumer | Host supplies | What stays outside |
| --- | --- | --- |
| `sql::DataFusion::query_prepared` and `sql::Engine::query` | Immutable catalog views and a lazy `Scan → Stream` callback | Store writes, refs and planning |
| `exec::Driver::execute` | Borrowed operation, stage and unit set, scoped reads and writes, SELECT over ordered inputs, worker calls and progress | Job ID, lease, peer addresses, catalog and layout |
| `gc::RetentionPolicy::plan_gc` | Complete `LiveObjectGraph`, active runs, policy and time | Object keys, Git and deletion |
