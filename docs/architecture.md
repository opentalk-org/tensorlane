# Tensorlane architecture

Start with [the language](language.md) for what a pipeline means, [storage](storage.md) for data flow and recovery, [the runtime](runtime.md) for execution guarantees, [the CLI](cli.md) for deployment and [the checklist](requirements.md) for evidence. The [generated API index](api.md) covers current imports and signatures. The [crate guide](crates/README.md) defines target ownership, allowed imports and migration steps.

## Planning and reads

```text
Repository snapshot + schema validator
                 |
          Frontend::compile
                 |
       Compilation { graph, names }
                 |
        +--------+-------------------------------------+
        |                                              |
  Plan a selected computation                   Read an existing commit
  PlanRequest::bind                             load the recorded base
        |                                              |
  derive_keys(request, base)                    resolve_historical
        |                                              |
  retain DerivedKeys                            borrowed nodes + rebound names
  send one ProbeSpec to the store                      |
        |                                       SQL, history, diff, pins, UI
  finalize_plan(keys, facts, inputs, pricing)
        |
  ExecutionPlan retained by the owner
        |
        +-- preview -> PlanSummary
        |
        +-- run -> scheduled assignments -> committed receipts -> publication
```

**Source semantics.** The compiler needs an immutable source snapshot and a schema-only SQL validator. Its graph carries anonymous lineage and typed dependencies. Names belong to a separate source map. The compiler cannot acquire a store, an assignment or artifact handles. [Language lowering](language.md#lowering-to-stage-1-desiredgraph) explains how expressions become nodes.

**Logical work.** The planner never fetches a table. Its continuation borrows the pinned base and holds the selected graph. Only the metadata probe leaves the owner. The owner supplies the answers, including immutable input versions. Execution requires a matching expected hash if the caller supplied one. The base used for binding and the destination head used for publication must stay consistent through admission. See [planning and runs](runtime.md#preparation).

**Execution.** Only selected work enters scheduling. Dynamic stages learn their volume from verified upstream progress. An admitted [open stream](runtime.md#live-streams) can carry values before its final length is known. The owner dispatches independent ready work without waiting for unrelated I/O. A cache hit can leave no stages and still requires the run's distinct revision and durable publication.

**Historical reads.** Recompile the recorded source. `resolve_historical` applies the archived KEEP map to the names and returns the resolved metadata in one call. Reads need neither a new work plan nor worker leases. See [one historical binding](runtime.md#historical-reads).

## Process boundaries

The target launcher chooses a role. Both store modes invoke `coord::Project` in the host process. The host supplies a trusted caller after authentication and authorization.

```text
tl, SDK or Workbench
    |
    +-- offline source tools ----> repo + lang + schema validation
    |
    +-- local Unix socket -------> detached host
    |                                server session -> Project -> in-process node
    |                                                     |            |
    |                                                     +--- disk ---+
    |
    +-- remote TLS --------------> team server
                                     server session -> Project -> joined node
                                                          |            |
                                                          +-- storage -+
```

The client resolves paths, credentials and presentation. A host authenticates the connection and selects [one owner](../crates/tl-server/src/lib.rs) for the store. `Registry::authorize` returns `(&Self::Owner, Caller)`. The project rechecks resolved resource permissions, store identities and provenance. The host calls that same owner directly for each request and subscription. No internal RPC, second command enum or codec pass is allowed.

The coordinator owns admission, placement, subscriber counts, the accepted event journal and conditional publication. Only it can publish or authorize exclusive reclamation. It tracks logical handles and progress with zero per-row state. Nodes own pools, isolation, IPC and hardware. Workers exchange bulk data directly with storage or peers. Queries use the [read path](runtime.md#historical-reads) and require scheduling only for remote compute.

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

Each persisted port produces a `PortReceipt` with artifact ID, row count, offsets and optional blob root. A [unit receipt](../crates/tl-work/src/lib.rs) binds all required ports, including empty ones, to a logical unit, execution, dependencies, attempt and coverage proof. Only the store resolves `UnitKey` and `ArtifactId` into physical locations. The owner supplies root summaries to the planner and bounded logical inventory pages to the retention policy. The [reclamation fence](runtime.md#reclamation) protects readers, pending writes and live runs. [Performance tests](requirements.md#performance) measure logical waits and physical requests separately.

## Current interfaces

The current [catalog API](api.md#tl-catalog) carries in-memory manifests, head generation, owner term and eviction epoch. The [planner](../crates/tl-plan/src/planning/decisions.rs) can use projected roots and completion certificates. Each [ResolvedTable](../crates/tl-work/src/lib.rs) holds an optional root and a schema. A separate `UnitPage` maps port and unit pairs to artifacts. [GC](../crates/tl-store/src/lib.rs) still receives a whole [inventory](../crates/tl-run/src/lib.rs) and produces a removal set. Bound the remaining manifest and inventory operations before verifying the 50B target. [Receipt checks](../crates/tl-work/tests/proofs.rs) enforce structural coverage. The provider must authenticate referenced pages and enforce [all-port completion](storage.md#output-completion) across crashes and resumed uploads.

Logical counts use 64 bits. [Historical resolution](../crates/tl-plan/src/lib.rs) borrows the pinned node index. A certified full hit skips the artifact walk after unrelated eviction. [Recovery records](../crates/tl-plan/src/planning/decisions.rs) and [immutable imports](../crates/tl-plan/src/planning/versions.rs) require scoped validation of the relevant roots. The planner preserves a selected refresh executable across KEEP. Independent overrides of sites sharing one canonical ID still require [occurrence and port information](runtime.md#cache-programs).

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

The [Python worker](../py/tensorlane/worker.py) imports [tl-python](crates/README.md#tl-python) in its own process. An Arrow input batch crosses the PyArrow boundary once. Native cursors project rows on demand. A synchronous generator writes to typed Arrow builders before its next call. The event loop passes each async yield to those same builders. The [native worker protocol](runtime.md#native-python-worker) preserves parent IDs, output ports and key scope across frame boundaries.

The [adapter](../py/tensorlane/_values.py) reads input metadata. `tl.lengths` gives the true lengths of differently sized domains inside the batch. Padding never becomes a group member. `tl.latest` maps a sampled side slot to one zero-based selection per logical invocation in dispatch order. Without a selection the worker takes the last available row. The caller owns version pinning and replay. The worker emits `tl.group`, `tl.window`, `tl.rank` or `tl.parent` metadata as appropriate. For a finite global call, `tl.more` lists iterator slots with more pages. On demand the worker requests a slot with an `I` frame and the host sends the next Arrow batch. Removing that slot from the continuation list closes its cursor. With a complete input, `tl.order` can replay a recorded permutation per domain for `@order="ready"`. A paged input arrives in delivery order. The execution driver must record that order and the actual side versions. [Task::input_digest](../crates/tl-exec/src/lib.rs) combines those facts with the projected slot digests and logical identity of a single invocation. [Worker tests](../py/tests/test_invocations.py) exercise the compiled cogroup, batched list expansion and invalid emissions through a real subprocess.

## Assembly

This section describes the current library wiring. The [ownership changes](crates/README.md#where-the-existing-types-go) move project initialization into the coordinator and worker sessions into the node.

[tl-cli](../crates/tl-cli/src/lib.rs) supplies two startup functions. The assembly tests exercise both deployment configurations through these functions.

```text
project(store, catalog, workers, sql)
    |-- Coordinator::new(store, catalog, workers)    -> store owner
    '-- Frontend::new(validate_view)                 -> compiler hook

node(host, events)
    |-- host.bind(events)
    |-- events.heartbeat(host.capabilities())
    '-- return host                                  -> dispatch endpoint
```

A local host keeps the owner and can pass its node directly as `Dispatch`. A server keeps one owner per store and passes a joined worker pool as `Dispatch`. A joined node binds its event channel before advertising capacity. The coordinator has no deployment switch.

The server contract requires authorization at the process boundary. [Registry::authorize](../crates/tl-server/src/lib.rs) returns `(&Self::Owner, Caller)`. The host selects the concrete owner type once when it implements the registry. The handler calls that owner directly. There is no internal RPC, forwarding format or second decoding step. A store check in the coordinator catches an incorrectly routed caller. The host remains responsible for authorization.

The [assembly functions](api.md#tl-cli) connect the worker, query and retention interfaces inside the host. They pass Rust values directly. A request cannot supply a callback or pick a storage implementation.

See the [operation paths](api.md#operation-paths) for the call sequence and the [assembly tests](../crates/tl-cli/tests/assembly/main.rs) for local and hosted projects.

The [catalog contract](../crates/tl-catalog/src/lib.rs) defines `Catalog::base` and `Catalog::probe` so a provider can implement them directly. The coordinator chooses when to call them. SQL sees a scan operation. The retention function sees logical inventory, active runs, policy and time.

## Source handoff

Current interfaces, shown in the order a caller would use them. The [target preparation path](runtime.md#preparation) moves verification and cache binding into the owner.

```text
RunHistory::capture                           -> GitRun (one run, one git_sha)
SourcePolicy::compile_at                      -> verify, Repository::at_commit
    CompilerHook::compile(&snapshot)          -> Frontend::compile
        SqlLogicalValidator::validate         -> Logical::validate_view
        normalized SELECT + input schemas     <- output schema
    Compilation { graph, names }
        PlanRequest::bind                     -> anonymous ports + ordered rules
    PlanRequest + GitRun                      -> RunRequest
```

`tl-cli::project` binds a closure calling `sql.validate_view` and wraps the frontend in `ProjectCompiler` to implement the server's `CompilerHook`. `Frontend::compile` and `Frontend::check` share validation. Only the diagnostic path runs optional warning passes. After parsing and name resolution, every SQL view goes through the validator, including projections and literals. The validator sees a normalized SELECT and schemas. It needs no catalog, batch reader or credentials.

The stdio host calls `Frontend::editor_request` on a snapshot including open buffers. For the lower-level `editor_request`, pass `Some(&compiled.names)` for the same snapshot. When edits prevent compilation, pass `None` for syntax diagnostics and other syntax-based features. The editor never infers SQL result types independently.

## Planner entry points

[`tl-plan`](api.md#tl-plan) owns binding, pure planning and historical resolution. [`tl-coord`](api.md#tl-coord) owns admission. Its [preparation method](../crates/tl-coord/src/owner.rs) reads the base and sends one batch of questions to the catalog. A preview returns a summary. Run admission passes the plan to the scheduler. The [runtime guide](runtime.md#preparation) covers the remaining work to bind cache rules against the same immutable base.

### Reads, computation and retention

| Consumer | Host supplies | What stays outside |
| --- | --- | --- |
| `sql::Engine::query` | Immutable catalog views and a lazy `Scan → Stream` callback | Store writes, refs and planning |
| `exec::Driver::execute` | Borrowed operation, stage and unit set, scoped reads and writes, SELECT over ordered inputs, worker calls and progress | Job ID, lease, peer addresses, catalog and layout |
| `gc::RetentionPolicy::plan_gc` | Complete `LiveObjectGraph`, active runs, policy and time | Object keys, Git and deletion |
