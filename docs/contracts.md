# Crate contracts

Open a crate's `src/lib.rs` to see its public functions, types, named exports and dependencies. Implementation modules stay private. Each link in the [crate map](#crate-map) goes to that file.

The workspace builds 20 libraries. The compiler, planner, project assembly, coordinator preparation and admission checks run today. The runtime traits describe work still to implement, including Git access, storage providers, the scheduler, worker processes, SQL execution and networking. There is no runnable `tl` yet.

## What each phase can see

```text
tl-lang                       -> core, graph, source
tl-plan, tl-exec, tl-job      -> core, graph, run, work
tl-catalog                    -> core, graph, run, work
tl-store                      -> core, graph, run, work, catalog, storage
tl-sql                        -> core, graph, work, catalog
tl-gc                         -> core, run
tl-net                        -> core
```

These are direct Cargo imports. The compiler reads a snapshot and builds an anonymous graph. The planner, SQL engine and job validator independently consume logical values. Only an assignment adds worker identity and a lease to planned work. The store can write a unit and return a receipt without knowing which worker produced it.

The [catalog](../crates/tl-catalog/tests/boundaries.md), [server](../crates/tl-server/tests/boundaries.md), [node](../crates/tl-node/tests/boundaries.md), [compiler](../crates/tl-lang/tests/boundaries.md), [planner](../crates/tl-plan/tests/boundaries.md), [store](../crates/tl-store/tests/boundaries.md), [SQL](../crates/tl-sql/tests/boundaries.md), [execution](../crates/tl-exec/tests/boundaries.md), [coordinator](../crates/tl-coord/tests/boundaries.md) and [transport](../crates/tl-net/tests/boundaries.md) tests include imports that Rust must reject. No feature or re-export in `tl-core` exposes the later phases.

## Assembly

[tl-cli](../crates/tl-cli/src/lib.rs) supplies two startup functions. Both deployments use the same functions.

```text
project(store, catalog, workers, sql)
    |-- Coordinator::new(store, catalog, workers)    -> store owner
    '-- Frontend::new(ViewTypes(sql))                -> compiler hook

node(host, events)
    |-- host.bind(events)
    |-- events.heartbeat(host.capabilities())
    '-- return host                                  -> dispatch endpoint
```

A local host keeps the owner and can pass its node directly as `Dispatch`. A server keeps one owner per store and passes a joined worker pool as `Dispatch`. A joined node binds its event channel before advertising capacity. The coordinator has no deployment switch.

The server checks credentials and permissions at the process boundary. [Registry::authorize](../crates/tl-server/src/lib.rs) returns `(&Self::Owner, Caller)`. The host selects the concrete owner type once when it implements the registry. The handler calls that owner directly. There is no internal RPC, forwarding format or second decoding step. A store check in the coordinator catches an incorrectly routed caller. The host remains responsible for authorization.

The [worker binding](../crates/tl-cli/src/worker.rs) and [catalog bindings](../crates/tl-cli/src/catalog.rs) connect operations inside the host. They pass Rust values directly. A request cannot supply a callback or pick a storage implementation.

| Binding | Calls in order |
| --- | --- |
| `execute_compute` | Node validates the assignment → pool acquires the session for that lease → driver receives a borrowed task, session, view operation and progress sink |
| `query` | Coordinator checks caller, reader and view store IDs → SQL runs the query with a lazy scan callback |
| `collect` | Coordinator checks caller and provider → store supplies inventory → pure policy returns a plan → coordinator previews or calls the exclusive store operation |

The [catalog contract](../crates/tl-catalog/src/lib.rs) defines `Catalog::base` and `Catalog::probe` so a provider can implement them directly. The coordinator chooses when to call them. SQL sees a scan operation. The retention function sees logical inventory, active runs, policy and time.

## Trace a run

The first part describes the source handoff. The repository and policy implementations must provide a verified snapshot for the same revision recorded in the run.

```text
RunHistory::capture                           -> GitRun (one run, one git_sha)
SourcePolicy::compile_at                      -> verify, Repository::at_commit
    CompilerHook::compile(&snapshot)          -> Frontend::compile
        SqlLogicalValidator::validate         -> Logical::validate_view
        normalized SELECT + input schemas     <- output schema
    DesiredGraph + SourceMap
        resolve_targets, cache_rules          -> anonymous ports + ordered rules
    PlanRequest + GitRun                      -> RunRequest
```

The two small private adapters in `tl-cli` connect the compiler's SQL requirement to the SQL provider, and the server's compiler requirement to the frontend. The compiler receives a snapshot and a schema operation. It has no catalog, batch reader or credentials. Editor `Preview` may contain provisional SQL types. Use checked compilation for a run.

The [coordinator](../crates/tl-coord/src/owner.rs) implements the next part. A client can submit a run directly. It needs a prior plan only if it wants to supply that plan's hash as a precondition.

```text
plan(caller, request)                    start_run(caller, run, created_at_s)
        |                                     |  check run ID and Git SHA
        +------------------+------------------+
                           v
                        prepare
                  check store and branch
    store read    Catalog::base              -> PlanningBase
    pure          derive_keys                -> DerivedKeys + ProbeSpec
    store read    Catalog::probe             -> ProbeResult + InputSnapshots
    pure          finalize_plan              -> ExecutionPlan or PlanStale/error
                           |
          +----------------+----------------+
          v                                 v
    plan returns                      run calls Scheduler::start
    PlanSummary                       with ExecutionPlan + RunScope
    hash, states, report, volumes     returns StartedRun + decisions
```

The two store calls are logical operations. The store can serve them from memory or issue physical requests. The batch covers selected units, versions, recovery and external inputs. `DerivedKeys` stays with the coordinator. `PlanningBase::snapshot` lends the planner just the base ID, resolved nodes, operation hashes and KEEP map, plus any imported snapshots and the expected destination head. A branch seeded with `--from` can have a different destination head. The hash covers both the selected base and destination. The admitted run keeps the base for reprobes and publication, along with the destination and probe epoch.

### After admission

The scheduler and I/O drivers have separate contracts. A scheduler consumes a fact and returns decisions. Only the driver executes those effects.

```text
Scheduler::transition(fact)  ->  Dispatch | Cancel | Record | Reprobe | Publish
                                      |
RunScope::assign             ->  JobAssignment (revision, lease, resources, task)
StartedRun::dispatch         ->  Dispatch::assign   ->  node
execute_compute              ->  WorkerPool::acquire + Driver::execute
WorkerEvents::report         <-  JobEvent          <-  progress and receipts
ActiveJob::accept            ->  AcceptedEvent     ->  RunJournal::record
PublicationStore::publish    <-  Head + CommitManifest
```

Dispatch requires an admitted run and checks its store, run ID, revision and epoch. It returns on admission. Completion arrives separately. Validate each event against its assignment, live lease, epoch and sequence. Jobs share the run's revision. Data streams travel between workers and storage separately from events. A fully cached plan has no stages. The owner still handles run publication, and a cached follow run keeps listening for changes.

The scheduler registers one `ActiveJob` per new lease with `RunScope::track`. The owner supplies the current store epoch. `ActiveJob::accept` reserves each sequence once, starting at zero. Terminal events close the lease. Revoke the entry before sending a cancellation or replacing the lease. The host records accepted events in its run journal before acknowledging durable progress. Recovery must restore leases, sequences, pending uploads and skipped units before admitting work or collecting artifacts. A `JobEvent` carries a `UnitReceipt` when a unit commits. Only the receipt crosses the artifact boundary.

### Reads, computation and retention

| Consumer | Host supplies | What stays outside |
| --- | --- | --- |
| `sql::Engine::query` | Immutable catalog views and a lazy `Scan → Stream` callback | Store writes, refs and planning |
| `exec::Driver::execute` | Borrowed operation, stage and unit set, scoped reads and writes, SELECT over ordered inputs, worker calls and progress | Job ID, lease, peer addresses, catalog and layout |
| `gc::RetentionPolicy::plan_gc` | Logical inventory, active runs, policy and time | Object keys, Git and deletion |

The coordinator rejects a decision whose epoch differs from the inventory. A dry run returns the plan immediately. For an applied plan, `store::apply_gc` takes exclusive ownership at the planned epoch. For a nonempty removal set the store first commits a tombstone, then deletes only the committed set. The caller receives the actual deleted bytes and Git refs eligible for release by the repository.

## Crate map

The last column lists all direct production dependencies within this workspace. Omit the `tl-` prefix when reading it. A trait describes the available operation. Its provider supplies the effects.

| Crate | Input → output and allowed effects | Imports |
| --- | --- | --- |
| [core](../crates/tl-core/src/lib.rs) | Errors, results, ordered collections, hashing and path validation. No domain records or I/O traits. | none |
| [source](../crates/tl-source/src/lib.rs) | Repository-relative paths → snapshot bytes via `Vfs`. Includes `InMemoryVfs` for callers with source bytes. | core |
| [graph](../crates/tl-graph/src/lib.rs) | Schemas, ports, calls and anonymous lineage → `DesiredGraph` and an ephemeral `SourceMap`. | core |
| [run](../crates/tl-run/src/lib.rs) | Store, caller, run and artifact identities, Git provenance, logical inventory and retention data. | core |
| [work](../crates/tl-work/src/lib.rs) | Resolved versions, probes, pricing, unit keys, checkpoints, stages, scans, destinations and receipts. No worker identity or I/O. | core, graph, run |
| [job](../crates/tl-job/src/lib.rs) | Assigned execution, capacity, worker IDs, leases and events. Checks task inputs and receipt scope. | core, graph, run, work |
| [catalog](../crates/tl-catalog/src/lib.rs) | Manifest, refs, transfers, edits, query parameters and borrowed views. The planning interface exposes store identity, base and probe. | core, graph, run, work |
| [lang](../crates/tl-lang/src/lib.rs) | Snapshot and schema validation → graph and ephemeral names, diagnostics, formatting, generated file contents or editor replies. Pure. | core, source, graph |
| [plan](../crates/tl-plan/src/lib.rs) | Graph, targets, base metadata and supplied facts → probes, resolved state and work. Resolves historical aliases. Pure. | core, graph, run, work |
| [repo](../crates/tl-repo/src/lib.rs) | Revision and dependency pins → repository snapshot. Owns Git capture, keep-refs and transfer. | core, source, run |
| [storage](../crates/tl-storage/src/lib.rs) | Physical keys, ranges, bytes and conditions → reads, writes and multipart operations. An exclusive owner has a separate delete capability. | core |
| [net](../crates/tl-net/src/lib.rs) | Peer tickets and credit limits → framed streams. The caller supplies the identity type. | core |
| [gc](../crates/tl-gc/src/lib.rs) | Logical inventory, active runs, policy and supplied time → retention plan. Pure. | core, run |
| [store](../crates/tl-store/src/lib.rs) | Scans and destinations → Arrow batches and receipts. Owns layout, manifest persistence, conditional publication, sync and exclusive reclamation. | core, graph, run, work, catalog, storage |
| [sql](../crates/tl-sql/src/lib.rs) | Schemas → validated query types. A bound query with a scan callback or a pipeline SELECT with input streams → Arrow batches. | core, graph, work, catalog |
| [exec](../crates/tl-exec/src/lib.rs) | Pure machine steps → actions. The driver receives a borrowed operation, stage and units, bound streams and worker calls. It returns a report. | core, graph, run, work |
| [coord](../crates/tl-coord/src/lib.rs) | Requests → plan summary or run decisions. Owns admission, scheduling, journaling, provider checks, publication decisions and GC orchestration. | core, graph, run, work, job, catalog, plan |
| [node](../crates/tl-node/src/lib.rs) | One assignment → validated worker profile and borrowed execution. Owns process pools, resource limits, worker feedback and peer connections. | core, graph, job, net |
| [server](../crates/tl-server/src/lib.rs) | Credentials and store → borrowed project owner and trusted caller. Verifies source, scopes uploads and manages recovery. | core, source, graph, run, job, repo, storage |
| [cli](../crates/tl-cli/src/lib.rs) | Typed inputs for 26 commands, assembly for both deployments, presentation and exit codes. | core, source, graph, run, job, catalog, lang, gc, store, sql, exec, coord, node, server |

Only the store maps `UnitKey` and `ArtifactId` to physical layout. Store and planner exchange `tl-work` values. Store and retention policy exchange the `tl-run` inventory. The coordinator connects these operations.

## Planner entry points

| Function | Input → output |
| --- | --- |
| `resolve_targets` | Graph, names and selectors → anonymous target ports |
| `cache_rules` | Ordered `--cache` statements, current graph and names, optional historical graph and names, targets → bound rules |
| `derive_keys` | Request and borrowed base → opaque continuation and probe |
| `finalize_plan` | Continuation, probe result, input snapshots and pricing → ordered execution plan |
| `rekey_source_map` | Graph and historical KEEP map → updates the supplied source map |
| `resolve_commit` | Borrowed base → resolved historical graph |
| `resolve_historical` | Borrowed base, graph and mutable source map → historical graph with names rebound using the archived KEEP map |

## Develop independently

Use the [shared examples](../contracts/README.md) to compare both sides of a handoff. The JSON files are fixed test data. In-process calls use Rust values directly.

```sh
cargo test --locked -p tl-lang --test handoff
cargo test --locked -p tl-plan --test handoff
cargo test --locked -p tl-job --test jobs
cargo test --locked -p tl-coord --test handoff
cargo test --locked -p tl-store --test maintenance
cargo test --locked -p tl-cli --test assembly
```

The [stream test](../crates/tl-cli/tests/assembly/streams.rs) passes a lazy Arrow source through both SQL interfaces. The [assembly tests](../crates/tl-cli/tests/assembly/main.rs) count logical calls and exercise both routes using the real compiler, planner and coordinator with test-only providers. Physical request counts and deployment parity require the [runtime tests](project.md#deployment-parity-tests).
