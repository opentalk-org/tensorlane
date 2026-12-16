# Crate contracts

Open a crate's `src/lib.rs` to see its public functions, types, named exports and dependencies. Implementation modules stay private. Each link in the [crate map](#crate-map) goes to that file.

The workspace builds 19 libraries. The compiler, planner, project assembly, coordinator preparation and admission checks run today. The runtime traits describe work still to implement, including Git access, storage providers, the scheduler, worker processes, SQL execution and networking. There is no runnable `tl` yet.

## What each phase can see

```text
tl-lang   -> tl-core   tl-graph   tl-source
tl-plan   -> tl-core   tl-graph   tl-run      tl-work
tl-job    -> tl-core   tl-graph   tl-run      tl-work
tl-net    -> tl-core   tl-job
```

These are direct Cargo imports. The compiler can read an immutable snapshot, construct schemas and build a graph. Its dependency tree ends there. The planner can describe a stage and price it. It has no repository view or worker API. An assignment adds the worker, lease and bound inputs after planning. Only the transport exposes delivery operations.

The [compiler](../crates/tl-lang/tests/boundaries.md) and [planner](../crates/tl-plan/tests/boundaries.md) each test imports that Rust must reject. Their tests use the same dependency boundaries as production. No feature or re-export in `tl-core` exposes the later phases.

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

The server checks credentials and permissions at the process boundary. [Registry::authorize](../crates/tl-server/src/lib.rs) returns a reference to the existing owner and a trusted `Caller`. The handler calls that owner directly. There is no internal RPC, forwarding format or second decoding step. A store check in the coordinator catches an incorrectly routed caller. The host remains responsible for authorization.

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

The [coordinator](../crates/tl-coord/src/lib.rs) implements the next part. A client can submit a run directly. It needs a prior plan only if it wants to supply that plan's hash as a precondition.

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
StartedRun::dispatch         ->  Dispatch::assign   ->  node / exec / WorkerCall
WorkerEvents::report         <-  JobEvent          <-  progress and receipts
PublicationStore             <-  record, publish
```

Dispatch requires an admitted run and checks its store, run ID, revision and epoch. It returns on admission. Completion arrives separately. Validate each event against its assignment, live lease, epoch and sequence. Jobs share the run's revision. Data streams travel between workers and storage separately from events. A fully cached plan has no stages. The owner still handles run publication, and a cached follow run keeps listening for changes.

## Crate map

The last column lists all direct production dependencies within this workspace. Omit the `tl-` prefix when reading it. A trait describes the available operation. Its provider supplies the effects.

| Crate | Input → output and allowed effects | Imports |
| --- | --- | --- |
| [core](../crates/tl-core/src/lib.rs) | Errors, results, ordered collections, hashing and path validation. No domain records or I/O traits. | none |
| [source](../crates/tl-source/src/lib.rs) | Repository-relative paths → snapshot bytes via `Vfs`. Includes `InMemoryVfs` for callers with source bytes. | core |
| [graph](../crates/tl-graph/src/lib.rs) | Schemas, ports, calls and anonymous lineage → `DesiredGraph` and an ephemeral `SourceMap`. | core |
| [run](../crates/tl-run/src/lib.rs) | Run, store, commit and artifact identities, checked `GitRevision` and captured `GitRun` provenance. | core |
| [work](../crates/tl-work/src/lib.rs) | Logical versions, masks, unit keys, checkpoints, work volumes, `StageWork` and telemetry. No worker selection. | core, graph, run |
| [job](../crates/tl-job/src/lib.rs) | Assigned execution, capacity, heartbeat, job and worker IDs, leases, events and receipts. Pure validation. | core, graph, run, work |
| [lang](../crates/tl-lang/src/lib.rs) | Snapshot and schema validation → graph and ephemeral names, diagnostics, formatting, generated file contents or editor replies. Pure. | core, source, graph |
| [plan](../crates/tl-plan/src/lib.rs) | Graph, targets, base metadata and supplied facts → probes, resolved state and work. Pure. | core, graph, run, work |
| [repo](../crates/tl-repo/src/lib.rs) | Revision and dependency pins → repository snapshot. Owns Git capture, keep-refs and transfer. | core, source, run |
| [storage](../crates/tl-storage/src/lib.rs) | Physical keys, ranges, bytes and conditions → reads, writes and multipart operations. An exclusive owner has a separate delete capability. | core |
| [net](../crates/tl-net/src/lib.rs) | Assignment or cancellation → admission. Worker heartbeats and events return independently. Peer streams use credits. | core, job |
| [gc](../crates/tl-gc/src/lib.rs) | Inventory, active runs, policy and supplied time → pure collection plan. Apply via an exclusive `Reclaimer`. | core, run |
| [store](../crates/tl-store/src/lib.rs) | Logical artifact handles → metadata, Arrow batches and receipts. Owns physical layout, manifests, references, publication and sync. | core, graph, run, work, job, plan, storage, gc |
| [sql](../crates/tl-sql/src/lib.rs) | Logical queries and schemas → schema. Bound queries with readers or streams → batches. | core, graph, run, plan, store |
| [exec](../crates/tl-exec/src/lib.rs) | Pure machine steps → actions. The driver uses scoped artifact, SQL, stream, progress and worker operations. | core, graph, run, work, job, store, sql |
| [coord](../crates/tl-coord/src/lib.rs) | Project requests → plan summary or run decisions. Owns scheduling, logical reads, subscriptions and publication decisions. | core, graph, run, work, job, plan, net, gc, store, sql |
| [node](../crates/tl-node/src/lib.rs) | Assigned jobs → worker sessions, execution and events. Owns process pools, resources and peer connections. | core, graph, job, net, exec |
| [server](../crates/tl-server/src/lib.rs) | Credentials and store → authorized owner. Verifies source, scopes uploads and manages recovery. | core, source, graph, run, job, repo, storage, net, store, coord |
| [cli](../crates/tl-cli/src/lib.rs) | Typed inputs for 26 commands, project and node assembly, presentation and exit codes. | core, source, graph, run, lang, net, store, sql, coord, node, server |

The store consumes the planner's probe types and GC's inventory types. This keeps physical storage out of both decision makers. Journal records use `tl-job` values directly. This lets the store record progress without linking the transport. Only the store maps `UnitKey` and `ArtifactId` to physical layout.

## Planner entry points

| Function | Input → output |
| --- | --- |
| `resolve_targets` | Graph, names and selectors → anonymous target ports |
| `cache_rules` | Ordered `--cache` statements, current graph and names, optional historical graph and names, targets → bound rules |
| `derive_keys` | Request and borrowed base → opaque continuation and probe |
| `finalize_plan` | Continuation, probe result, input snapshots and pricing → ordered execution plan |
| `rekey_source_map` | Graph and historical KEEP map → updates the supplied source map |
| `resolve_commit` | Borrowed base → resolved historical graph |

## Develop independently

Use the [shared examples](../contracts/README.md) to compare both sides of a handoff. The JSON files are fixed test data. In-process calls use Rust values directly.

```sh
cargo test --locked -p tl-lang --test handoff
cargo test --locked -p tl-plan --test handoff
cargo test --locked -p tl-job --test jobs
cargo test --locked -p tl-cli --test assembly
```

The [assembly tests](../crates/tl-cli/tests/assembly.rs) count logical calls and exercise both routes using the real compiler, planner and coordinator with test-only providers. Physical request counts and deployment parity require the [runtime tests](project.md#deployment-parity-tests).
