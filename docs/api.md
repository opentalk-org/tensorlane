# Tensorlane library API

Regenerate with `uv run scripts/api.py`. [Source](../scripts/api.py) reads crate manifests and Rust syntax trees. Links open declarations, including type fields and trait bounds. Short names omit the common `tl-` prefix.

These are current interfaces. The [storage design](storage.md) specifies the target providers, [publication transaction](storage.md#publication) and [recovery](storage.md#recovery-and-migration).

## Operation paths

```text
verified Vfs ──→ lang ──→ Compilation { graph, names }
                                      │
selectors + cache directives ───→ plan.PlanRequest::bind
                                      │
                         coord owns preparation
                     ┌────────────────┴───────────────┐
                preview                            run
              PlanSummary                Scheduler::start → decisions
                                                │ dispatch
                                     node → session → exec.Driver
```

Read each row left to right. The paths name the participating interfaces. [Assembly](architecture.md#assembly) shows which calls are wired today. A preview and a run each invoke preparation independently.

| Operation | Calls and data flow | Ownership |
| --- | --- | --- |
| Host startup | [`cli.project`](../crates/tl-cli/src/lib.rs#L30) → [`lang.Frontend::new`](../crates/tl-lang/src/lib.rs#L32) → [`coord.Coordinator::new`](../crates/tl-coord/src/lib.rs#L107) | One owner and a checked compiler hook per project. |
| Authorize | [`server.Registry::authorize`](../crates/tl-server/src/lib.rs#L33) | Borrow the owner and the trusted Caller. |
| Compile | [`server.SourcePolicy::compile_at`](../crates/tl-server/src/lib.rs#L72) → [`server.SourcePolicy::verify`](../crates/tl-server/src/lib.rs#L71) → [`repo.Repository::at_commit`](../crates/tl-repo/src/lib.rs#L19) → [`server.CompilerHook::compile`](../crates/tl-server/src/lib.rs#L65) → [`lang.Frontend::compile`](../crates/tl-lang/src/lib.rs#L38) | Verify provenance before opening a snapshot. Compilation pairs the graph with local names. |
| SQL typing | [`lang.SqlLogicalValidator::validate`](../crates/tl-lang/src/lib.rs#L14) → [`sql.Logical::validate_view`](../crates/tl-sql/src/lib.rs#L14) | Only normalized SQL and input schemas reach the validator. |
| Select | [`plan.PlanRequest::bind`](../crates/tl-plan/src/lib.rs#L102) | Resolve targets and optional cache directives before dropping display names. |
| Prepare | [`catalog.Scoped::store`](../crates/tl-catalog/src/lib.rs#L81) → [`catalog.Catalog::base`](../crates/tl-catalog/src/lib.rs#L90) → [`plan.derive_keys`](../crates/tl-plan/src/lib.rs#L142) → [`catalog.Catalog::probe`](../crates/tl-catalog/src/lib.rs#L99) → [`plan.finalize_plan`](../crates/tl-plan/src/lib.rs#L159) | Both paths use [owner preparation](../crates/tl-coord/src/owner.rs). The owner keeps DerivedKeys and sends one ProbeSpec. |
| Preview | [`coord.Coordinator::plan`](../crates/tl-coord/src/lib.rs#L158) | Return PlanSummary. No scheduling. |
| Run | [`coord.Coordinator::start_run`](../crates/tl-coord/src/lib.rs#L165) → [`coord.Scheduler::start`](../crates/tl-coord/src/lib.rs#L365) | Start from a captured GitRun. A stale plan hash fails before admission. |
| Node startup | [`cli.node`](../crates/tl-cli/src/lib.rs#L45) → [`node.ComputeHost::bind`](../crates/tl-node/src/lib.rs#L56) → [`node.WorkerEvents::heartbeat`](../crates/tl-node/src/lib.rs#L48) | Install feedback before advertising capacity. |
| Dispatch | [`coord.StartedRun::dispatch`](../crates/tl-coord/src/lib.rs#L186) → [`coord.Dispatch::assign`](../crates/tl-coord/src/lib.rs#L30) | Validate the lease and revision. Admission and completion are separate events. |
| Worker | [`cli.execute_compute`](../crates/tl-cli/src/lib.rs#L66) → [`node.WorkerProfile::from_compute`](../crates/tl-node/src/lib.rs#L19) → [`node.WorkerPool::acquire`](../crates/tl-node/src/lib.rs#L38) → [`exec.Driver::execute`](../crates/tl-exec/src/lib.rs#L281) | Validate before acquiring a session. The driver receives a borrowed Task. |
| Execution contract | [`exec.Machine::start`](../crates/tl-exec/src/lib.rs#L90) → [`exec.Machine::step`](../crates/tl-exec/src/lib.rs#L91) | A borrowed Task and successive input events yield actions. A driver supplies I/O. |
| Progress contract | [`coord.ActiveJob::accept`](../crates/tl-coord/src/lib.rs#L224) → [`coord.RunJournal::record`](../crates/tl-coord/src/lib.rs#L53) | Only validated events can enter the journal. |
| Publication contract | [`coord.Scheduler::transition`](../crates/tl-coord/src/lib.rs#L368) → [`store.PublicationStore::publish`](../crates/tl-store/src/lib.rs#L35) | A publish decision carries run results. The owner must build the manifest and fence the write. |
| Historical read | [`plan.resolve_historical`](../crates/tl-plan/src/lib.rs#L174) | Use the archived KEEP map to resolve names against the selected commit. |
| SQL | [`cli.query`](../crates/tl-cli/src/lib.rs#L92) → [`coord.Coordinator::query`](../crates/tl-coord/src/lib.rs#L117) → [`sql.Engine::query`](../crates/tl-sql/src/lib.rs#L26) → [`store.ArtifactReader::scan`](../crates/tl-store/src/lib.rs#L17) | Check store identities first. The reader supplies batches on demand. |
| GC preview | [`cli.collect`](../crates/tl-cli/src/lib.rs#L108) → [`coord.Coordinator::collect`](../crates/tl-coord/src/lib.rs#L137) → [`store.Maintenance::inventory`](../crates/tl-store/src/lib.rs#L59) → [`gc.RetentionPolicy::plan_gc`](../crates/tl-gc/src/lib.rs#L32) | Preview ends with a logical plan. |
| GC apply | [`store.apply_gc`](../crates/tl-store/src/lib.rs#L94) → [`store.Maintenance::exclusive`](../crates/tl-store/src/lib.rs#L60) → [`store.Reclaimer::tombstone`](../crates/tl-store/src/lib.rs#L46) → [`store.Reclaimer::delete`](../crates/tl-store/src/lib.rs#L52) | Fence on the inventory epoch. Only a committed tombstone permits deletion. |

## Crate dependencies

Each arrow points from a library to a direct workspace dependency. Development dependencies are excluded. The [Python worker](runtime.md#native-python-worker) loads `tl-python` at runtime, so it appears as a standalone node.

```mermaid
flowchart LR
    tl-catalog --> tl-core & tl-graph & tl-run & tl-work
    tl-cli --> tl-catalog & tl-coord & tl-core & tl-exec & tl-gc & tl-graph & tl-job & tl-lang & tl-node & tl-repo & tl-run & tl-server & tl-source & tl-sql & tl-store
    tl-coord --> tl-catalog & tl-core & tl-graph & tl-job & tl-plan & tl-run & tl-work
    tl-exec --> tl-core & tl-graph & tl-run & tl-work
    tl-gc --> tl-core & tl-run
    tl-graph --> tl-core
    tl-job --> tl-core & tl-graph & tl-run & tl-work
    tl-lang --> tl-core & tl-graph & tl-source
    tl-net --> tl-core
    tl-node --> tl-core & tl-graph & tl-job & tl-net
    tl-plan --> tl-core & tl-graph & tl-run & tl-work
    tl-python
    tl-repo --> tl-core & tl-run & tl-source
    tl-run --> tl-core
    tl-server --> tl-core & tl-graph & tl-job & tl-repo & tl-run & tl-source & tl-storage
    tl-source --> tl-core
    tl-sql --> tl-catalog & tl-core & tl-graph & tl-work
    tl-storage --> tl-core
    tl-store --> tl-catalog & tl-core & tl-graph & tl-run & tl-storage & tl-work
    tl-work --> tl-core & tl-graph & tl-run
```

| Library | Imports | Imported by |
| --- | --- | --- |
| [tl-catalog](#tl-catalog) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli), [coord](#tl-coord), [sql](#tl-sql), [store](#tl-store) |
| [tl-cli](#tl-cli) | [catalog](#tl-catalog), [coord](#tl-coord), [core](#tl-core), [exec](#tl-exec), [gc](#tl-gc), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [node](#tl-node), [repo](#tl-repo), [run](#tl-run), [server](#tl-server), [source](#tl-source), [sql](#tl-sql), [store](#tl-store) | — |
| [tl-coord](#tl-coord) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [plan](#tl-plan), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli) |
| [tl-core](#tl-core) | — | [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [gc](#tl-gc), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [net](#tl-net), [node](#tl-node), [plan](#tl-plan), [repo](#tl-repo), [run](#tl-run), [server](#tl-server), [source](#tl-source), [sql](#tl-sql), [storage](#tl-storage), [store](#tl-store), [work](#tl-work) |
| [tl-exec](#tl-exec) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli) |
| [tl-gc](#tl-gc) | [core](#tl-core), [run](#tl-run) | [cli](#tl-cli) |
| [tl-graph](#tl-graph) | [core](#tl-core) | [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [job](#tl-job), [lang](#tl-lang), [node](#tl-node), [plan](#tl-plan), [server](#tl-server), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) |
| [tl-job](#tl-job) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli), [coord](#tl-coord), [node](#tl-node), [server](#tl-server) |
| [tl-lang](#tl-lang) | [core](#tl-core), [graph](#tl-graph), [source](#tl-source) | [cli](#tl-cli) |
| [tl-net](#tl-net) | [core](#tl-core) | [node](#tl-node) |
| [tl-node](#tl-node) | [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [net](#tl-net) | [cli](#tl-cli) |
| [tl-plan](#tl-plan) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [coord](#tl-coord) |
| [tl-python](#tl-python) | — | — |
| [tl-repo](#tl-repo) | [core](#tl-core), [run](#tl-run), [source](#tl-source) | [cli](#tl-cli), [server](#tl-server) |
| [tl-run](#tl-run) | [core](#tl-core) | [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [gc](#tl-gc), [job](#tl-job), [plan](#tl-plan), [repo](#tl-repo), [server](#tl-server), [store](#tl-store), [work](#tl-work) |
| [tl-server](#tl-server) | [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [repo](#tl-repo), [run](#tl-run), [source](#tl-source), [storage](#tl-storage) | [cli](#tl-cli) |
| [tl-source](#tl-source) | [core](#tl-core) | [cli](#tl-cli), [lang](#tl-lang), [repo](#tl-repo), [server](#tl-server) |
| [tl-sql](#tl-sql) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [work](#tl-work) | [cli](#tl-cli) |
| [tl-storage](#tl-storage) | [core](#tl-core) | [server](#tl-server), [store](#tl-store) |
| [tl-store](#tl-store) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [storage](#tl-storage), [work](#tl-work) | [cli](#tl-cli) |
| [tl-work](#tl-work) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run) | [catalog](#tl-catalog), [coord](#tl-coord), [exec](#tl-exec), [job](#tl-job), [plan](#tl-plan), [sql](#tl-sql), [store](#tl-store) |

## tl-catalog
Logical metadata for planning, queries, transfers and publication. Catalog providers supply read-only base and probe operations. [Source](../crates/tl-catalog/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`CommitManifest`](../crates/tl-catalog/src/lib.rs#L15) · [`RefEntry`](../crates/tl-catalog/src/lib.rs#L34) · [`PinEntry`](../crates/tl-catalog/src/lib.rs#L39) · [`PlanningBase`](../crates/tl-catalog/src/lib.rs#L51) · [`Scoped`](../crates/tl-catalog/src/lib.rs#L80) · [`Catalog`](../crates/tl-catalog/src/lib.rs#L86) · [`Head`](../crates/tl-catalog/src/lib.rs#L107) · [`Publication`](../crates/tl-catalog/src/lib.rs#L117) · [`RefEdit`](../crates/tl-catalog/src/lib.rs#L122) · [`Transfer`](../crates/tl-catalog/src/lib.rs#L131) · [`Edit`](../crates/tl-catalog/src/lib.rs#L138) · [`Scalar`](../crates/tl-catalog/src/lib.rs#L145) · [`Parameters`](../crates/tl-catalog/src/lib.rs#L154) · [`Query`](../crates/tl-catalog/src/lib.rs#L160) · [`CatalogView`](../crates/tl-catalog/src/lib.rs#L167)

- [`fn PlanningBase::snapshot(&self) -> BaseSnapshot<'_>`](../crates/tl-catalog/src/lib.rs#L63)
- [`fn Scoped::store(&self) -> &StoreId`](../crates/tl-catalog/src/lib.rs#L81) *trait*
- [`fn Catalog::base(&self, caller: &Caller, branch: &str, from: Option<&str>, retry: Option<&RunId>) -> impl Future<Output = Result<PlanningBase>> + Send`](../crates/tl-catalog/src/lib.rs#L90) *trait*
- [`fn Catalog::probe(&self, base: &PlanningBase, spec: &ProbeSpec) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send`](../crates/tl-catalog/src/lib.rs#L99) *trait*

## tl-cli
Typed command inputs, application wiring and presentation for the library workspace. Connects supplied services. The coordinator owns admission and the node owns worker sessions. [Source](../crates/tl-cli/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Target`](../crates/tl-cli/src/lib.rs#L142) · [`Selection`](../crates/tl-cli/src/lib.rs#L147) · [`Format`](../crates/tl-cli/src/lib.rs#L154) · [`PinCommand`](../crates/tl-cli/src/lib.rs#L161) · [`SecretCommand`](../crates/tl-cli/src/lib.rs#L167) · [`Role`](../crates/tl-cli/src/lib.rs#L173) · [`AuthCommand`](../crates/tl-cli/src/lib.rs#L179) · [`NodeCommand`](../crates/tl-cli/src/lib.rs#L186) · [`GcCommand`](../crates/tl-cli/src/lib.rs#L192) · [`Command`](../crates/tl-cli/src/lib.rs#L200) · [`Invocation`](../crates/tl-cli/src/lib.rs#L229)

- [`fn project<C: Catalog, D: Dispatch>(store: StoreId, catalog: C, workers: D, sql: impl Logical) -> (Coordinator<C, D>, impl CompilerHook)`](../crates/tl-cli/src/lib.rs#L30)
- [`async fn node<N: ComputeHost + Dispatch>(mut host: N, events: impl WorkerEvents + Clone + 'static) -> Result<N>`](../crates/tl-cli/src/lib.rs#L45)
- [`async fn execute_compute<P: WorkerPool>(job: &JobAssignment, abi: String, pool: &P, driver: &impl Driver, sql: &impl View, progress: &mut impl Progress) -> Result<Report> where P::Session: WorkerCall`](../crates/tl-cli/src/lib.rs#L66)
- [`async fn query<E: Engine>(owner: &Coordinator<impl Catalog, impl Dispatch>, caller: &Caller, query: Query, views: &[CatalogView<'_>], engine: &E, reader: &impl ArtifactReader) -> Result<E::Output>`](../crates/tl-cli/src/lib.rs#L92)
- [`async fn collect<P: RetentionPolicy>(owner: &Coordinator<impl Catalog, impl Dispatch>, caller: &Caller, store: &impl Maintenance, dry_run: bool, active: &ActiveRuns, policy: &Retention, now_s: u64) -> Result<GcResult>`](../crates/tl-cli/src/lib.rs#L108)
- [`fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8>`](../crates/tl-cli/src/lib.rs#L133)
- [`fn repository_tool(command: Command, json: bool) -> Result<u8>`](../crates/tl-cli/src/lib.rs#L238)

## tl-coord
One store owner for local and hosted projects. Previews and runs share preparation. Reads catalog metadata, checks provider scope and dispatches jobs. Scheduler decisions are pure. [Source](../crates/tl-coord/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Dispatch`](../crates/tl-coord/src/lib.rs#L29) · [`ActiveJob`](../crates/tl-coord/src/lib.rs#L35) · [`AcceptedEvent`](../crates/tl-coord/src/lib.rs#L43) · [`RunJournal`](../crates/tl-coord/src/lib.rs#L52) · [`Coordinator`](../crates/tl-coord/src/lib.rs#L58) · [`StartedRun`](../crates/tl-coord/src/lib.rs#L66) · [`PlanSummary`](../crates/tl-coord/src/lib.rs#L73) · [`RunRequest`](../crates/tl-coord/src/lib.rs#L81) · [`RunState`](../crates/tl-coord/src/lib.rs#L87) · [`Status`](../crates/tl-coord/src/lib.rs#L97) · [`Subscription`](../crates/tl-coord/src/lib.rs#L229) · [`Runs`](../crates/tl-coord/src/lib.rs#L236) · [`Tables`](../crates/tl-coord/src/lib.rs#L249) · [`GcResult`](../crates/tl-coord/src/lib.rs#L261) · [`History`](../crates/tl-coord/src/lib.rs#L266) · [`Transfers`](../crates/tl-coord/src/lib.rs#L283) · [`StoreApi`](../crates/tl-coord/src/lib.rs#L311) · [`Placement`](../crates/tl-coord/src/lib.rs#L314) · [`RunScope`](../crates/tl-coord/src/lib.rs#L327) · [`RunResults`](../crates/tl-coord/src/lib.rs#L335) · [`Outcome`](../crates/tl-coord/src/lib.rs#L346) · [`Scheduler`](../crates/tl-coord/src/lib.rs#L360) · [`Fact`](../crates/tl-coord/src/lib.rs#L371) · [`Decision`](../crates/tl-coord/src/lib.rs#L394)

- [`fn Dispatch::assign(&self, job: JobAssignment) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L30) *trait*
- [`fn Dispatch::cancel(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L31) *trait*
- [`fn AcceptedEvent::event(&self) -> &JobEvent`](../crates/tl-coord/src/lib.rs#L46)
- [`fn RunJournal::record(&self, accepted: &[AcceptedEvent]) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L53) *trait*
- [`fn Coordinator::new(store: StoreId, catalog: C, workers: D) -> Self`](../crates/tl-coord/src/lib.rs#L107)
- [`fn Coordinator::store(&self) -> &StoreId`](../crates/tl-coord/src/lib.rs#L111)
- [`async fn Coordinator::query<B>(&self, caller: &Caller, provider: &StoreId, query: Query, views: &[CatalogView<'_>], run: impl AsyncFnOnce(Query, &[CatalogView<'_>]) -> Result<B>) -> Result<B> where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-coord/src/lib.rs#L117)
- [`async fn Coordinator::collect(&self, caller: &Caller, provider: &StoreId, dry_run: bool, inventory: impl AsyncFnOnce() -> Result<LiveObjectGraph>, decide: impl FnOnce(&LiveObjectGraph) -> Result<GcPlan>, apply: impl AsyncFnOnce(GcPlan) -> Result<Reclaimed>) -> Result<GcResult>`](../crates/tl-coord/src/lib.rs#L137)
- [`async fn Coordinator::plan(&self, caller: &Caller, request: &PlanRequest) -> Result<PlanSummary>`](../crates/tl-coord/src/lib.rs#L158)
- [`async fn Coordinator::start_run<S: Scheduler>(&self, caller: &Caller, request: RunRequest, created_at_s: u64) -> Result<(StartedRun<S, D>, Vec<Decision>)>`](../crates/tl-coord/src/lib.rs#L165)
- [`fn StartedRun::scope(&self) -> &RunScope`](../crates/tl-coord/src/lib.rs#L181)
- [`async fn StartedRun::dispatch(&self, job: JobAssignment) -> Result<()>`](../crates/tl-coord/src/lib.rs#L186)
- [`async fn StartedRun::cancel(&self, lease: &Lease) -> Result<()>`](../crates/tl-coord/src/lib.rs#L191)
- [`fn RunScope::assign(&self, job: JobId, worker: WorkerId, generation: u64, resources: Capacity, task: JobTask) -> Result<JobAssignment>`](../crates/tl-coord/src/lib.rs#L198)
- [`fn RunScope::track(&self, assignment: JobAssignment) -> Result<ActiveJob>`](../crates/tl-coord/src/lib.rs#L211)
- [`fn ActiveJob::revoke(&mut self)`](../crates/tl-coord/src/lib.rs#L218)
- [`fn ActiveJob::accept(&mut self, live_epoch: u64, event: JobEvent) -> Result<AcceptedEvent>`](../crates/tl-coord/src/lib.rs#L224)
- [`fn Subscription::initial(&self) -> &Status`](../crates/tl-coord/src/lib.rs#L232) *trait*
- [`fn Subscription::next(&mut self) -> impl Future<Output = Result<Option<Status>>> + Send`](../crates/tl-coord/src/lib.rs#L233) *trait*
- [`fn Runs::plan(&self, caller: &Caller, request: &PlanRequest) -> impl Future<Output = Result<PlanSummary>> + Send`](../crates/tl-coord/src/lib.rs#L238) *trait*
- [`fn Runs::run(&self, caller: &Caller, request: RunRequest) -> impl Future<Output = Result<Self::Events>> + Send`](../crates/tl-coord/src/lib.rs#L244) *trait*
- [`fn Runs::observe(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<Self::Events>> + Send`](../crates/tl-coord/src/lib.rs#L245) *trait*
- [`fn Runs::cancel(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L246) *trait*
- [`fn Tables::sql(&self, caller: &Caller, query: Query) -> impl Future<Output = Result<Self::Stream>> + Send`](../crates/tl-coord/src/lib.rs#L251) *trait*
- [`fn Tables::edit(&self, caller: &Caller, head: Head, table: TargetPort, change: Edit<RecordBatch>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-coord/src/lib.rs#L252) *trait*
- [`fn History::refs(&self, caller: &Caller) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send`](../crates/tl-coord/src/lib.rs#L267) *trait*
- [`fn History::pins(&self, caller: &Caller) -> impl Future<Output = Result<Vec<PinEntry>>> + Send`](../crates/tl-coord/src/lib.rs#L268) *trait*
- [`fn History::resolve(&self, caller: &Caller, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send`](../crates/tl-coord/src/lib.rs#L269) *trait*
- [`fn History::edit_ref(&self, caller: &Caller, edit: RefEdit) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L274) *trait*
- [`fn History::gc(&self, caller: &Caller, policy: Retention, dry_run: bool) -> impl Future<Output = Result<GcResult>> + Send`](../crates/tl-coord/src/lib.rs#L275) *trait*
- [`fn Transfers::fetch(&self, caller: &Caller, remote: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send`](../crates/tl-coord/src/lib.rs#L284) *trait*
- [`fn Transfers::pull(&self, caller: &Caller, transfer: Transfer, slice: Option<Query>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-coord/src/lib.rs#L290) *trait*
- [`fn Transfers::plan_push(&self, caller: &Caller, head: &Head, manifest: &CommitManifest) -> impl Future<Output = Result<Transfer>> + Send`](../crates/tl-coord/src/lib.rs#L296) *trait*
- [`fn Transfers::commit_push(&self, caller: &Caller, head: Head, transfer: Transfer) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-coord/src/lib.rs#L302) *trait*
- [`fn Outcome::published(&self, result: Publication) -> Result<RunState>`](../crates/tl-coord/src/lib.rs#L355)
- [`fn Scheduler::select_node(job: &Placement, available: &[Heartbeat]) -> Option<WorkerId>`](../crates/tl-coord/src/lib.rs#L363) *trait*
- [`fn Scheduler::start(plan: ExecutionPlan, scope: &RunScope) -> Result<(Self, Vec<Decision>)> where Self: Sized`](../crates/tl-coord/src/lib.rs#L365) *trait*
- [`fn Scheduler::transition(&mut self, fact: Fact) -> Result<Vec<Decision>>`](../crates/tl-coord/src/lib.rs#L368) *trait*

## tl-core
Shared errors, hashing, ordered collections and repository path checks. Pure functions and values. Path checks never open files. [Source](../crates/tl-core/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Hash`](../crates/tl-core/src/lib.rs#L8) · [`Digest`](../crates/tl-core/src/lib.rs#L11) · [`Error`](../crates/tl-core/src/lib.rs#L39) · [`Result`](../crates/tl-core/src/lib.rs#L49)

**Re-exports** [`Map`](../crates/tl-core/src/lib.rs#L6) · [`Set`](../crates/tl-core/src/lib.rs#L6)

- [`fn Digest::new(domain: &str) -> Self`](../crates/tl-core/src/lib.rs#L14)
- [`fn Digest::add(&mut self, field: &[u8])`](../crates/tl-core/src/lib.rs#L20)
- [`fn Digest::finish(self) -> Hash`](../crates/tl-core/src/lib.rs#L25)
- [`fn digest(domain: &str, values: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Hash`](../crates/tl-core/src/lib.rs#L30)
- [`fn Error::context(mut self, site: &str) -> Self`](../crates/tl-core/src/lib.rs#L69)
- [`fn invalid(msg: impl Into<String>) -> Error`](../crates/tl-core/src/lib.rs#L100)
- [`fn runtime(e: impl std::fmt::Display) -> Error`](../crates/tl-core/src/lib.rs#L103)
- [`fn repo_path(path: &str) -> Result<&str>`](../crates/tl-core/src/lib.rs#L108)

## tl-exec
Pure execution transitions and a driver for one borrowed task. The driver receives scoped streams, worker calls, a SQL view and progress reporting. [Source](../crates/tl-exec/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`InputEvent`](../crates/tl-exec/src/lib.rs#L20) · [`Action`](../crates/tl-exec/src/lib.rs#L61) · [`Task`](../crates/tl-exec/src/lib.rs#L77) · [`Machine`](../crates/tl-exec/src/lib.rs#L89) · [`LoopBody`](../crates/tl-exec/src/lib.rs#L99) · [`LoopDriver`](../crates/tl-exec/src/lib.rs#L125) · [`Invocation`](../crates/tl-exec/src/lib.rs#L144) · [`Emission`](../crates/tl-exec/src/lib.rs#L193) · [`Output`](../crates/tl-exec/src/lib.rs#L200) · [`WorkerCall`](../crates/tl-exec/src/lib.rs#L206) · [`Progress`](../crates/tl-exec/src/lib.rs#L218) · [`Report`](../crates/tl-exec/src/lib.rs#L229) · [`Read`](../crates/tl-exec/src/lib.rs#L238) · [`Streams`](../crates/tl-exec/src/lib.rs#L267) · [`Driver`](../crates/tl-exec/src/lib.rs#L280) · [`InvocationId`](../crates/tl-exec/src/lib.rs#L295)

- [`fn InputEvent::iteration(operation: &OpNode, iteration: u32, values: impl IntoIterator<Item = Option<bool>>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L36)
- [`fn Machine::start(task: Task<'_>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L90) *trait*
- [`fn Machine::step(&mut self, event: InputEvent) -> Result<Vec<Action>>`](../crates/tl-exec/src/lib.rs#L91) *trait*
- [`fn LoopBody::evaluate(&mut self, task: Task<'_>, iteration: u32, previous: Option<&Self::Snapshot>) -> impl Future<Output = Result<(Self::Snapshot, Self::Predicate)>> + Send`](../crates/tl-exec/src/lib.rs#L103) *trait*
- [`fn LoopBody::seal(&mut self, task: Task<'_>, iteration: u32, snapshot: &Self::Snapshot, stop: bool) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L113) *trait*
- [`fn LoopBody::cancelled(&self) -> bool`](../crates/tl-exec/src/lib.rs#L121) *trait*
- [`fn LoopDriver::new(task: Task<'a>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L133)
- [`async fn LoopDriver::run(&mut self, body: &mut impl LoopBody<Snapshot = S>) -> Result<&S>`](../crates/tl-exec/src/lib.rs#L139)
- [`fn Invocation::bind(operation: &'a OpNode, actor: Option<&'a ActorId>, batches: Map<SlotKey, RecordBatch>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L157)
- [`fn Output::emit(&mut self, item: Emission) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L201) *trait*
- [`fn WorkerCall::call(&mut self, input: Invocation<'_>, output: &mut impl Output) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L207) *trait*
- [`fn WorkerCall::cancelled(&self) -> bool`](../crates/tl-exec/src/lib.rs#L212) *trait*
- [`fn WorkerCall::actor_log(&self) -> &Map<BucketKey, CheckpointRef>`](../crates/tl-exec/src/lib.rs#L213) *trait*
- [`fn Progress::committed(&mut self, receipt: UnitReceipt) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L219) *trait*
- [`fn Progress::skipped(&mut self, artifact: ArtifactId) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L220) *trait*
- [`fn Progress::persistence(&mut self, mode: PersistMode) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L221) *trait*
- [`fn Progress::checkpoint(&mut self, bucket: BucketKey, checkpoint: CheckpointRef) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L222) *trait*
- [`fn Read::validate(self, task: Task<'_>) -> Result<()>`](../crates/tl-exec/src/lib.rs#L244)
- [`fn Streams::input(&self, read: Read<'_>) -> impl Future<Output = Result<Self::Input>> + Send`](../crates/tl-exec/src/lib.rs#L269) *trait*
- [`fn Streams::emit(&self, item: Emission) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L270) *trait*
- [`fn Streams::persist(&self, destination: Destination, batches: impl Stream<Item = Result<RecordBatch>> + Send) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-exec/src/lib.rs#L271) *trait*
- [`fn Driver::execute<B>(&self, task: Task<'_>, view: impl Fn(&SqlSpec, Vec<Self::Input>) -> B + Send + Sync, worker: &mut impl WorkerCall, progress: &mut impl Progress) -> impl Future<Output = Result<Report>> + Send where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-exec/src/lib.rs#L281) *trait*
- [`fn Task::input_digest(self, id: InvocationId<'_>, versions: &Map<SlotKey, Hash>, ready_order: Option<&Hash>) -> Result<Hash>`](../crates/tl-exec/src/lib.rs#L327)

## tl-gc
Decide which logical objects to retain using inventory, active runs and supplied time. Pure policy. The store performs deletion under exclusive access. [Source](../crates/tl-gc/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`MIN_ORPHAN_GRACE_S`](../crates/tl-gc/src/lib.rs#L7) · [`ActiveRuns`](../crates/tl-gc/src/lib.rs#L10) · [`RetentionPolicy`](../crates/tl-gc/src/lib.rs#L28)

- [`fn effective_grace_s(policy: &Retention) -> u64`](../crates/tl-gc/src/lib.rs#L17)
- [`fn ActiveRuns::protects(&self, id: &ArtifactId) -> bool`](../crates/tl-gc/src/lib.rs#L23)
- [`fn RetentionPolicy::plan_gc(graph: &LiveObjectGraph, active: &ActiveRuns, policy: &Retention, now_s: u64) -> Result<GcPlan>`](../crates/tl-gc/src/lib.rs#L32) *trait*

## tl-graph
Checked computations, schemas, anonymous identities and source names. Data only. Compilation keeps the serializable graph separate from local names. [Source](../crates/tl-graph/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Compilation`](../crates/tl-graph/src/lib.rs#L10) · [`NodeId`](../crates/tl-graph/src/lib.rs#L15) · [`ActorId`](../crates/tl-graph/src/lib.rs#L16) · [`PortId`](../crates/tl-graph/src/lib.rs#L17) · [`SlotKey`](../crates/tl-graph/src/lib.rs#L18) · [`LineageId`](../crates/tl-graph/src/lib.rs#L22) · [`TargetPort`](../crates/tl-graph/src/lib.rs#L32) · [`InputRef`](../crates/tl-graph/src/lib.rs#L46) · [`PortRef`](../crates/tl-graph/src/lib.rs#L61) · [`SourceMap`](../crates/tl-graph/src/lib.rs#L70) · [`DesiredGraph`](../crates/tl-graph/src/lib.rs#L82) · [`PersistMode`](../crates/tl-graph/src/lib.rs#L88) · [`Runtime`](../crates/tl-graph/src/lib.rs#L94) · [`ComputeShape`](../crates/tl-graph/src/lib.rs#L99) · [`TuneHints`](../crates/tl-graph/src/lib.rs#L108) · [`ActorSpec`](../crates/tl-graph/src/lib.rs#L111) · [`InputSpec`](../crates/tl-graph/src/lib.rs#L119) · [`SqlSpec`](../crates/tl-graph/src/lib.rs#L128) · [`OpKind`](../crates/tl-graph/src/lib.rs#L139) · [`OpNode`](../crates/tl-graph/src/lib.rs#L157) · [`LoopExport`](../crates/tl-graph/src/lib.rs#L198) · [`LoopBindings`](../crates/tl-graph/src/lib.rs#L205) · [`InvocationScope`](../crates/tl-graph/src/lib.rs#L228) · [`RankAssignment`](../crates/tl-graph/src/lib.rs#L248) · [`InputOrder`](../crates/tl-graph/src/lib.rs#L254) · [`Delivery`](../crates/tl-graph/src/lib.rs#L261) · [`OutputDelivery`](../crates/tl-graph/src/lib.rs#L273) · [`CallSpec`](../crates/tl-graph/src/lib.rs#L284) · [`Arg`](../crates/tl-graph/src/lib.rs#L296) · [`Projection`](../crates/tl-graph/src/lib.rs#L307) · [`TypeSpec`](../crates/tl-graph/src/lib.rs#L362) · [`Field`](../crates/tl-graph/src/lib.rs#L377) · [`Schema`](../crates/tl-graph/src/lib.rs#L382)

- [`fn TargetPort::version_hash(&self, reference: &str) -> Hash`](../crates/tl-graph/src/lib.rs#L38)
- [`fn InputRef::target(&self) -> TargetPort`](../crates/tl-graph/src/lib.rs#L52)
- [`fn InputRef::at(&self, index: usize) -> Self`](../crates/tl-graph/src/lib.rs#L55)
- [`fn SourceMap::target(&self, path: &str) -> Option<impl Iterator<Item = &InputRef>>`](../crates/tl-graph/src/lib.rs#L76)
- [`fn lineage(op: &str, inputs: &Map<SlotKey, InputRef>) -> LineageId`](../crates/tl-graph/src/lib.rs#L168)
- [`fn DesiredGraph::insert(&mut self, mut node: OpNode) -> Result<NodeId>`](../crates/tl-graph/src/lib.rs#L172)
- [`fn same_outputs(left: &Map<PortId, Schema>, right: &Map<PortId, Schema>) -> bool`](../crates/tl-graph/src/lib.rs#L188)
- [`fn LoopBindings::hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash`](../crates/tl-graph/src/lib.rs#L211)
- [`fn LoopBindings::captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef>`](../crates/tl-graph/src/lib.rs#L214)
- [`fn LoopBindings::inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef>`](../crates/tl-graph/src/lib.rs#L217)
- [`fn CallSpec::vectorized(&self) -> bool`](../crates/tl-graph/src/lib.rs#L313)
- [`fn CallSpec::participants(&self) -> impl Iterator<Item = &SlotKey>`](../crates/tl-graph/src/lib.rs#L319)
- [`fn CallSpec::group_slot(domain: &str, position: usize) -> SlotKey`](../crates/tl-graph/src/lib.rs#L326)
- [`fn OpNode::routes_alternatives(&self) -> bool`](../crates/tl-graph/src/lib.rs#L334)
- [`fn OpNode::has_side_inputs(&self) -> bool`](../crates/tl-graph/src/lib.rs#L340)
- [`fn OpNode::input_delivery(&self, slot: &str) -> Option<Delivery>`](../crates/tl-graph/src/lib.rs#L346)
- [`fn Field::new(name: impl Into<String>, ty: TypeSpec) -> Self`](../crates/tl-graph/src/lib.rs#L384)
- [`fn TypeSpec::accepts(&self, source: &Self) -> bool`](../crates/tl-graph/src/lib.rs#L389)

## tl-job
Worker assignments, capacity, leases and ordered progress events. Validates supplied values without contacting workers or storage. [Source](../crates/tl-job/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`WorkerId`](../crates/tl-job/src/lib.rs#L15) · [`JobId`](../crates/tl-job/src/lib.rs#L25) · [`Capacity`](../crates/tl-job/src/lib.rs#L35) · [`Heartbeat`](../crates/tl-job/src/lib.rs#L44) · [`JobTask`](../crates/tl-job/src/lib.rs#L58) · [`JobAssignment`](../crates/tl-job/src/lib.rs#L66) · [`Lease`](../crates/tl-job/src/lib.rs#L127) · [`JobInput`](../crates/tl-job/src/lib.rs#L140) · [`Execution`](../crates/tl-job/src/lib.rs#L149) · [`JobEvent`](../crates/tl-job/src/lib.rs#L164) · [`JobUpdate`](../crates/tl-job/src/lib.rs#L172)

- [`fn JobAssignment::for_run(source: &GitRun, lease: Lease, resources: Capacity, task: JobTask) -> Result<Self>`](../crates/tl-job/src/lib.rs#L75)
- [`fn JobAssignment::accepts(&self, event: &JobEvent, epoch: u64, next_sequence: u64) -> bool`](../crates/tl-job/src/lib.rs#L86)
- [`fn JobEvent::matches(&self, active: Option<&Lease>, epoch: u64, next_sequence: u64) -> bool`](../crates/tl-job/src/lib.rs#L188)
- [`fn Execution::has_output(&self, target: &TargetPort) -> bool`](../crates/tl-job/src/lib.rs#L214)
- [`fn Execution::validate(&self) -> Result<()>`](../crates/tl-job/src/lib.rs#L222)

## tl-lang
Compile a repository snapshot into a Compilation or return diagnostics and editor results. Reads the supplied Vfs and calls a schema validator. No direct filesystem, network or store access. [Source](../crates/tl-lang/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`SqlLogicalValidator`](../crates/tl-lang/src/lib.rs#L13) · [`Frontend`](../crates/tl-lang/src/lib.rs#L27) · [`Check`](../crates/tl-lang/src/lib.rs#L78) · [`Severity`](../crates/tl-lang/src/lib.rs#L85) · [`Diagnostic`](../crates/tl-lang/src/lib.rs#L92) · [`Manifest`](../crates/tl-lang/src/lib.rs#L158) · [`Project`](../crates/tl-lang/src/lib.rs#L168) · [`Dep`](../crates/tl-lang/src/lib.rs#L180) · [`DependencyStore`](../crates/tl-lang/src/lib.rs#L188) · [`Preset`](../crates/tl-lang/src/lib.rs#L195) · [`Python`](../crates/tl-lang/src/lib.rs#L203) · [`Rust`](../crates/tl-lang/src/lib.rs#L214) · [`Lock`](../crates/tl-lang/src/lib.rs#L226) · [`Pin`](../crates/tl-lang/src/lib.rs#L234) · [`PackageInputs`](../crates/tl-lang/src/lib.rs#L274) · [`WARNINGS`](../crates/tl-lang/src/lib.rs#L284)

- [`fn SqlLogicalValidator::validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-lang/src/lib.rs#L14) *trait*
- [`fn Frontend::new(sql: S) -> Self`](../crates/tl-lang/src/lib.rs#L32)
- [`fn Frontend::compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation>`](../crates/tl-lang/src/lib.rs#L38)
- [`fn Frontend::check(&mut self, snapshot: &dyn Vfs) -> Result<Check>`](../crates/tl-lang/src/lib.rs#L44)
- [`fn Frontend::editor_request(&mut self, snapshot: &dyn Vfs, path: &str, method: &str, params: &Value) -> Result<Value>`](../crates/tl-lang/src/lib.rs#L59)
- [`fn generate(vfs: &dyn Vfs) -> Result<Map<String, String>>`](../crates/tl-lang/src/lib.rs#L104)
- [`fn format(source: &str) -> Result<String>`](../crates/tl-lang/src/lib.rs#L112)
- [`fn summary(file: &str, text: &str, symbol: &str) -> Result<Option<String>>`](../crates/tl-lang/src/lib.rs#L116)
- [`fn capabilities() -> Value`](../crates/tl-lang/src/lib.rs#L120)
- [`fn editor_request(vfs: &dyn Vfs, path: &str, method: &str, params: &Value, names: Option<&SourceMap>) -> Result<Value>`](../crates/tl-lang/src/lib.rs#L125)
- [`fn parse_manifest(src: &str) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L137)
- [`fn read_manifest(vfs: &dyn Vfs) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L141)
- [`fn lock(vfs: &dyn Vfs, cfg: &Manifest) -> Result<Lock>`](../crates/tl-lang/src/lib.rs#L147)
- [`fn package_hash(vfs: &dyn Vfs, name: &str) -> Result<Hash>`](../crates/tl-lang/src/lib.rs#L152)
- [`fn package_inputs(vfs: &dyn Vfs, cfg: &Manifest) -> Result<PackageInputs>`](../crates/tl-lang/src/lib.rs#L279)

## tl-net
Peer connections, tickets and bounded frame transport. Transport implementations connect peers and exchange frames. [Source](../crates/tl-net/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`PeerTicket`](../crates/tl-net/src/lib.rs#L20) · [`Carrier`](../crates/tl-net/src/lib.rs#L30) · [`Credit`](../crates/tl-net/src/lib.rs#L42) · [`PeerStream`](../crates/tl-net/src/lib.rs#L63) · [`Connect`](../crates/tl-net/src/lib.rs#L76) · [`Payload`](../crates/tl-net/src/lib.rs#L87)

**Re-exports** [`Channel`](../crates/tl-net/src/lib.rs#L12) · [`Received`](../crates/tl-net/src/lib.rs#L12) · [`in_process`](../crates/tl-net/src/lib.rs#L12) · [`IncomingPool`](../crates/tl-net/src/lib.rs#L13) · [`OutgoingPool`](../crates/tl-net/src/lib.rs#L13) · [`PoolLayout`](../crates/tl-net/src/lib.rs#L13) · [`Sealed`](../crates/tl-net/src/lib.rs#L15) · [`Endpoint`](../crates/tl-net/src/lib.rs#L17) · [`spki_pin`](../crates/tl-net/src/lib.rs#L17) · [`ticket_digest`](../crates/tl-net/src/lib.rs#L17)

- [`fn Credit::reserve(&mut self, size: u64) -> bool`](../crates/tl-net/src/lib.rs#L49)
- [`fn PeerStream::carrier(&self) -> Carrier`](../crates/tl-net/src/lib.rs#L65) *trait*
- [`fn PeerStream::finish(&self) -> Result<()>`](../crates/tl-net/src/lib.rs#L67) *trait*
- [`fn PeerStream::cancel(&self)`](../crates/tl-net/src/lib.rs#L68) *trait*
- [`fn PeerStream::send(&self, frame: Self::Frame) -> impl Future<Output = Result<()>> + Send`](../crates/tl-net/src/lib.rs#L70) *trait*
- [`fn PeerStream::receive(&self) -> impl Future<Output = Result<Option<Received<Self::Frame>>>> + Send`](../crates/tl-net/src/lib.rs#L73) *trait*
- [`fn Connect::open(&self, ticket: PeerTicket<Peer>, stream: &Hash) -> impl Future<Output = Result<Self::Stream>> + Send`](../crates/tl-net/src/lib.rs#L78) *trait*
- [`fn Payload::size(&self) -> u64`](../crates/tl-net/src/lib.rs#L94)
- [`fn unix(socket: tokio::net::UnixStream, uid: u32, windows: &[Credit]) -> Result<Vec<Channel<Payload>>>`](../crates/tl-net/src/lib.rs#L108)

## tl-node
Validate assignments and bind compute hosts, worker pools and event reporting. Pool, host and event interfaces grant session, peer and progress access. [Source](../crates/tl-node/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`WorkerProfile`](../crates/tl-node/src/lib.rs#L10) · [`WorkerPool`](../crates/tl-node/src/lib.rs#L36) · [`WorkerEvents`](../crates/tl-node/src/lib.rs#L47) · [`ComputeHost`](../crates/tl-node/src/lib.rs#L54)

- [`fn WorkerProfile::from_compute(job: &JobAssignment, abi: String) -> Result<(Self, &Execution)>`](../crates/tl-node/src/lib.rs#L19)
- [`fn WorkerPool::acquire(&self, lease: &Lease, profile: WorkerProfile) -> impl Future<Output = Result<Self::Session>> + Send`](../crates/tl-node/src/lib.rs#L38) *trait*
- [`fn WorkerPool::scale(&self, profile: WorkerProfile, count: u32) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L43) *trait*
- [`fn WorkerPool::drain(&self, profile: WorkerProfile) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L44) *trait*
- [`fn WorkerEvents::heartbeat(&self, capabilities: Heartbeat) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L48) *trait*
- [`fn WorkerEvents::report(&self, event: JobEvent) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L49) *trait*
- [`fn ComputeHost::bind(&mut self, events: impl WorkerEvents + 'static) -> Result<()>`](../crates/tl-node/src/lib.rs#L56) *trait*
- [`fn ComputeHost::capabilities(&self) -> Heartbeat`](../crates/tl-node/src/lib.rs#L57) *trait*
- [`fn ComputeHost::connect_peer(&self, ticket: PeerTicket<WorkerId>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L58) *trait*

## tl-plan
Bind names, derive metadata probes and turn the supplied facts into an execution plan. Pure computation over snapshots. The owner performs the catalog reads. [Source](../crates/tl-plan/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`CacheRule`](../crates/tl-plan/src/lib.rs#L20) · [`RetrySpec`](../crates/tl-plan/src/lib.rs#L34) · [`PlanRequest`](../crates/tl-plan/src/lib.rs#L40) · [`PlanReport`](../crates/tl-plan/src/lib.rs#L52) · [`ExecutionPlan`](../crates/tl-plan/src/lib.rs#L63) · [`StageCompletion`](../crates/tl-plan/src/lib.rs#L83) · [`DerivedKeys`](../crates/tl-plan/src/lib.rs#L129)

- [`fn ExecutionPlan::complete_stage(&mut self, result: StageCompletion) -> Result<Vec<usize>>`](../crates/tl-plan/src/lib.rs#L94)
- [`fn PlanRequest::bind(current: Compilation, paths: &[String], branch: String, cache: Option<&str>, base: Option<(&Compilation, &BaseSnapshot<'_>)>) -> Result<Self>`](../crates/tl-plan/src/lib.rs#L102)
- [`fn derive_keys<'a>(request: &PlanRequest, base: &BaseSnapshot<'a>) -> Result<(DerivedKeys<'a>, ProbeSpec)>`](../crates/tl-plan/src/lib.rs#L142)
- [`fn finalize_plan(keys: DerivedKeys<'_>, probe: &ProbeResult, inputs: &InputSnapshots, pricing: &Pricing) -> Result<ExecutionPlan>`](../crates/tl-plan/src/lib.rs#L159)
- [`fn resolve_historical<'a>(base: &BaseSnapshot<'a>, graph: &DesiredGraph, names: &mut SourceMap) -> Result<&'a Map<NodeId, ResolvedNode>>`](../crates/tl-plan/src/lib.rs#L174)

## tl-python
Native Python worker bindings. Convert typed projections and results at the Python boundary and deliver bounded Arrow batches. [Source](../crates/tl-python/src/lib.rs) · [Map](#crate-dependencies)

## tl-repo
Repository snapshots, per-run commits, dependency pins and transfers. Repository providers perform Git reads, writes and network transfers. [Source](../crates/tl-repo/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Dependency`](../crates/tl-repo/src/lib.rs#L11) · [`Repository`](../crates/tl-repo/src/lib.rs#L16) · [`Capture`](../crates/tl-repo/src/lib.rs#L26) · [`RunHistory`](../crates/tl-repo/src/lib.rs#L32) · [`GitTransfer`](../crates/tl-repo/src/lib.rs#L41) · [`WorkingTree`](../crates/tl-repo/src/lib.rs#L61) · [`Resolver`](../crates/tl-repo/src/lib.rs#L97)

- [`fn Repository::working_tree(&self, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>`](../crates/tl-repo/src/lib.rs#L18) *trait*
- [`fn Repository::at_commit(&self, revision: &GitRevision, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>`](../crates/tl-repo/src/lib.rs#L19) *trait*
- [`fn RunHistory::capture(&mut self, snapshot: &Self::Snapshot, request: Capture) -> Result<GitRun>`](../crates/tl-repo/src/lib.rs#L36) *trait*
- [`fn RunHistory::release(&mut self, run: &RunId, expected: &GitRevision) -> Result<()>`](../crates/tl-repo/src/lib.rs#L38) *trait*
- [`fn GitTransfer::fetch(&self, remote: &str, reference: &str) -> impl Future<Output = Result<GitRevision>> + Send`](../crates/tl-repo/src/lib.rs#L42) *trait*
- [`fn GitTransfer::push_run(&self, remote: &str, run: &RunId, revision: &GitRevision) -> impl Future<Output = Result<()>> + Send`](../crates/tl-repo/src/lib.rs#L43) *trait*
- [`fn GitTransfer::pin_dependency(&self, git: &str, rev: &str, expected: Option<&Hash>) -> impl Future<Output = Result<GitRevision>> + Send`](../crates/tl-repo/src/lib.rs#L49) *trait*
- [`fn WorkingTree::discover(dir: &Path) -> Result<Self>`](../crates/tl-repo/src/lib.rs#L68)
- [`fn WorkingTree::root(&self) -> &Path`](../crates/tl-repo/src/lib.rs#L71)
- [`fn WorkingTree::contains(&self, path: &str) -> bool`](../crates/tl-repo/src/lib.rs#L74)
- [`fn WorkingTree::local_config(&self) -> Result<Option<String>>`](../crates/tl-repo/src/lib.rs#L77)
- [`fn WorkingTree::mount_override(&mut self, alias: &str, dir: &Path) -> Result<()>`](../crates/tl-repo/src/lib.rs#L80)
- [`fn WorkingTree::mount(&mut self, alias: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/lib.rs#L83)
- [`fn WorkingTree::pin(&self, url: &str, revision: &str) -> Result<GitRevision>`](../crates/tl-repo/src/lib.rs#L87)
- [`fn WorkingTree::write(&self, changes: &Map<String, String>) -> Result<()>`](../crates/tl-repo/src/lib.rs#L91)
- [`fn Resolver::stage(tree: &WorkingTree) -> Result<Self>`](../crates/tl-repo/src/lib.rs#L99)
- [`fn Resolver::lock(&self, manifest: &str) -> Result<String>`](../crates/tl-repo/src/lib.rs#L102)

## tl-run
Store, caller and run identities, Git provenance, inventory and retention data. Values and validation only. No Git or store access. [Source](../crates/tl-run/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`RunId`](../crates/tl-run/src/lib.rs#L7) · [`CommitId`](../crates/tl-run/src/lib.rs#L8) · [`StoreId`](../crates/tl-run/src/lib.rs#L12) · [`ArtifactId`](../crates/tl-run/src/lib.rs#L22) · [`GitRevision`](../crates/tl-run/src/lib.rs#L33) · [`GitRun`](../crates/tl-run/src/lib.rs#L55) · [`Caller`](../crates/tl-run/src/lib.rs#L66) · [`LiveObjectGraph`](../crates/tl-run/src/lib.rs#L74) · [`RunRef`](../crates/tl-run/src/lib.rs#L84) · [`LiveArtifact`](../crates/tl-run/src/lib.rs#L90) · [`Eviction`](../crates/tl-run/src/lib.rs#L99) · [`Retention`](../crates/tl-run/src/lib.rs#L107) · [`GcPlan`](../crates/tl-run/src/lib.rs#L115) · [`Reclaimed`](../crates/tl-run/src/lib.rs#L122)

- [`fn GitRevision::parse(hex: &str) -> Result<Self>`](../crates/tl-run/src/lib.rs#L36)
- [`fn GitRevision::as_str(&self) -> &str`](../crates/tl-run/src/lib.rs#L42)

## tl-server
Authorize sessions, check provenance and select the owning project. Host interfaces scope repository reads, uploads and recovery. No worker execution. [Source](../crates/tl-server/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Permission`](../crates/tl-server/src/lib.rs#L14) · [`Credential`](../crates/tl-server/src/lib.rs#L25) · [`Authorized`](../crates/tl-server/src/lib.rs#L27) · [`Registry`](../crates/tl-server/src/lib.rs#L31) · [`Provenance`](../crates/tl-server/src/lib.rs#L41) · [`CompilerHook`](../crates/tl-server/src/lib.rs#L64) · [`SourcePolicy`](../crates/tl-server/src/lib.rs#L68) · [`UploadScope`](../crates/tl-server/src/lib.rs#L86) · [`PartUrl`](../crates/tl-server/src/lib.rs#L94) · [`UploadAuthority`](../crates/tl-server/src/lib.rs#L99) · [`Recovery`](../crates/tl-server/src/lib.rs#L114)

- [`fn Registry::authorize(&self, credential: &Credential, store: &StoreId, permission: Permission) -> Result<Authorized<'_, Self::Owner>>`](../crates/tl-server/src/lib.rs#L33) *trait*
- [`fn Provenance::clean(&self) -> bool`](../crates/tl-server/src/lib.rs#L52)
- [`fn CompilerHook::compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation>`](../crates/tl-server/src/lib.rs#L65) *trait*
- [`fn SourcePolicy::verify(&self, source: Provenance<'_>) -> Result<()>`](../crates/tl-server/src/lib.rs#L71) *trait*
- [`fn SourcePolicy::compile_at(&self, source: Provenance<'_>, repo: &impl Repository, dependencies: &Map<String, Dependency>, compiler: &mut dyn CompilerHook) -> Result<Compilation>`](../crates/tl-server/src/lib.rs#L72) *trait*
- [`fn UploadAuthority::mint_part_urls(&self, caller: &Caller, scope: &UploadScope, parts: &[u32]) -> impl Future<Output = Result<Vec<PartUrl>>> + Send`](../crates/tl-server/src/lib.rs#L100) *trait*
- [`fn UploadAuthority::finish(&self, caller: &Caller, scope: &UploadScope, parts: Vec<Part>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-server/src/lib.rs#L106) *trait*
- [`fn Recovery::recover(&mut self, store: &StoreId) -> impl Future<Output = Result<Vec<RunId>>> + Send`](../crates/tl-server/src/lib.rs#L116) *trait*

## tl-source
Read-only snapshot access for compilers and repository adapters. Vfs lists paths and reads bytes inside one supplied repository snapshot. [Source](../crates/tl-source/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Vfs`](../crates/tl-source/src/lib.rs#L8) · [`InMemoryVfs`](../crates/tl-source/src/lib.rs#L22)

- [`fn Vfs::paths(&self) -> Vec<String>`](../crates/tl-source/src/lib.rs#L9) *trait*
- [`fn Vfs::read(&self, path: &str) -> Result<Vec<u8>>`](../crates/tl-source/src/lib.rs#L10) *trait*
- [`fn Vfs::ensure_current(&self) -> Result<()>`](../crates/tl-source/src/lib.rs#L13) *trait*
- [`fn Vfs::text(&self, path: &str) -> Result<String>`](../crates/tl-source/src/lib.rs#L16) *trait*
- [`fn InMemoryVfs::add(&mut self, path: &str, data: impl Into<Vec<u8>>)`](../crates/tl-source/src/lib.rs#L24)

## tl-sql
Validate SQL from schemas or evaluate a query over supplied streams. Logical validation is pure. Query providers read through a scan callback or ordered inputs. [Source](../crates/tl-sql/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Logical`](../crates/tl-sql/src/lib.rs#L12) · [`Engine`](../crates/tl-sql/src/lib.rs#L23) · [`View`](../crates/tl-sql/src/lib.rs#L38)

- [`fn Logical::validate_view(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L14) *trait*
- [`fn Logical::describe(&self, query: &Query, schemas: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L18) *trait*
- [`fn Engine::query<B>(&self, request: Query, views: &[CatalogView<'_>], read: impl Fn(Scan<'_>) -> B + Send + Sync) -> impl Future<Output = Result<Self::Output>> + Send where B: Stream<Item = Result<RecordBatch>> + Send + 'static`](../crates/tl-sql/src/lib.rs#L26) *trait*
- [`fn View::view(&self, spec: &SqlSpec, inputs: Vec<impl Stream<Item = Result<RecordBatch>> + Send + 'static>) -> Self::Output`](../crates/tl-sql/src/lib.rs#L41) *trait*
- [`fn validate_view(query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L52)

## tl-storage
Physical object reads, conditional writes, multipart uploads and deletion. Storage providers own connections, retries and object I/O. [Source](../crates/tl-storage/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ObjectMeta`](../crates/tl-storage/src/lib.rs#L8) · [`Condition`](../crates/tl-storage/src/lib.rs#L16) · [`Read`](../crates/tl-storage/src/lib.rs#L22) · [`ObjectReader`](../crates/tl-storage/src/lib.rs#L51) · [`ObjectWriter`](../crates/tl-storage/src/lib.rs#L57) · [`ObjectStore`](../crates/tl-storage/src/lib.rs#L68) · [`ObjectDeleter`](../crates/tl-storage/src/lib.rs#L82) · [`Part`](../crates/tl-storage/src/lib.rs#L86) · [`Multipart`](../crates/tl-storage/src/lib.rs#L91)

- [`fn Read::matches(&self, meta: &ObjectMeta, received: u64) -> bool`](../crates/tl-storage/src/lib.rs#L31)
- [`fn ObjectReader::head(&self, key: &str) -> impl Future<Output = Result<ObjectMeta>> + Send`](../crates/tl-storage/src/lib.rs#L52) *trait*
- [`fn ObjectReader::get(&self, request: Read<'_>) -> impl Future<Output = Result<Vec<u8>>> + Send`](../crates/tl-storage/src/lib.rs#L53) *trait*
- [`fn ObjectReader::list(&self, prefix: &str) -> impl Future<Output = Result<Vec<ObjectMeta>>> + Send`](../crates/tl-storage/src/lib.rs#L54) *trait*
- [`fn ObjectWriter::put(&self, key: &str, bytes: &[u8], condition: Condition) -> impl Future<Output = Result<ObjectMeta>> + Send`](../crates/tl-storage/src/lib.rs#L58) *trait*
- [`fn ObjectStore::begin(&self, key: &str, condition: Condition) -> impl Future<Output = Result<Self::Upload>> + Send`](../crates/tl-storage/src/lib.rs#L70) *trait*
- [`fn ObjectDeleter::delete(&mut self, objects: &[ObjectMeta]) -> impl Future<Output = Result<()>> + Send`](../crates/tl-storage/src/lib.rs#L83) *trait*
- [`fn Multipart::upload(&self, number: u32, bytes: &[u8]) -> impl Future<Output = Result<Part>> + Send`](../crates/tl-storage/src/lib.rs#L92) *trait*
- [`fn Multipart::complete(self, parts: Vec<Part>) -> impl Future<Output = Result<ObjectMeta>> + Send`](../crates/tl-storage/src/lib.rs#L93) *trait*
- [`fn Multipart::abort(self) -> impl Future<Output = Result<()>> + Send`](../crates/tl-storage/src/lib.rs#L94) *trait*

## tl-store
Read logical artifacts, persist outputs, publish manifests and reclaim storage. Provider interfaces own storage, synchronization and exclusive deletion. [Source](../crates/tl-store/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ArtifactReader`](../crates/tl-store/src/lib.rs#L15) · [`ArtifactWriter`](../crates/tl-store/src/lib.rs#L21) · [`PublicationStore`](../crates/tl-store/src/lib.rs#L34) · [`Reclaimer`](../crates/tl-store/src/lib.rs#L44) · [`Maintenance`](../crates/tl-store/src/lib.rs#L57) · [`References`](../crates/tl-store/src/lib.rs#L63) · [`Editable`](../crates/tl-store/src/lib.rs#L70) · [`SyncStore`](../crates/tl-store/src/lib.rs#L79)

- [`fn ArtifactReader::scan(&self, request: Scan<'_>) -> Self::Stream`](../crates/tl-store/src/lib.rs#L17) *trait*
- [`fn ArtifactWriter::persist(&self, destination: Destination, batches: impl Stream<Item = Result<RecordBatch>> + Send) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-store/src/lib.rs#L24) *trait*
- [`fn PublicationStore::publish(&self, head: Head, manifest: CommitManifest) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-store/src/lib.rs#L35) *trait*
- [`fn Reclaimer::tombstone(&mut self, expected_epoch: u64, artifacts: &Set<ArtifactId>) -> impl Future<Output = Result<Self::Tombstone>> + Send`](../crates/tl-store/src/lib.rs#L46) *trait*
- [`fn Reclaimer::delete(&mut self, committed: Self::Tombstone) -> impl Future<Output = Result<u64>> + Send`](../crates/tl-store/src/lib.rs#L52) *trait*
- [`fn Maintenance::inventory(&self) -> impl Future<Output = Result<LiveObjectGraph>> + Send`](../crates/tl-store/src/lib.rs#L59) *trait*
- [`fn Maintenance::exclusive(&self, expected_epoch: u64) -> impl Future<Output = Result<Self::Owner>> + Send`](../crates/tl-store/src/lib.rs#L60) *trait*
- [`fn References::resolve(&self, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send`](../crates/tl-store/src/lib.rs#L64) *trait*
- [`fn References::pins(&self) -> impl Future<Output = Result<Vec<PinEntry>>> + Send`](../crates/tl-store/src/lib.rs#L65) *trait*
- [`fn References::refs(&self) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send`](../crates/tl-store/src/lib.rs#L66) *trait*
- [`fn References::edit_ref(&self, edit: RefEdit) -> impl Future<Output = Result<()>> + Send`](../crates/tl-store/src/lib.rs#L67) *trait*
- [`fn Editable::edit(&self, head: Head, table: TargetPort, change: Edit<RecordBatch>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-store/src/lib.rs#L71) *trait*
- [`fn SyncStore::fetch(&self, store: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send`](../crates/tl-store/src/lib.rs#L81) *trait*
- [`fn SyncStore::pull(&self, transfer: Transfer) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-store/src/lib.rs#L82) *trait*
- [`fn SyncStore::plan_push(&self, head: &Head, manifest: &CommitManifest) -> impl Future<Output = Result<Transfer>> + Send`](../crates/tl-store/src/lib.rs#L83) *trait*
- [`fn SyncStore::commit_push(&self, head: Head, transfer: Transfer) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-store/src/lib.rs#L88) *trait*
- [`async fn apply_gc(store: &impl Maintenance, plan: GcPlan) -> Result<Reclaimed>`](../crates/tl-store/src/lib.rs#L94)

## tl-work
Versions, probes, logical units, stage descriptions and receipts. Data only. No storage or worker handles. [Source](../crates/tl-work/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`BucketKey`](../crates/tl-work/src/lib.rs#L9) · [`UnitKey`](../crates/tl-work/src/lib.rs#L12) · [`ChunkVersion`](../crates/tl-work/src/lib.rs#L19) · [`RefreshOverlay`](../crates/tl-work/src/lib.rs#L30) · [`CheckpointRef`](../crates/tl-work/src/lib.rs#L36) · [`Cursor`](../crates/tl-work/src/lib.rs#L51) · [`WorkKind`](../crates/tl-work/src/lib.rs#L59) · [`WorkVolume`](../crates/tl-work/src/lib.rs#L73) · [`MaskSpec`](../crates/tl-work/src/lib.rs#L78) · [`SliceAction`](../crates/tl-work/src/lib.rs#L90) · [`RowFilter`](../crates/tl-work/src/lib.rs#L96) · [`StageWork`](../crates/tl-work/src/lib.rs#L107) · [`TelemetrySnapshot`](../crates/tl-work/src/lib.rs#L119) · [`UnitReceipt`](../crates/tl-work/src/lib.rs#L136) · [`PortReceipt`](../crates/tl-work/src/lib.rs#L148) · [`Coverage`](../crates/tl-work/src/lib.rs#L160) · [`ExternalSource`](../crates/tl-work/src/lib.rs#L171) · [`TableRoot`](../crates/tl-work/src/lib.rs#L180) · [`Completion`](../crates/tl-work/src/lib.rs#L192) · [`ChangedUnit`](../crates/tl-work/src/lib.rs#L208) · [`WorkIndex`](../crates/tl-work/src/lib.rs#L218) · [`Changes`](../crates/tl-work/src/lib.rs#L226) · [`Recovery`](../crates/tl-work/src/lib.rs#L235) · [`Pinned`](../crates/tl-work/src/lib.rs#L245) · [`Observations`](../crates/tl-work/src/lib.rs#L254) · [`Origin`](../crates/tl-work/src/lib.rs#L260) · [`ProbeSpec`](../crates/tl-work/src/lib.rs#L268) · [`ProbeResult`](../crates/tl-work/src/lib.rs#L280) · [`InputSnapshots`](../crates/tl-work/src/lib.rs#L293) · [`BaseSnapshot`](../crates/tl-work/src/lib.rs#L304) · [`Pricing`](../crates/tl-work/src/lib.rs#L321) · [`Scan`](../crates/tl-work/src/lib.rs#L326) · [`Destination`](../crates/tl-work/src/lib.rs#L332) · [`UnitPage`](../crates/tl-work/src/lib.rs#L340) · [`KeepMap`](../crates/tl-work/src/lib.rs#L346) · [`ResolvedTable`](../crates/tl-work/src/lib.rs#L350) · [`ResolvedGraph`](../crates/tl-work/src/lib.rs#L355) · [`ResolvedNode`](../crates/tl-work/src/lib.rs#L360) · [`NodePlanState`](../crates/tl-work/src/lib.rs#L373) · [`Reason`](../crates/tl-work/src/lib.rs#L382)

- [`fn TelemetrySnapshot::break_even_days(&self, storage_usd_per_gb_day: f64) -> f64`](../crates/tl-work/src/lib.rs#L126)
