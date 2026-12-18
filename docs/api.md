# Tensorlane library API

Regenerate with `uv run scripts/api.py`. The [generator](../scripts/api.py) reads manifests and Rust syntax trees. It indexes library root declarations, re-exports and their methods. Links open the source. Short names omit `tl-`. See also the [launcher](../crates/tl/src/main.rs) and the public [work cursor](../crates/tl-coord/src/ranges.rs).

## Operation paths

The [local host](architecture.md#assembly) serves preview, SQL and health. The rows from **Assembly preview** onward describe library contracts exercised with supplied components. The [command guide](cli.md#commands) lists which operations the binary exposes.

| Operation | Calls and data flow | Ownership |
| --- | --- | --- |
| Initialize | [`cli.repository_tool`](../crates/tl-cli/src/lib.rs#L230) → [`repo.init`](../crates/tl-repo/src/init.rs#L65) | Write missing starter files and effective ignore rules. |
| Local host | [`server.serve_local`](../crates/tl-server/src/local.rs#L180) → [`storage.Local::open`](../crates/tl-storage/src/local/mod.rs#L61) → [`store.Store::open`](../crates/tl-store/src/owner.rs#L45) → [`coord.Project::new`](../crates/tl-coord/src/project.rs#L60) | For a new catalog use Store::create. Recover before accepting connections. |
| Authorize | [`server.Registry::authorize`](../crates/tl-server/src/lib.rs#L33) | Borrow the selected project and bind a trusted Caller. |
| Preview | [`cli.local_plan`](../crates/tl-cli/src/client/plan.rs#L28) → [`repo.GitRepository::proposal`](../crates/tl-repo/src/preview.rs#L47) → [`cli.Session::plan`](../crates/tl-cli/src/session.rs#L95) → [`coord.Project::plan`](../crates/tl-coord/src/project/preview.rs#L19) | One session request. Return api::PlanSummary after preparation. |
| Compile | [`repo.GitRepository::at_preview`](../crates/tl-repo/src/preview.rs#L63) → [`lang.project_manifest`](../crates/tl-lang/src/lib.rs#L138) → [`repo.GitRepository::mount_preview`](../crates/tl-repo/src/preview.rs#L70) → [`lang.Frontend::compile`](../crates/tl-lang/src/lib.rs#L45) | Check pins and compile the immutable source with the schema validator. |
| SQL typing | [`lang.SqlLogicalValidator::validate`](../crates/tl-lang/src/lib.rs#L15) → [`sql.validate_view`](../crates/tl-sql/src/lib.rs#L85) | Only normalized SQL and input schemas reach the validator. |
| Select | [`plan.PlanRequest::bind`](../crates/tl-plan/src/lib.rs#L132) → [`plan.PlanRequest::base_nodes`](../crates/tl-plan/src/lib.rs#L103) → [`store.Catalog::base`](../crates/tl-store/src/catalog.rs#L85) | Historical comparisons read the seed header before binding, then load selected nodes. |
| Prepare | [`plan.PlanRequest::additional_nodes`](../crates/tl-plan/src/lib.rs#L114) → [`store.Catalog::load_selected`](../crates/tl-store/src/catalog.rs#L94) → [`plan.derive_keys`](../crates/tl-plan/src/lib.rs#L183) → [`store.Catalog::probe`](../crates/tl-store/src/catalog.rs#L101) → [`plan.finalize_plan`](../crates/tl-plan/src/lib.rs#L200) | [Owner preparation](../crates/tl-coord/src/owner.rs) loads additional nodes only when necessary and issues one probe. |
| SQL | [`cli.local_sql`](../crates/tl-cli/src/client.rs#L101) → [`cli.Session::sql`](../crates/tl-cli/src/session.rs#L112) → [`coord.Project::sql`](../crates/tl-coord/src/project.rs#L100) → [`store.Store::read_branch`](../crates/tl-store/src/history/reads.rs#L25) → [`sql.Engine::query`](../crates/tl-sql/src/lib.rs#L51) → [`store.ArtifactReader::scan`](../crates/tl-store/src/lib.rs#L21) | Keep the snapshot protected while streaming Arrow results. |
| Historical names | [`plan.resolve_historical`](../crates/tl-plan/src/lib.rs#L215) | Rebind names through the stored KEEP map. |
| Health | [`cli.Session::watch`](../crates/tl-cli/src/session.rs#L129) → [`coord.Project::health`](../crates/tl-coord/src/project.rs#L85) | Library subscription to the current project state. |
| Assembly preview | [`cli.project`](../crates/tl-cli/src/lib.rs#L31) → [`coord.Coordinator::plan`](../crates/tl-coord/src/lib.rs#L156) | Library fixtures supply a bound request and providers. |
| Run | [`coord.Coordinator::start_run`](../crates/tl-coord/src/lib.rs#L163) → [`coord.Scheduler::start`](../crates/tl-coord/src/lib.rs#L363) | Start from a captured GitRun. A stale plan hash fails before admission. |
| Node startup | [`cli.node`](../crates/tl-cli/src/lib.rs#L46) → [`node.ComputeHost::bind`](../crates/tl-node/src/lib.rs#L56) → [`node.WorkerEvents::heartbeat`](../crates/tl-node/src/lib.rs#L48) | Install feedback before advertising capacity. |
| Dispatch | [`coord.StartedRun::dispatch`](../crates/tl-coord/src/lib.rs#L184) → [`coord.Dispatch::assign`](../crates/tl-coord/src/lib.rs#L30) | Validate the lease and revision. Admission and completion are separate events. |
| Worker | [`cli.execute_compute`](../crates/tl-cli/src/lib.rs#L67) → [`node.WorkerProfile::from_compute`](../crates/tl-node/src/lib.rs#L19) → [`node.WorkerPool::acquire`](../crates/tl-node/src/lib.rs#L38) → [`exec.Driver::execute`](../crates/tl-exec/src/lib.rs#L281) | Validate before acquiring a session. The driver receives a borrowed Task. |
| Execution contract | [`exec.Machine::start`](../crates/tl-exec/src/lib.rs#L90) → [`exec.Machine::step`](../crates/tl-exec/src/lib.rs#L91) | A borrowed Task and successive input events yield actions. A driver supplies I/O. |
| Progress contract | [`coord.ActiveJob::accept`](../crates/tl-coord/src/lib.rs#L222) → [`coord.RunJournal::record`](../crates/tl-coord/src/lib.rs#L53) | Only validated events can enter the journal. |
| Publication contract | [`coord.Scheduler::transition`](../crates/tl-coord/src/lib.rs#L366) → [`store.PublicationStore::publish`](../crates/tl-store/src/lib.rs#L39) | A publish decision carries run results. The owner must build the manifest and fence the write. |
| GC preview | [`cli.collect`](../crates/tl-cli/src/lib.rs#L110) → [`coord.Coordinator::collect`](../crates/tl-coord/src/lib.rs#L135) → [`store.Maintenance::inventory`](../crates/tl-store/src/lib.rs#L63) → [`gc.RetentionPolicy::plan_gc`](../crates/tl-gc/src/lib.rs#L32) | Preview ends with a logical plan. |
| GC apply | [`store.apply_gc`](../crates/tl-store/src/lib.rs#L98) → [`store.Maintenance::exclusive`](../crates/tl-store/src/lib.rs#L64) → [`store.Reclaimer::tombstone`](../crates/tl-store/src/lib.rs#L50) → [`store.Reclaimer::delete`](../crates/tl-store/src/lib.rs#L56) | Fence on the inventory epoch. Only a committed tombstone permits deletion. |

## Crate dependencies

Each arrow points from a library to a direct workspace dependency. The map includes optional imports and excludes development dependencies. The [launcher](../crates/tl/Cargo.toml) disables the [CLI assembly feature](../crates/tl-cli/Cargo.toml). The [Python worker](runtime.md#native-python-worker) loads `tl-python` at runtime, so it appears as a standalone node.

```mermaid
flowchart LR
    tl-api --> tl-core & tl-run
    tl-catalog --> tl-core & tl-graph & tl-run & tl-work
    tl-cli --> tl-api & tl-coord & tl-core & tl-exec & tl-gc & tl-graph & tl-job & tl-lang & tl-net & tl-node & tl-repo & tl-run & tl-server & tl-source & tl-sql & tl-store
    tl-coord --> tl-api & tl-catalog & tl-core & tl-graph & tl-job & tl-lang & tl-plan & tl-repo & tl-run & tl-sql & tl-store & tl-work
    tl-exec --> tl-core & tl-graph & tl-run & tl-work
    tl-gc --> tl-core & tl-run
    tl-graph --> tl-core
    tl-job --> tl-core & tl-graph & tl-run & tl-work
    tl-lang --> tl-core & tl-graph & tl-source
    tl-net --> tl-core
    tl-node --> tl-core & tl-graph & tl-job & tl-net
    tl-plan --> tl-catalog & tl-core & tl-graph & tl-run & tl-work
    tl-python
    tl-repo --> tl-core & tl-run & tl-source
    tl-run --> tl-core
    tl-server --> tl-api & tl-coord & tl-core & tl-graph & tl-job & tl-net & tl-repo & tl-run & tl-source & tl-storage & tl-store
    tl-source --> tl-core
    tl-sql --> tl-api & tl-core & tl-graph & tl-run & tl-work
    tl-storage --> tl-core
    tl-store --> tl-catalog & tl-core & tl-graph & tl-run & tl-storage & tl-work
    tl-work --> tl-core & tl-graph & tl-run
```

| Library | Imports | Imported by |
| --- | --- | --- |
| [tl-api](#tl-api) | [core](#tl-core), [run](#tl-run) | [cli](#tl-cli), [coord](#tl-coord), [server](#tl-server), [sql](#tl-sql) |
| [tl-catalog](#tl-catalog) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [coord](#tl-coord), [plan](#tl-plan), [store](#tl-store) |
| [tl-cli](#tl-cli) | [api](#tl-api), [coord](#tl-coord), [core](#tl-core), [exec](#tl-exec), [gc](#tl-gc), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [net](#tl-net), [node](#tl-node), [repo](#tl-repo), [run](#tl-run), [server](#tl-server), [source](#tl-source), [sql](#tl-sql), [store](#tl-store) | — |
| [tl-coord](#tl-coord) | [api](#tl-api), [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [plan](#tl-plan), [repo](#tl-repo), [run](#tl-run), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) | [cli](#tl-cli), [server](#tl-server) |
| [tl-core](#tl-core) | — | [api](#tl-api), [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [gc](#tl-gc), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [net](#tl-net), [node](#tl-node), [plan](#tl-plan), [repo](#tl-repo), [run](#tl-run), [server](#tl-server), [source](#tl-source), [sql](#tl-sql), [storage](#tl-storage), [store](#tl-store), [work](#tl-work) |
| [tl-exec](#tl-exec) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli) |
| [tl-gc](#tl-gc) | [core](#tl-core), [run](#tl-run) | [cli](#tl-cli) |
| [tl-graph](#tl-graph) | [core](#tl-core) | [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [job](#tl-job), [lang](#tl-lang), [node](#tl-node), [plan](#tl-plan), [server](#tl-server), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) |
| [tl-job](#tl-job) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli), [coord](#tl-coord), [node](#tl-node), [server](#tl-server) |
| [tl-lang](#tl-lang) | [core](#tl-core), [graph](#tl-graph), [source](#tl-source) | [cli](#tl-cli), [coord](#tl-coord) |
| [tl-net](#tl-net) | [core](#tl-core) | [cli](#tl-cli), [node](#tl-node), [server](#tl-server) |
| [tl-node](#tl-node) | [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [net](#tl-net) | [cli](#tl-cli) |
| [tl-plan](#tl-plan) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [coord](#tl-coord) |
| [tl-python](#tl-python) | — | — |
| [tl-repo](#tl-repo) | [core](#tl-core), [run](#tl-run), [source](#tl-source) | [cli](#tl-cli), [coord](#tl-coord), [server](#tl-server) |
| [tl-run](#tl-run) | [core](#tl-core) | [api](#tl-api), [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [gc](#tl-gc), [job](#tl-job), [plan](#tl-plan), [repo](#tl-repo), [server](#tl-server), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) |
| [tl-server](#tl-server) | [api](#tl-api), [coord](#tl-coord), [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [net](#tl-net), [repo](#tl-repo), [run](#tl-run), [source](#tl-source), [storage](#tl-storage), [store](#tl-store) | [cli](#tl-cli) |
| [tl-source](#tl-source) | [core](#tl-core) | [cli](#tl-cli), [lang](#tl-lang), [repo](#tl-repo), [server](#tl-server) |
| [tl-sql](#tl-sql) | [api](#tl-api), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli), [coord](#tl-coord) |
| [tl-storage](#tl-storage) | [core](#tl-core) | [server](#tl-server), [store](#tl-store) |
| [tl-store](#tl-store) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [storage](#tl-storage), [work](#tl-work) | [cli](#tl-cli), [coord](#tl-coord), [server](#tl-server) |
| [tl-work](#tl-work) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run) | [catalog](#tl-catalog), [coord](#tl-coord), [exec](#tl-exec), [job](#tl-job), [plan](#tl-plan), [sql](#tl-sql), [store](#tl-store) |

## tl-api
Typed arguments and responses shared by clients and project handlers. [Source](../crates/tl-api/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Scalar`](../crates/tl-api/src/lib.rs#L8) · [`Parameters`](../crates/tl-api/src/lib.rs#L18) · [`Query`](../crates/tl-api/src/lib.rs#L25) · [`Target`](../crates/tl-api/src/lib.rs#L32) · [`Selection`](../crates/tl-api/src/lib.rs#L39) · [`Plan`](../crates/tl-api/src/lib.rs#L50) · [`PlanSummary`](../crates/tl-api/src/lib.rs#L62) · [`PlanNode`](../crates/tl-api/src/lib.rs#L79) · [`PlanStage`](../crates/tl-api/src/lib.rs#L91) · [`Volume`](../crates/tl-api/src/lib.rs#L99) · [`SESSION_STREAMS`](../crates/tl-api/src/lib.rs#L106) · [`FRAME_BYTES`](../crates/tl-api/src/lib.rs#L107) · [`WINDOW_FRAMES`](../crates/tl-api/src/lib.rs#L108) · [`PROTOCOL_VERSION`](../crates/tl-api/src/lib.rs#L109) · [`PLAN_FRAGMENT`](../crates/tl-api/src/lib.rs#L110) · [`PLAN_BYTES`](../crates/tl-api/src/lib.rs#L111) · [`Request`](../crates/tl-api/src/lib.rs#L115) · [`Operation`](../crates/tl-api/src/lib.rs#L122) · [`Health`](../crates/tl-api/src/lib.rs#L137) · [`Reply`](../crates/tl-api/src/lib.rs#L148)

## tl-catalog
Immutable, logical facts exchanged between the planner and store. [Source](../crates/tl-catalog/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ExternalSource`](../crates/tl-catalog/src/lib.rs#L13) · [`TableRoot`](../crates/tl-catalog/src/lib.rs#L23) · [`Completion`](../crates/tl-catalog/src/lib.rs#L35) · [`Changes`](../crates/tl-catalog/src/lib.rs#L49) · [`Recovery`](../crates/tl-catalog/src/lib.rs#L58) · [`Pinned`](../crates/tl-catalog/src/lib.rs#L68) · [`Observations`](../crates/tl-catalog/src/lib.rs#L77) · [`Origin`](../crates/tl-catalog/src/lib.rs#L85) · [`ProbeSpec`](../crates/tl-catalog/src/lib.rs#L93) · [`ProbeResult`](../crates/tl-catalog/src/lib.rs#L108) · [`InputSnapshots`](../crates/tl-catalog/src/lib.rs#L128) · [`BaseSnapshot`](../crates/tl-catalog/src/lib.rs#L139) · [`Pricing`](../crates/tl-catalog/src/lib.rs#L156) · [`KeepMap`](../crates/tl-catalog/src/lib.rs#L161) · [`ResolvedTable`](../crates/tl-catalog/src/lib.rs#L165) · [`ResolvedGraph`](../crates/tl-catalog/src/lib.rs#L170) · [`ResolvedNode`](../crates/tl-catalog/src/lib.rs#L175) · [`NodePlanState`](../crates/tl-catalog/src/lib.rs#L188) · [`Reason`](../crates/tl-catalog/src/lib.rs#L197)

**Re-exports** [`Projection`](../crates/tl-catalog/src/lib.rs#L5)

- [`fn TableRoot::valid(&self, width: usize) -> bool`](../crates/tl-catalog/src/lib.rs#L209)
- [`fn Completion::sealed(&self) -> bool`](../crates/tl-catalog/src/lib.rs#L221)
- [`fn Completion::matches(&self, op: &OpNode) -> bool`](../crates/tl-catalog/src/lib.rs#L230)
- [`fn Projection::grouping(node: &OpNode) -> Option<(&NodeId, Vec<usize>)>`](../crates/tl-catalog/src/projection.rs#L15)
- [`fn Projection::slots(node: &OpNode) -> impl ExactSizeIterator<Item = (&str, &InputRef, bool)>`](../crates/tl-catalog/src/projection.rs#L36)
- [`fn Projection::fingerprint<'b>(id: &NodeId, slots: impl ExactSizeIterator<Item = (&'b str, &'b InputRef, bool)>, mut lookup: impl FnMut(&str, &NodeId, &str) -> Option<Projection<'a>>, observed: Option<&Observations>) -> Result<Hash>`](../crates/tl-catalog/src/projection.rs#L50)

## tl-cli
Typed command inputs, application wiring and presentation for the library workspace. Connects supplied services. The coordinator owns admission and the node owns worker sessions. [Source](../crates/tl-cli/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Format`](../crates/tl-cli/src/lib.rs#L146) · [`PinCommand`](../crates/tl-cli/src/lib.rs#L153) · [`SecretCommand`](../crates/tl-cli/src/lib.rs#L159) · [`Role`](../crates/tl-cli/src/lib.rs#L165) · [`AuthCommand`](../crates/tl-cli/src/lib.rs#L171) · [`NodeCommand`](../crates/tl-cli/src/lib.rs#L178) · [`GcCommand`](../crates/tl-cli/src/lib.rs#L184) · [`Command`](../crates/tl-cli/src/lib.rs#L192) · [`Invocation`](../crates/tl-cli/src/lib.rs#L221)

**Re-exports** [`Selection`](../crates/tl-cli/src/lib.rs#L144) · [`Target`](../crates/tl-cli/src/lib.rs#L144) · [`local_plan`](../crates/tl-cli/src/lib.rs#L236) · [`local_sql`](../crates/tl-cli/src/lib.rs#L236) · [`Session`](../crates/tl-cli/src/lib.rs#L237) · [`SqlRows`](../crates/tl-cli/src/lib.rs#L237) · [`Subscription`](../crates/tl-cli/src/lib.rs#L237)

- [`fn project<C: Catalog, D: Dispatch>(store: StoreId, catalog: C, workers: D, sql: impl Logical) -> (Coordinator<C, D>, impl CompilerHook)`](../crates/tl-cli/src/lib.rs#L31)
- [`async fn node<N: ComputeHost + Dispatch>(mut host: N, events: impl WorkerEvents + Clone + 'static) -> Result<N>`](../crates/tl-cli/src/lib.rs#L46)
- [`async fn execute_compute<P: WorkerPool>(job: &JobAssignment, abi: String, pool: &P, driver: &impl Driver, sql: &impl View, progress: &mut impl Progress) -> Result<Report> where P::Session: WorkerCall`](../crates/tl-cli/src/lib.rs#L67)
- [`async fn query<E: Engine>(owner: &Coordinator<impl Catalog, impl Dispatch>, caller: &Caller, query: Query, views: &[CatalogView], engine: &E, reader: &(impl ArtifactReader + Clone + Send + 'static)) -> Result<E::Output>`](../crates/tl-cli/src/lib.rs#L93)
- [`async fn collect<P: RetentionPolicy>(owner: &Coordinator<impl Catalog, impl Dispatch>, caller: &Caller, store: &impl Maintenance, dry_run: bool, active: &ActiveRuns, policy: &Retention, now_s: u64) -> Result<GcResult>`](../crates/tl-cli/src/lib.rs#L110)
- [`fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8>`](../crates/tl-cli/src/lib.rs#L135)
- [`fn repository_tool(command: Command, json: bool) -> Result<u8>`](../crates/tl-cli/src/lib.rs#L230)
- [`fn local_plan(store: Option<String>, branch: Option<String>, args: (String, Vec<String>), from_ref: Option<String>, cache: Option<String>, locked: bool, json: bool) -> Result<u8>`](../crates/tl-cli/src/client/plan.rs#L28)
- [`fn local_sql(store: Option<String>, branch: Option<String>, statement: String, params: Option<String>, format: Format) -> Result<u8>`](../crates/tl-cli/src/client.rs#L101)
- [`async fn Session::connect(root: &Path, binary: Option<&Path>) -> Result<Self>`](../crates/tl-cli/src/session.rs#L30)
- [`async fn Session::plan(&self, request: Plan) -> Result<PlanSummary>`](../crates/tl-cli/src/session.rs#L95)
- [`async fn Session::sql(&self, branch: String, query: Query) -> Result<SqlRows>`](../crates/tl-cli/src/session.rs#L112)
- [`async fn Session::health(&self) -> Result<Health>`](../crates/tl-cli/src/session.rs#L120)
- [`async fn Session::watch(&self) -> Result<Subscription>`](../crates/tl-cli/src/session.rs#L129)
- [`async fn Subscription::next(&mut self) -> Result<Option<Health>>`](../crates/tl-cli/src/session.rs#L226)
- [`async fn SqlRows::next(&mut self) -> Result<Option<RecordBatch>>`](../crates/tl-cli/src/session.rs#L239)

## tl-coord
One store owner for local and hosted projects. Previews and runs share preparation. Reads catalog metadata, checks provider scope and dispatches jobs. Scheduler decisions are pure. [Source](../crates/tl-coord/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Dispatch`](../crates/tl-coord/src/lib.rs#L29) · [`ActiveJob`](../crates/tl-coord/src/lib.rs#L35) · [`AcceptedEvent`](../crates/tl-coord/src/lib.rs#L43) · [`RunJournal`](../crates/tl-coord/src/lib.rs#L52) · [`Coordinator`](../crates/tl-coord/src/lib.rs#L58) · [`StartedRun`](../crates/tl-coord/src/lib.rs#L66) · [`PlanSummary`](../crates/tl-coord/src/lib.rs#L73) · [`RunRequest`](../crates/tl-coord/src/lib.rs#L81) · [`RunState`](../crates/tl-coord/src/lib.rs#L87) · [`Status`](../crates/tl-coord/src/lib.rs#L97) · [`Subscription`](../crates/tl-coord/src/lib.rs#L227) · [`Runs`](../crates/tl-coord/src/lib.rs#L234) · [`Tables`](../crates/tl-coord/src/lib.rs#L247) · [`GcResult`](../crates/tl-coord/src/lib.rs#L259) · [`History`](../crates/tl-coord/src/lib.rs#L264) · [`Transfers`](../crates/tl-coord/src/lib.rs#L281) · [`StoreApi`](../crates/tl-coord/src/lib.rs#L309) · [`Placement`](../crates/tl-coord/src/lib.rs#L312) · [`RunScope`](../crates/tl-coord/src/lib.rs#L325) · [`RunResults`](../crates/tl-coord/src/lib.rs#L333) · [`Outcome`](../crates/tl-coord/src/lib.rs#L344) · [`Scheduler`](../crates/tl-coord/src/lib.rs#L358) · [`Fact`](../crates/tl-coord/src/lib.rs#L369) · [`Decision`](../crates/tl-coord/src/lib.rs#L392)

**Re-exports** [`Project`](../crates/tl-coord/src/lib.rs#L25) · [`QueryResult`](../crates/tl-coord/src/lib.rs#L25)

- [`fn Dispatch::assign(&self, job: JobAssignment) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L30) *trait*
- [`fn Dispatch::cancel(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L31) *trait*
- [`fn AcceptedEvent::event(&self) -> &JobEvent`](../crates/tl-coord/src/lib.rs#L46)
- [`fn RunJournal::record(&self, accepted: &[AcceptedEvent]) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L53) *trait*
- [`fn Coordinator::new(store: StoreId, catalog: C, workers: D) -> Self`](../crates/tl-coord/src/lib.rs#L107)
- [`fn Coordinator::store(&self) -> &StoreId`](../crates/tl-coord/src/lib.rs#L111)
- [`async fn Coordinator::query<B>(&self, caller: &Caller, provider: &StoreId, query: Query, views: &[CatalogView], run: impl AsyncFnOnce(Query, &[CatalogView]) -> Result<B>) -> Result<B> where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-coord/src/lib.rs#L117)
- [`async fn Coordinator::collect(&self, caller: &Caller, provider: &StoreId, dry_run: bool, inventory: impl AsyncFnOnce() -> Result<LiveObjectGraph>, decide: impl FnOnce(&LiveObjectGraph) -> Result<GcPlan>, apply: impl AsyncFnOnce(GcPlan) -> Result<Reclaimed>) -> Result<GcResult>`](../crates/tl-coord/src/lib.rs#L135)
- [`async fn Coordinator::plan(&self, caller: &Caller, request: &PlanRequest) -> Result<PlanSummary>`](../crates/tl-coord/src/lib.rs#L156)
- [`async fn Coordinator::start_run<S: Scheduler>(&self, caller: &Caller, request: RunRequest, created_at_s: u64) -> Result<(StartedRun<S, D>, Vec<Decision>)>`](../crates/tl-coord/src/lib.rs#L163)
- [`fn StartedRun::scope(&self) -> &RunScope`](../crates/tl-coord/src/lib.rs#L179)
- [`async fn StartedRun::dispatch(&self, job: JobAssignment) -> Result<()>`](../crates/tl-coord/src/lib.rs#L184)
- [`async fn StartedRun::cancel(&self, lease: &Lease) -> Result<()>`](../crates/tl-coord/src/lib.rs#L189)
- [`fn RunScope::assign(&self, job: JobId, worker: WorkerId, generation: u64, resources: Capacity, task: JobTask) -> Result<JobAssignment>`](../crates/tl-coord/src/lib.rs#L196)
- [`fn RunScope::track(&self, assignment: JobAssignment) -> Result<ActiveJob>`](../crates/tl-coord/src/lib.rs#L209)
- [`fn ActiveJob::revoke(&mut self)`](../crates/tl-coord/src/lib.rs#L216)
- [`fn ActiveJob::accept(&mut self, live_epoch: u64, event: JobEvent) -> Result<AcceptedEvent>`](../crates/tl-coord/src/lib.rs#L222)
- [`fn Subscription::initial(&self) -> &Status`](../crates/tl-coord/src/lib.rs#L230) *trait*
- [`fn Subscription::next(&mut self) -> impl Future<Output = Result<Option<Status>>> + Send`](../crates/tl-coord/src/lib.rs#L231) *trait*
- [`fn Runs::plan(&self, caller: &Caller, request: &PlanRequest) -> impl Future<Output = Result<PlanSummary>> + Send`](../crates/tl-coord/src/lib.rs#L236) *trait*
- [`fn Runs::run(&self, caller: &Caller, request: RunRequest) -> impl Future<Output = Result<Self::Events>> + Send`](../crates/tl-coord/src/lib.rs#L242) *trait*
- [`fn Runs::observe(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<Self::Events>> + Send`](../crates/tl-coord/src/lib.rs#L243) *trait*
- [`fn Runs::cancel(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L244) *trait*
- [`fn Tables::sql(&self, caller: &Caller, query: Query) -> impl Future<Output = Result<Self::Stream>> + Send`](../crates/tl-coord/src/lib.rs#L249) *trait*
- [`fn Tables::edit(&self, caller: &Caller, head: Head, table: TargetPort, change: Edit<RecordBatch>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-coord/src/lib.rs#L250) *trait*
- [`fn History::refs(&self, caller: &Caller) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send`](../crates/tl-coord/src/lib.rs#L265) *trait*
- [`fn History::pins(&self, caller: &Caller) -> impl Future<Output = Result<Vec<PinEntry>>> + Send`](../crates/tl-coord/src/lib.rs#L266) *trait*
- [`fn History::resolve(&self, caller: &Caller, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send`](../crates/tl-coord/src/lib.rs#L267) *trait*
- [`fn History::edit_ref(&self, caller: &Caller, edit: RefEdit) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L272) *trait*
- [`fn History::gc(&self, caller: &Caller, policy: Retention, dry_run: bool) -> impl Future<Output = Result<GcResult>> + Send`](../crates/tl-coord/src/lib.rs#L273) *trait*
- [`fn Transfers::fetch(&self, caller: &Caller, remote: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send`](../crates/tl-coord/src/lib.rs#L282) *trait*
- [`fn Transfers::pull(&self, caller: &Caller, transfer: Transfer, slice: Option<Query>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-coord/src/lib.rs#L288) *trait*
- [`fn Transfers::plan_push(&self, caller: &Caller, head: &Head, manifest: &CommitManifest) -> impl Future<Output = Result<Transfer>> + Send`](../crates/tl-coord/src/lib.rs#L294) *trait*
- [`fn Transfers::commit_push(&self, caller: &Caller, head: Head, transfer: Transfer) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-coord/src/lib.rs#L300) *trait*
- [`fn Outcome::published(&self, result: Publication) -> Result<RunState>`](../crates/tl-coord/src/lib.rs#L353)
- [`fn Scheduler::select_node(job: &Placement, available: &[Heartbeat]) -> Option<WorkerId>`](../crates/tl-coord/src/lib.rs#L361) *trait*
- [`fn Scheduler::start(plan: ExecutionPlan, scope: &RunScope) -> Result<(Self, Vec<Decision>)> where Self: Sized`](../crates/tl-coord/src/lib.rs#L363) *trait*
- [`fn Scheduler::transition(&mut self, fact: Fact) -> Result<Vec<Decision>>`](../crates/tl-coord/src/lib.rs#L366) *trait*
- [`async fn Project::plan(&self, caller: &Caller, request: Plan) -> Result<PlanSummary>`](../crates/tl-coord/src/project/preview.rs#L19)
- [`fn QueryResult::batches(&mut self) -> &mut Batches`](../crates/tl-coord/src/project.rs#L33)
- [`fn Project::new(store: Store<S>, repository: PathBuf) -> Result<Self>`](../crates/tl-coord/src/project.rs#L60)
- [`fn Project::store(&self) -> &StoreId`](../crates/tl-coord/src/project.rs#L73)
- [`fn Project::health(&self, caller: &Caller) -> Result<watch::Receiver<Health>>`](../crates/tl-coord/src/project.rs#L85)
- [`async fn Project::sql(&self, caller: &Caller, branch: String, request: Query) -> Result<QueryResult>`](../crates/tl-coord/src/project.rs#L100)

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
- [`fn Driver::execute<B>(&self, task: Task<'_>, view: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync, worker: &mut impl WorkerCall, progress: &mut impl Progress) -> impl Future<Output = Result<Report>> + Send where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-exec/src/lib.rs#L281) *trait*
- [`fn Task::input_digest(self, id: InvocationId<'_>, versions: &Map<SlotKey, Hash>, ready_order: Option<&Hash>) -> Result<Hash>`](../crates/tl-exec/src/lib.rs#L327)

## tl-gc
Decide which logical objects to retain using inventory, active runs and supplied time. Pure policy. The store performs deletion under exclusive access. [Source](../crates/tl-gc/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`MIN_ORPHAN_GRACE_S`](../crates/tl-gc/src/lib.rs#L7) · [`ActiveRuns`](../crates/tl-gc/src/lib.rs#L10) · [`RetentionPolicy`](../crates/tl-gc/src/lib.rs#L28)

- [`fn effective_grace_s(policy: &Retention) -> u64`](../crates/tl-gc/src/lib.rs#L17)
- [`fn ActiveRuns::protects(&self, id: &ArtifactId) -> bool`](../crates/tl-gc/src/lib.rs#L23)
- [`fn RetentionPolicy::plan_gc(graph: &LiveObjectGraph, active: &ActiveRuns, policy: &Retention, now_s: u64) -> Result<GcPlan>`](../crates/tl-gc/src/lib.rs#L32) *trait*

## tl-graph
Checked computations, schemas, anonymous identities and source names. Data only. Compilation keeps the serializable graph separate from local names. [Source](../crates/tl-graph/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Compilation`](../crates/tl-graph/src/lib.rs#L10) · [`NodeId`](../crates/tl-graph/src/lib.rs#L15) · [`ActorId`](../crates/tl-graph/src/lib.rs#L16) · [`PortId`](../crates/tl-graph/src/lib.rs#L17) · [`SlotKey`](../crates/tl-graph/src/lib.rs#L18) · [`LineageId`](../crates/tl-graph/src/lib.rs#L22) · [`TargetPort`](../crates/tl-graph/src/lib.rs#L32) · [`InputRef`](../crates/tl-graph/src/lib.rs#L46) · [`PortRef`](../crates/tl-graph/src/lib.rs#L61) · [`SourceMap`](../crates/tl-graph/src/lib.rs#L70) · [`DesiredGraph`](../crates/tl-graph/src/lib.rs#L79) · [`PersistMode`](../crates/tl-graph/src/lib.rs#L85) · [`Runtime`](../crates/tl-graph/src/lib.rs#L91) · [`ComputeShape`](../crates/tl-graph/src/lib.rs#L96) · [`TuneHints`](../crates/tl-graph/src/lib.rs#L105) · [`ActorSpec`](../crates/tl-graph/src/lib.rs#L108) · [`InputSpec`](../crates/tl-graph/src/lib.rs#L116) · [`SqlSpec`](../crates/tl-graph/src/lib.rs#L125) · [`OpKind`](../crates/tl-graph/src/lib.rs#L136) · [`OpNode`](../crates/tl-graph/src/lib.rs#L154) · [`LoopExport`](../crates/tl-graph/src/lib.rs#L195) · [`LoopBindings`](../crates/tl-graph/src/lib.rs#L202) · [`InvocationScope`](../crates/tl-graph/src/lib.rs#L225) · [`RankAssignment`](../crates/tl-graph/src/lib.rs#L245) · [`InputOrder`](../crates/tl-graph/src/lib.rs#L251) · [`Delivery`](../crates/tl-graph/src/lib.rs#L258) · [`OutputDelivery`](../crates/tl-graph/src/lib.rs#L270) · [`CallSpec`](../crates/tl-graph/src/lib.rs#L281) · [`Arg`](../crates/tl-graph/src/lib.rs#L293) · [`Projection`](../crates/tl-graph/src/lib.rs#L304) · [`TypeSpec`](../crates/tl-graph/src/lib.rs#L359) · [`Field`](../crates/tl-graph/src/lib.rs#L374) · [`Schema`](../crates/tl-graph/src/lib.rs#L379)

- [`fn TargetPort::version_hash(&self, reference: &str) -> Hash`](../crates/tl-graph/src/lib.rs#L38)
- [`fn InputRef::target(&self) -> TargetPort`](../crates/tl-graph/src/lib.rs#L52)
- [`fn InputRef::at(&self, index: usize) -> Self`](../crates/tl-graph/src/lib.rs#L55)
- [`fn lineage(op: &str, inputs: &Map<SlotKey, InputRef>) -> LineageId`](../crates/tl-graph/src/lib.rs#L165)
- [`fn DesiredGraph::insert(&mut self, mut node: OpNode) -> Result<NodeId>`](../crates/tl-graph/src/lib.rs#L169)
- [`fn same_outputs(left: &Map<PortId, Schema>, right: &Map<PortId, Schema>) -> bool`](../crates/tl-graph/src/lib.rs#L185)
- [`fn LoopBindings::hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash`](../crates/tl-graph/src/lib.rs#L208)
- [`fn LoopBindings::captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef>`](../crates/tl-graph/src/lib.rs#L211)
- [`fn LoopBindings::inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef>`](../crates/tl-graph/src/lib.rs#L214)
- [`fn CallSpec::vectorized(&self) -> bool`](../crates/tl-graph/src/lib.rs#L310)
- [`fn CallSpec::participants(&self) -> impl Iterator<Item = &SlotKey>`](../crates/tl-graph/src/lib.rs#L316)
- [`fn CallSpec::group_slot(domain: &str, position: usize) -> SlotKey`](../crates/tl-graph/src/lib.rs#L323)
- [`fn OpNode::routes_alternatives(&self) -> bool`](../crates/tl-graph/src/lib.rs#L331)
- [`fn OpNode::has_side_inputs(&self) -> bool`](../crates/tl-graph/src/lib.rs#L337)
- [`fn OpNode::input_delivery(&self, slot: &str) -> Option<Delivery>`](../crates/tl-graph/src/lib.rs#L343)
- [`fn Field::new(name: impl Into<String>, ty: TypeSpec) -> Self`](../crates/tl-graph/src/lib.rs#L381)
- [`fn TypeSpec::accepts(&self, source: &Self) -> bool`](../crates/tl-graph/src/lib.rs#L386)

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

**Types and constants** [`SqlLogicalValidator`](../crates/tl-lang/src/lib.rs#L14) · [`Frontend`](../crates/tl-lang/src/lib.rs#L28) · [`Check`](../crates/tl-lang/src/lib.rs#L77) · [`Severity`](../crates/tl-lang/src/lib.rs#L84) · [`Diagnostic`](../crates/tl-lang/src/lib.rs#L91) · [`Manifest`](../crates/tl-lang/src/lib.rs#L184) · [`Project`](../crates/tl-lang/src/lib.rs#L194) · [`Dep`](../crates/tl-lang/src/lib.rs#L206) · [`DependencyStore`](../crates/tl-lang/src/lib.rs#L214) · [`Preset`](../crates/tl-lang/src/lib.rs#L221) · [`Python`](../crates/tl-lang/src/lib.rs#L229) · [`Rust`](../crates/tl-lang/src/lib.rs#L240) · [`Lock`](../crates/tl-lang/src/lib.rs#L252) · [`Pin`](../crates/tl-lang/src/lib.rs#L260) · [`PackageInputs`](../crates/tl-lang/src/lib.rs#L301) · [`WARNINGS`](../crates/tl-lang/src/lib.rs#L311)

**Re-exports** [`PythonSyntax`](../crates/tl-lang/src/lib.rs#L5) · [`valid_reference`](../crates/tl-lang/src/lib.rs#L135) · [`Editor`](../crates/tl-lang/src/lib.rs#L274)

- [`fn SqlLogicalValidator::validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-lang/src/lib.rs#L15) *trait*
- [`fn Frontend::new(sql: S) -> Self`](../crates/tl-lang/src/lib.rs#L33)
- [`fn Frontend::with_python_syntax(mut self, syntax: PythonSyntax) -> Self`](../crates/tl-lang/src/lib.rs#L38)
- [`fn Frontend::compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation>`](../crates/tl-lang/src/lib.rs#L45)
- [`fn Frontend::check(&mut self, snapshot: &dyn Vfs) -> Result<Check>`](../crates/tl-lang/src/lib.rs#L51)
- [`fn Frontend::editor_request(&mut self, snapshot: &dyn Vfs, path: &str, method: &str, params: &Value) -> Result<Value>`](../crates/tl-lang/src/lib.rs#L66)
- [`fn generate(vfs: &dyn Vfs) -> Result<Map<String, String>>`](../crates/tl-lang/src/lib.rs#L103)
- [`fn format(source: &str) -> Result<String>`](../crates/tl-lang/src/lib.rs#L111)
- [`fn summary(file: &str, text: &str, symbol: &str) -> Result<Option<String>>`](../crates/tl-lang/src/lib.rs#L115)
- [`fn capabilities() -> Value`](../crates/tl-lang/src/lib.rs#L119)
- [`fn editor_request(vfs: &dyn Vfs, path: &str, method: &str, params: &Value, names: Option<&SourceMap>) -> Result<Value>`](../crates/tl-lang/src/lib.rs#L124)
- [`fn project_manifest(vfs: &dyn Vfs, fallback: Option<&str>) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L138)
- [`fn parse_manifest(src: &str) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L151)
- [`fn read_manifest(vfs: &dyn Vfs) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L155)
- [`fn lock(vfs: &dyn Vfs, cfg: &Manifest) -> Result<Lock>`](../crates/tl-lang/src/lib.rs#L161)
- [`fn verify_lock(vfs: &dyn Vfs, cfg: &Manifest, pins: &Lock) -> Result<()>`](../crates/tl-lang/src/lib.rs#L167)
- [`fn package_hash(vfs: &dyn Vfs, name: &str) -> Result<Hash>`](../crates/tl-lang/src/lib.rs#L178)
- [`fn package_inputs(vfs: &dyn Vfs, cfg: &Manifest) -> Result<PackageInputs>`](../crates/tl-lang/src/lib.rs#L306)
- [`fn valid_reference(name: &str) -> bool`](../crates/tl-lang/src/config.rs#L32)
- [`fn Editor::request<S: crate::SqlLogicalValidator>(&mut self, frontend: &mut crate::Frontend<S>, vfs: &dyn Vfs, path: &str, method: &str, params: &Value) -> Result<Value>`](../crates/tl-lang/src/lsp.rs#L127)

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
- [`fn in_process<T: Send>(window: Credit, measure: fn(&T) -> Result<u64>) -> Result<(Channel<T>, Channel<T>)>`](../crates/tl-net/src/flow.rs#L172)
- [`fn PoolLayout::new(connections: usize, windows: &[Credit], budget: Credit) -> Result<Self>`](../crates/tl-net/src/pool.rs#L28)
- [`fn PoolLayout::outgoing(self, endpoint: Endpoint, ticket: PeerTicket<Hash>, scope: Hash) -> OutgoingPool`](../crates/tl-net/src/pool.rs#L57)
- [`fn PoolLayout::incoming(self, endpoint: Endpoint, expected_client: Hash, scope: Hash) -> IncomingPool`](../crates/tl-net/src/pool.rs#L64)
- [`async fn OutgoingPool::open(&self, stream: usize) -> Result<Channel<Payload>>`](../crates/tl-net/src/pool.rs#L101)
- [`async fn IncomingPool::accept(&self, socket: TcpStream, route: Carrier) -> Result<Vec<(usize, Channel<Payload>)>>`](../crates/tl-net/src/pool.rs#L146)
- [`fn Sealed::new(file: File) -> Result<Self>`](../crates/tl-net/src/shared.rs#L22)
- [`fn Sealed::file(&self) -> &File`](../crates/tl-net/src/shared.rs#L32)
- [`fn Sealed::size(&self) -> u64`](../crates/tl-net/src/shared.rs#L36)
- [`fn spki_pin(cert: &CertificateDer<'_>) -> Result<Hash>`](../crates/tl-net/src/tls.rs#L46)
- [`fn ticket_digest(client: &str, server: &str, ca: &str, scope: &str, expires_at_s: u64) -> Hash`](../crates/tl-net/src/tls.rs#L58)
- [`fn Endpoint::new(ca: CertificateDer<'static>, chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>, issuer: [u8; 32], name: ServerName<'static>, window: Credit, deadline: Duration) -> Result<Self>`](../crates/tl-net/src/tls.rs#L79)
- [`async fn Endpoint::accept(&self, socket: TcpStream, expected_client: &str, scope: &str, windows: &[Credit], route: Carrier) -> Result<Vec<Channel<Payload>>>`](../crates/tl-net/src/tls.rs#L135)
- [`async fn Endpoint::connect(&self, ticket: PeerTicket<Hash>, scope: &Hash, windows: &[Credit]) -> Result<Vec<Channel<Payload>>>`](../crates/tl-net/src/tls.rs#L190)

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

**Types and constants** [`CacheRule`](../crates/tl-plan/src/lib.rs#L22) · [`RetrySpec`](../crates/tl-plan/src/lib.rs#L36) · [`PlanRequest`](../crates/tl-plan/src/lib.rs#L42) · [`PlanReport`](../crates/tl-plan/src/lib.rs#L54) · [`ExecutionPlan`](../crates/tl-plan/src/lib.rs#L65) · [`StageCompletion`](../crates/tl-plan/src/lib.rs#L85) · [`DerivedKeys`](../crates/tl-plan/src/lib.rs#L159)

**Re-exports** [`CacheStatement`](../crates/tl-plan/src/lib.rs#L10) · [`parse_cache`](../crates/tl-plan/src/lib.rs#L10)

- [`fn ExecutionPlan::complete_stage(&mut self, result: StageCompletion) -> Result<Vec<usize>>`](../crates/tl-plan/src/lib.rs#L96)
- [`fn PlanRequest::base_nodes(&self) -> Result<Set<NodeId>>`](../crates/tl-plan/src/lib.rs#L103)
- [`fn PlanRequest::additional_nodes(&self, base: &BaseSnapshot<'_>) -> Result<Set<NodeId>>`](../crates/tl-plan/src/lib.rs#L114)
- [`fn PlanRequest::bind(current: Compilation, paths: &[String], branch: String, cache: Option<&str>, base: Option<(&Compilation, &BaseSnapshot<'_>)>) -> Result<Self>`](../crates/tl-plan/src/lib.rs#L132)
- [`fn DerivedKeys::resolve_names(&self, graph: &DesiredGraph, names: &mut SourceMap) -> Result<()>`](../crates/tl-plan/src/lib.rs#L173)
- [`fn derive_keys<'a>(request: &PlanRequest, base: &BaseSnapshot<'a>) -> Result<(DerivedKeys<'a>, ProbeSpec)>`](../crates/tl-plan/src/lib.rs#L183)
- [`fn finalize_plan(keys: DerivedKeys<'_>, probe: &ProbeResult, inputs: &InputSnapshots, pricing: &Pricing) -> Result<ExecutionPlan>`](../crates/tl-plan/src/lib.rs#L200)
- [`fn resolve_historical<'a>(base: &BaseSnapshot<'a>, graph: &DesiredGraph, names: &mut SourceMap) -> Result<&'a Map<NodeId, ResolvedNode>>`](../crates/tl-plan/src/lib.rs#L215)
- [`fn parse_cache(src: &str) -> Result<Vec<Statement<'_>>>`](../crates/tl-plan/src/targets/statements.rs#L47)

## tl-python
Native Python worker bindings. Convert typed projections and results at the Python boundary and deliver bounded Arrow batches. [Source](../crates/tl-python/src/lib.rs) · [Map](#crate-dependencies)

## tl-repo
Repository snapshots, per-run commits, dependency pins and transfers. Repository providers perform Git reads, writes and network transfers. [Source](../crates/tl-repo/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Dependency`](../crates/tl-repo/src/lib.rs#L14) · [`Repository`](../crates/tl-repo/src/lib.rs#L19) · [`Capture`](../crates/tl-repo/src/lib.rs#L29) · [`RunHistory`](../crates/tl-repo/src/lib.rs#L35) · [`GitTransfer`](../crates/tl-repo/src/lib.rs#L44) · [`WorkingTree`](../crates/tl-repo/src/lib.rs#L77) · [`Resolver`](../crates/tl-repo/src/lib.rs#L117)

**Re-exports** [`init`](../crates/tl-repo/src/lib.rs#L64) · [`GitRepository`](../crates/tl-repo/src/lib.rs#L73) · [`GitVfs`](../crates/tl-repo/src/lib.rs#L73) · [`Preview`](../crates/tl-repo/src/lib.rs#L74)

- [`fn Repository::working_tree(&self, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>`](../crates/tl-repo/src/lib.rs#L21) *trait*
- [`fn Repository::at_commit(&self, revision: &GitRevision, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>`](../crates/tl-repo/src/lib.rs#L22) *trait*
- [`fn RunHistory::capture(&mut self, snapshot: &Self::Snapshot, request: Capture) -> Result<GitRun>`](../crates/tl-repo/src/lib.rs#L39) *trait*
- [`fn RunHistory::release(&mut self, run: &RunId, expected: &GitRevision) -> Result<()>`](../crates/tl-repo/src/lib.rs#L41) *trait*
- [`fn GitTransfer::fetch(&self, remote: &str, reference: &str) -> impl Future<Output = Result<GitRevision>> + Send`](../crates/tl-repo/src/lib.rs#L45) *trait*
- [`fn GitTransfer::push_run(&self, remote: &str, run: &RunId, revision: &GitRevision) -> impl Future<Output = Result<()>> + Send`](../crates/tl-repo/src/lib.rs#L46) *trait*
- [`fn GitTransfer::pin_dependency(&self, git: &str, rev: &str, expected: Option<&Hash>) -> impl Future<Output = Result<GitRevision>> + Send`](../crates/tl-repo/src/lib.rs#L53) *trait*
- [`fn WorkingTree::discover(dir: &Path) -> Result<Self>`](../crates/tl-repo/src/lib.rs#L85)
- [`fn WorkingTree::root(&self) -> &Path`](../crates/tl-repo/src/lib.rs#L88)
- [`fn WorkingTree::contains(&self, path: &str) -> bool`](../crates/tl-repo/src/lib.rs#L91)
- [`fn WorkingTree::local_config(&self) -> Result<Option<String>>`](../crates/tl-repo/src/lib.rs#L97)
- [`fn WorkingTree::mount_override(&mut self, alias: &str, dir: &Path) -> Result<()>`](../crates/tl-repo/src/lib.rs#L100)
- [`fn WorkingTree::mount(&mut self, alias: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/lib.rs#L103)
- [`fn WorkingTree::pin(&self, url: &str, revision: &str) -> Result<GitRevision>`](../crates/tl-repo/src/lib.rs#L107)
- [`fn WorkingTree::write(&self, changes: &Map<String, String>) -> Result<()>`](../crates/tl-repo/src/lib.rs#L111)
- [`fn Resolver::stage(tree: &WorkingTree) -> Result<Self>`](../crates/tl-repo/src/lib.rs#L119)
- [`fn Resolver::lock(&self, manifest: &str) -> Result<String>`](../crates/tl-repo/src/lib.rs#L122)
- [`fn GitRepository::run(&self, run: &str) -> Result<GitRun>`](../crates/tl-repo/src/history.rs#L169)
- [`fn GitRepository::protect(&self, watermark: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/history.rs#L176)
- [`fn GitRepository::verify_protection(&self, watermark: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/history.rs#L187)
- [`fn GitRepository::unprotect(&self, watermark: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/history.rs#L196)
- [`fn init(directory: &Path) -> Result<PathBuf>`](../crates/tl-repo/src/init.rs#L65)
- [`fn GitRepository::root(&self) -> &Path`](../crates/tl-repo/src/preview.rs#L8)
- [`fn GitRepository::local_config(&self) -> Result<Option<String>>`](../crates/tl-repo/src/preview.rs#L12)
- [`fn GitRepository::proposal(&self, store: &Path) -> Result<(Preview, Map<String, Preview>)>`](../crates/tl-repo/src/preview.rs#L47)
- [`fn GitRepository::at_preview(&self, source: &Preview) -> Result<GitVfs>`](../crates/tl-repo/src/preview.rs#L63)
- [`fn GitRepository::mount_preview(&self, mut source: GitVfs, pins: &Map<String, Dependency>, overrides: &Map<String, Preview>) -> Result<GitVfs>`](../crates/tl-repo/src/preview.rs#L70)
- [`fn GitVfs::blob_id(&self, path: &str) -> Option<&str>`](../crates/tl-repo/src/preview.rs#L95)
- [`fn GitVfs::preview(&self) -> Preview`](../crates/tl-repo/src/snapshot.rs#L56)
- [`fn GitRepository::open(dir: &Path) -> Result<Self>`](../crates/tl-repo/src/snapshot.rs#L79)
- [`fn GitRepository::at_tree(&self, tree: &GitRevision, deps: &Map<String, Dependency>) -> Result<GitVfs>`](../crates/tl-repo/src/snapshot.rs#L97)
- [`fn GitRepository::with_overrides(&self, deps: &Map<String, Dependency>, overrides: &Map<String, PathBuf>) -> Result<GitVfs>`](../crates/tl-repo/src/snapshot.rs#L112)

## tl-run
Store, caller and run identities, Git provenance, inventory and retention data. Values and validation only. No Git or store access. [Source](../crates/tl-run/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`RunId`](../crates/tl-run/src/lib.rs#L7) · [`CommitId`](../crates/tl-run/src/lib.rs#L8) · [`StoreId`](../crates/tl-run/src/lib.rs#L12) · [`ArtifactId`](../crates/tl-run/src/lib.rs#L22) · [`GitRevision`](../crates/tl-run/src/lib.rs#L33) · [`Preview`](../crates/tl-run/src/lib.rs#L37) · [`GitRun`](../crates/tl-run/src/lib.rs#L62) · [`Caller`](../crates/tl-run/src/lib.rs#L73) · [`LiveObjectGraph`](../crates/tl-run/src/lib.rs#L81) · [`RunRef`](../crates/tl-run/src/lib.rs#L91) · [`LiveArtifact`](../crates/tl-run/src/lib.rs#L97) · [`Eviction`](../crates/tl-run/src/lib.rs#L106) · [`Retention`](../crates/tl-run/src/lib.rs#L114) · [`GcPlan`](../crates/tl-run/src/lib.rs#L122) · [`Reclaimed`](../crates/tl-run/src/lib.rs#L129)

- [`fn GitRevision::parse(hex: &str) -> Result<Self>`](../crates/tl-run/src/lib.rs#L43)
- [`fn GitRevision::as_str(&self) -> &str`](../crates/tl-run/src/lib.rs#L49)

## tl-server
Authorize sessions, check provenance and select the owning project. Host interfaces scope repository reads, uploads and recovery. No worker execution. [Source](../crates/tl-server/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Permission`](../crates/tl-server/src/lib.rs#L14) · [`Credential`](../crates/tl-server/src/lib.rs#L25) · [`Authorized`](../crates/tl-server/src/lib.rs#L27) · [`Registry`](../crates/tl-server/src/lib.rs#L31) · [`Provenance`](../crates/tl-server/src/lib.rs#L41) · [`CompilerHook`](../crates/tl-server/src/lib.rs#L64) · [`SourcePolicy`](../crates/tl-server/src/lib.rs#L68) · [`UploadScope`](../crates/tl-server/src/lib.rs#L86) · [`PartUrl`](../crates/tl-server/src/lib.rs#L94) · [`UploadAuthority`](../crates/tl-server/src/lib.rs#L99) · [`Recovery`](../crates/tl-server/src/lib.rs#L114)

**Re-exports** [`serve_local`](../crates/tl-server/src/lib.rs#L122)

- [`fn Registry::authorize(&self, credential: &Credential, store: &StoreId, permission: Permission) -> Result<Authorized<'_, Self::Owner>>`](../crates/tl-server/src/lib.rs#L33) *trait*
- [`fn Provenance::clean(&self) -> bool`](../crates/tl-server/src/lib.rs#L52)
- [`fn CompilerHook::compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation>`](../crates/tl-server/src/lib.rs#L65) *trait*
- [`fn SourcePolicy::verify(&self, source: Provenance<'_>) -> Result<()>`](../crates/tl-server/src/lib.rs#L71) *trait*
- [`fn SourcePolicy::compile_at(&self, source: Provenance<'_>, repo: &impl Repository, dependencies: &Map<String, Dependency>, compiler: &mut dyn CompilerHook) -> Result<Compilation>`](../crates/tl-server/src/lib.rs#L72) *trait*
- [`fn UploadAuthority::mint_part_urls(&self, caller: &Caller, scope: &UploadScope, parts: &[u32]) -> impl Future<Output = Result<Vec<PartUrl>>> + Send`](../crates/tl-server/src/lib.rs#L100) *trait*
- [`fn UploadAuthority::finish(&self, caller: &Caller, scope: &UploadScope, parts: Vec<Part>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-server/src/lib.rs#L106) *trait*
- [`fn Recovery::recover(&mut self, store: &StoreId) -> impl Future<Output = Result<Vec<RunId>>> + Send`](../crates/tl-server/src/lib.rs#L116) *trait*
- [`fn serve_local(root: &Path) -> Result<()>`](../crates/tl-server/src/local.rs#L180)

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

**Types and constants** [`CatalogView`](../crates/tl-sql/src/lib.rs#L14) · [`InputSchema`](../crates/tl-sql/src/lib.rs#L25) · [`Logical`](../crates/tl-sql/src/lib.rs#L36) · [`Engine`](../crates/tl-sql/src/lib.rs#L48) · [`View`](../crates/tl-sql/src/lib.rs#L63)

**Re-exports** [`predicate_inputs`](../crates/tl-sql/src/lib.rs#L80) · [`Batches`](../crates/tl-sql/src/lib.rs#L81) · [`DataFusion`](../crates/tl-sql/src/lib.rs#L81)

- [`fn Logical::validate_view(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L38) *trait*
- [`fn Logical::describe(&self, query: &Query, schemas: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L43) *trait*
- [`fn Engine::query<B>(&self, request: Query, views: &[CatalogView], read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static) -> impl Future<Output = Result<Self::Output>> + Send where B: Stream<Item = Result<RecordBatch>> + Send + 'static`](../crates/tl-sql/src/lib.rs#L51) *trait*
- [`fn View::view(&self, spec: &SqlSpec, inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>) -> Result<Self::Output>`](../crates/tl-sql/src/lib.rs#L66) *trait*
- [`fn validate_view(query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L85)
- [`fn predicate_inputs(sql: &str) -> Result<Set<String>>`](../crates/tl-sql/src/bind.rs#L279)
- [`fn DataFusion::new(memory_bytes: usize, partitions: usize) -> Result<Self>`](../crates/tl-sql/src/engine.rs#L45)
- [`fn Batches::schema(&self) -> &SchemaRef`](../crates/tl-sql/src/engine.rs#L98)

## tl-storage
Physical object reads, conditional writes, multipart uploads and deletion. Storage providers own connections, retries and object I/O. [Source](../crates/tl-storage/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ObjectMeta`](../crates/tl-storage/src/lib.rs#L8) · [`Condition`](../crates/tl-storage/src/lib.rs#L16) · [`Read`](../crates/tl-storage/src/lib.rs#L22) · [`ObjectReader`](../crates/tl-storage/src/lib.rs#L51) · [`ObjectWriter`](../crates/tl-storage/src/lib.rs#L62) · [`ObjectStore`](../crates/tl-storage/src/lib.rs#L73) · [`ObjectDeleter`](../crates/tl-storage/src/lib.rs#L87) · [`Part`](../crates/tl-storage/src/lib.rs#L91) · [`Multipart`](../crates/tl-storage/src/lib.rs#L96)

**Re-exports** [`Local`](../crates/tl-storage/src/lib.rs#L103) · [`LocalDelete`](../crates/tl-storage/src/lib.rs#L103) · [`LocalUpload`](../crates/tl-storage/src/lib.rs#L103) · [`Traffic`](../crates/tl-storage/src/lib.rs#L103)

- [`fn Read::matches(&self, meta: &ObjectMeta, received: u64) -> bool`](../crates/tl-storage/src/lib.rs#L31)
- [`fn ObjectReader::head(&self, key: &str) -> impl Future<Output = Result<ObjectMeta>> + Send`](../crates/tl-storage/src/lib.rs#L52) *trait*
- [`fn ObjectReader::get(&self, request: Read<'_>) -> impl Future<Output = Result<Vec<u8>>> + Send`](../crates/tl-storage/src/lib.rs#L53) *trait*
- [`fn ObjectReader::list(&self, prefix: &str, after: Option<&str>, limit: usize) -> impl Future<Output = Result<Vec<ObjectMeta>>> + Send`](../crates/tl-storage/src/lib.rs#L54) *trait*
- [`fn ObjectWriter::put(&self, key: &str, bytes: &[u8], condition: Condition) -> impl Future<Output = Result<ObjectMeta>> + Send`](../crates/tl-storage/src/lib.rs#L63) *trait*
- [`fn ObjectStore::begin(&self, key: &str, condition: Condition) -> impl Future<Output = Result<Self::Upload>> + Send`](../crates/tl-storage/src/lib.rs#L75) *trait*
- [`fn ObjectDeleter::delete(&mut self, objects: &[ObjectMeta]) -> impl Future<Output = Result<()>> + Send`](../crates/tl-storage/src/lib.rs#L88) *trait*
- [`fn Multipart::upload(&self, number: u32, bytes: &[u8]) -> impl Future<Output = Result<Part>> + Send`](../crates/tl-storage/src/lib.rs#L97) *trait*
- [`fn Multipart::complete(self, parts: Vec<Part>) -> impl Future<Output = Result<ObjectMeta>> + Send`](../crates/tl-storage/src/lib.rs#L98) *trait*
- [`fn Multipart::abort(self) -> impl Future<Output = Result<()>> + Send`](../crates/tl-storage/src/lib.rs#L99) *trait*
- [`fn Local::open(path: impl AsRef<Path>, concurrency: usize, max_bytes: usize) -> Result<(Self, LocalDelete)>`](../crates/tl-storage/src/local/mod.rs#L61)
- [`fn Local::traffic(&self) -> Traffic`](../crates/tl-storage/src/local/mod.rs#L78)

## tl-store
Read logical artifacts, persist outputs, publish manifests and reclaim storage. Provider interfaces own storage, synchronization and exclusive deletion. [Source](../crates/tl-store/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ArtifactReader`](../crates/tl-store/src/lib.rs#L19) · [`ArtifactWriter`](../crates/tl-store/src/lib.rs#L25) · [`PublicationStore`](../crates/tl-store/src/lib.rs#L38) · [`Reclaimer`](../crates/tl-store/src/lib.rs#L48) · [`Maintenance`](../crates/tl-store/src/lib.rs#L61) · [`References`](../crates/tl-store/src/lib.rs#L67) · [`Editable`](../crates/tl-store/src/lib.rs#L74) · [`SyncStore`](../crates/tl-store/src/lib.rs#L83)

**Re-exports** [`Catalog`](../crates/tl-store/src/lib.rs#L8) · [`CommitManifest`](../crates/tl-store/src/lib.rs#L8) · [`Edit`](../crates/tl-store/src/lib.rs#L8) · [`Head`](../crates/tl-store/src/lib.rs#L8) · [`PinEntry`](../crates/tl-store/src/lib.rs#L8) · [`PlanningBase`](../crates/tl-store/src/lib.rs#L8) · [`Publication`](../crates/tl-store/src/lib.rs#L8) · [`RefEdit`](../crates/tl-store/src/lib.rs#L8) · [`RefEntry`](../crates/tl-store/src/lib.rs#L8) · [`Scoped`](../crates/tl-store/src/lib.rs#L8) · [`Transfer`](../crates/tl-store/src/lib.rs#L8) · [`DatabaseStats`](../crates/tl-store/src/lib.rs#L111) · [`Store`](../crates/tl-store/src/lib.rs#L112) · [`Blob`](../crates/tl-store/src/lib.rs#L117) · [`DenseWriter`](../crates/tl-store/src/lib.rs#L121) · [`ReadSnapshot`](../crates/tl-store/src/lib.rs#L122)

- [`fn ArtifactReader::scan(&self, request: Scan<'_>) -> Self::Stream`](../crates/tl-store/src/lib.rs#L21) *trait*
- [`fn ArtifactWriter::persist(&self, destination: Destination, batches: impl Stream<Item = Result<RecordBatch>> + Send) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-store/src/lib.rs#L28) *trait*
- [`fn PublicationStore::publish(&self, head: Head, manifest: CommitManifest) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-store/src/lib.rs#L39) *trait*
- [`fn Reclaimer::tombstone(&mut self, expected_epoch: u64, artifacts: &Set<ArtifactId>) -> impl Future<Output = Result<Self::Tombstone>> + Send`](../crates/tl-store/src/lib.rs#L50) *trait*
- [`fn Reclaimer::delete(&mut self, committed: Self::Tombstone) -> impl Future<Output = Result<u64>> + Send`](../crates/tl-store/src/lib.rs#L56) *trait*
- [`fn Maintenance::inventory(&self) -> impl Future<Output = Result<LiveObjectGraph>> + Send`](../crates/tl-store/src/lib.rs#L63) *trait*
- [`fn Maintenance::exclusive(&self, expected_epoch: u64) -> impl Future<Output = Result<Self::Owner>> + Send`](../crates/tl-store/src/lib.rs#L64) *trait*
- [`fn References::resolve(&self, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send`](../crates/tl-store/src/lib.rs#L68) *trait*
- [`fn References::pins(&self) -> impl Future<Output = Result<Vec<PinEntry>>> + Send`](../crates/tl-store/src/lib.rs#L69) *trait*
- [`fn References::refs(&self) -> impl Future<Output = Result<Map<String, RefEntry>>> + Send`](../crates/tl-store/src/lib.rs#L70) *trait*
- [`fn References::edit_ref(&self, edit: RefEdit) -> impl Future<Output = Result<()>> + Send`](../crates/tl-store/src/lib.rs#L71) *trait*
- [`fn Editable::edit(&self, head: Head, table: TargetPort, change: Edit<RecordBatch>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-store/src/lib.rs#L75) *trait*
- [`fn SyncStore::fetch(&self, store: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send`](../crates/tl-store/src/lib.rs#L85) *trait*
- [`fn SyncStore::pull(&self, transfer: Transfer) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-store/src/lib.rs#L86) *trait*
- [`fn SyncStore::plan_push(&self, head: &Head, manifest: &CommitManifest) -> impl Future<Output = Result<Transfer>> + Send`](../crates/tl-store/src/lib.rs#L87) *trait*
- [`fn SyncStore::commit_push(&self, head: Head, transfer: Transfer) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-store/src/lib.rs#L92) *trait*
- [`async fn apply_gc(store: &impl Maintenance, plan: GcPlan) -> Result<Reclaimed>`](../crates/tl-store/src/lib.rs#L98)
- [`fn Store::evict(&self, execution: &str, port: &str, epoch: u64) -> Result<()>`](../crates/tl-store/src/availability.rs#L99)
- [`async fn Store::sweep(&self, owner: &mut (impl ObjectDeleter + Send)) -> Result<u64>`](../crates/tl-store/src/availability.rs#L112)
- [`async fn Store::recover_uploads(&self, after: &str) -> Result<Option<String>>`](../crates/tl-store/src/availability.rs#L138)
- [`async fn Store::blobs(&self, values: &[Bytes]) -> Result<Vec<Blob>>`](../crates/tl-store/src/blobs.rs#L25)
- [`async fn Store::read_blob(&self, blob: &Blob) -> Result<Bytes>`](../crates/tl-store/src/blobs.rs#L80)
- [`async fn Store::blob_range(&self, blob: &Blob, range: std::ops::Range<u64>) -> Result<Bytes>`](../crates/tl-store/src/blobs.rs#L94)
- [`fn PlanningBase::snapshot(&self) -> BaseSnapshot<'_>`](../crates/tl-store/src/catalog.rs#L58)
- [`fn Scoped::store(&self) -> &StoreId`](../crates/tl-store/src/catalog.rs#L76) *trait*
- [`fn Catalog::base(&self, caller: &Caller, branch: &str, from: Option<&str>, retry: Option<&RunId>, selected: &Set<NodeId>) -> impl Future<Output = Result<PlanningBase>> + Send`](../crates/tl-store/src/catalog.rs#L85) *trait*
- [`fn Catalog::load_selected(&self, base: &mut PlanningBase, ids: &Set<NodeId>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-store/src/catalog.rs#L94) *trait*
- [`fn Catalog::probe(&self, base: &PlanningBase, spec: &ProbeSpec) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send`](../crates/tl-store/src/catalog.rs#L101) *trait*
- [`fn Store::row_ids(&self, root: &str, block: u64) -> Result<Vec<u64>>`](../crates/tl-store/src/data/edits.rs#L38)
- [`async fn Store::replace_column(&self, root: &TableRoot, block: u64, column: usize, positions: &[u64], values: &ArrayRef) -> Result<TableRoot>`](../crates/tl-store/src/data/edits.rs#L93)
- [`async fn Store::ingest(&self, id: &LineageId, schema: &Schema, batch: &RecordBatch) -> Result<TableRoot>`](../crates/tl-store/src/data/mod.rs#L185)
- [`async fn Store::aligned(&self, parent: &TableRoot, schema: &Schema, batch: &RecordBatch) -> Result<TableRoot>`](../crates/tl-store/src/data/mod.rs#L188)
- [`async fn Store::compact(&self, root: &str, index: u64) -> Result<()>`](../crates/tl-store/src/data/reader.rs#L95)
- [`fn Store::dense_writer(&self, run: &str, destination: &Destination, schema: Schema, rows: u64) -> Result<DenseWriter<'_, S>>`](../crates/tl-store/src/data/writer.rs#L41)
- [`fn Store::put_source(&self, head: &Head, id: &NodeId, root: &TableRoot) -> Result<CommitId>`](../crates/tl-store/src/history/mod.rs#L111)
- [`fn Store::snapshot(&self, reference: &str) -> Result<CommitManifest>`](../crates/tl-store/src/history/mod.rs#L177)
- [`fn Store::seal(&self, node: &OpNode, dependencies: &str, ports: Map<PortId, TableRoot>, scopes: u64) -> Result<Completion>`](../crates/tl-store/src/history/proofs.rs#L112)
- [`fn Store::begin_run(&self, head: &Head, git: &GitRun, seed: Option<CommitId>) -> Result<()>`](../crates/tl-store/src/history/publication.rs#L40)
- [`fn Store::checkpoint(&self, run_id: &str, progress: &Recovery) -> Result<()>`](../crates/tl-store/src/history/publication.rs#L73)
- [`fn Store::recover_local_runs(&self) -> Result<u64>`](../crates/tl-store/src/history/publication.rs#L262)
- [`fn ReadSnapshot::base(&self) -> &PlanningBase`](../crates/tl-store/src/history/reads.rs#L19)
- [`fn Store::read_branch(&self, branch: &str) -> Result<ReadSnapshot>`](../crates/tl-store/src/history/reads.rs#L25)
- [`fn Store::read_tables(&self, snapshot: &ReadSnapshot, selected: &Set<NodeId>) -> Result<Map<(NodeId, String), ResolvedTable>>`](../crates/tl-store/src/history/reads.rs#L52)
- [`fn Store::create(directory: impl AsRef<Path>, objects: S) -> Result<Self>`](../crates/tl-store/src/owner.rs#L40)
- [`fn Store::open(directory: impl AsRef<Path>, objects: S) -> Result<Self>`](../crates/tl-store/src/owner.rs#L45)
- [`fn Store::stats(&self) -> DatabaseStats`](../crates/tl-store/src/owner.rs#L64)
- [`fn Store::head(&self, branch: &str) -> Result<Head>`](../crates/tl-store/src/owner.rs#L67)
- [`fn Store::traffic(&self) -> tl_storage::Traffic`](../crates/tl-store/src/owner.rs#L117)
- [`fn Store::revoke(&mut self) -> Result<()>`](../crates/tl-store/src/owner.rs#L123)
- [`fn Store::index_changes(&self, units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>) -> Result<WorkIndex>`](../crates/tl-store/src/selections.rs#L57)
- [`fn Store::changes(&self, index: &WorkIndex, start: u64, limit: usize) -> Result<Vec<ChangedUnit>>`](../crates/tl-store/src/selections.rs#L60)
- [`fn Store::positions(&self, index: &WorkIndex, unit: u64, page: u64) -> Result<Vec<u64>>`](../crates/tl-store/src/selections.rs#L77)

## tl-work
Logical units, stage descriptions and receipts. Data only. No storage or worker handles. [Source](../crates/tl-work/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`BucketKey`](../crates/tl-work/src/lib.rs#L9) · [`UnitKey`](../crates/tl-work/src/lib.rs#L12) · [`ChunkVersion`](../crates/tl-work/src/lib.rs#L19) · [`RefreshOverlay`](../crates/tl-work/src/lib.rs#L30) · [`CheckpointRef`](../crates/tl-work/src/lib.rs#L36) · [`Cursor`](../crates/tl-work/src/lib.rs#L51) · [`WorkKind`](../crates/tl-work/src/lib.rs#L59) · [`WorkVolume`](../crates/tl-work/src/lib.rs#L73) · [`MaskSpec`](../crates/tl-work/src/lib.rs#L78) · [`SliceAction`](../crates/tl-work/src/lib.rs#L90) · [`RowFilter`](../crates/tl-work/src/lib.rs#L96) · [`StageWork`](../crates/tl-work/src/lib.rs#L107) · [`TelemetrySnapshot`](../crates/tl-work/src/lib.rs#L119) · [`UnitReceipt`](../crates/tl-work/src/lib.rs#L136) · [`PortReceipt`](../crates/tl-work/src/lib.rs#L148) · [`Coverage`](../crates/tl-work/src/lib.rs#L160) · [`ChangedUnit`](../crates/tl-work/src/lib.rs#L173) · [`WorkIndex`](../crates/tl-work/src/lib.rs#L183) · [`Scan`](../crates/tl-work/src/lib.rs#L190) · [`Destination`](../crates/tl-work/src/lib.rs#L197) · [`UnitPage`](../crates/tl-work/src/lib.rs#L205)

- [`fn TelemetrySnapshot::break_even_days(&self, storage_usd_per_gb_day: f64) -> f64`](../crates/tl-work/src/lib.rs#L126)
- [`fn WorkIndex::valid(&self) -> bool`](../crates/tl-work/src/proof.rs#L8)
- [`fn Coverage::sealed(&self) -> bool`](../crates/tl-work/src/proof.rs#L21)
- [`fn Coverage::matches(&self, op: &OpNode, mut rows: impl Iterator<Item = u64>) -> bool`](../crates/tl-work/src/proof.rs#L25)
- [`fn UnitReceipt::matches(&self, op: &OpNode, attempt: u64) -> bool`](../crates/tl-work/src/proof.rs#L55)
- [`fn CheckpointRef::matches(&self, op: &OpNode, attempt: u64) -> bool`](../crates/tl-work/src/proof.rs#L79)
- [`fn CheckpointRef::advances(&self, old: &Self) -> bool`](../crates/tl-work/src/proof.rs#L92)
