# Tensorlane library API

Regenerate with `uv run scripts/api.py`. The [generator](../scripts/api.py) reads manifests and Rust syntax trees. It indexes library root declarations, re-exports, their methods and functions of public source modules. Links open the source. Short names omit `tl-`. See also the [launcher](../crates/tl/src/main.rs) and the public [work cursor](../crates/tl-coord/src/ranges.rs).

## Operation paths

The [local host](architecture.md#assembly) serves preview, local runs, observation, history, SDK edits, SQL and health. The rows from **Assembly preview** onward describe library contracts exercised with supplied components. The [command guide](cli.md#commands) lists which operations the binary exposes.

| Operation | Calls and data flow | Ownership |
| --- | --- | --- |
| Initialize | [`cli.repository_tool`](../crates/tl-cli/src/lib.rs#L31) → [`repo.init`](../crates/tl-repo/src/init.rs#L65) | Write missing starter files and effective ignore rules. |
| Local host | [`net.HostSocket::new`](../crates/tl-net/src/local.rs#L16) → [`server.serve_local`](../crates/tl-server/src/local.rs#L187) → [`storage.Local::open`](../crates/tl-storage/src/local/mod.rs#L61) → [`store.Store::open`](../crates/tl-store/src/owner.rs#L58) → [`coord.Project::new`](../crates/tl-coord/src/project.rs#L89) | For a new catalog use Store::create. Recover before accepting connections. |
| Authorize | [`server.Registry::authorize`](../crates/tl-server/src/lib.rs#L30) | Borrow the selected project and bind a trusted Caller. |
| Preview | [`cli.local_plan`](../crates/tl-cli/src/client/plan.rs#L69) → [`repo.GitRepository::proposal`](../crates/tl-repo/src/preview.rs#L71) → [`cli.Session::plan`](../crates/tl-cli/src/session.rs#L167) → [`coord.Project::plan`](../crates/tl-coord/src/project/preview.rs#L19) | One session request. Return api::PlanSummary after preparation. |
| Compile | [`repo.GitRepository::at_preview`](../crates/tl-repo/src/preview.rs#L96) → [`lang.project_manifest`](../crates/tl-lang/src/lib.rs#L153) → [`repo.GitRepository::mount_preview`](../crates/tl-repo/src/preview.rs#L103) → [`lang.Frontend::compile_proposal`](../crates/tl-lang/src/lib.rs#L51) | Check pins and compile the immutable source with the schema validator. |
| SQL typing | [`lang.SqlLogicalValidator::validate`](../crates/tl-lang/src/lib.rs#L15) → [`sql.validate_view`](../crates/tl-sql/src/lib.rs#L95) | Only normalized SQL and input schemas reach the validator. |
| Select | [`plan.PlanRequest::bind`](../crates/tl-plan/src/lib.rs#L186) → [`plan.PlanRequest::base_nodes`](../crates/tl-plan/src/lib.rs#L156) → [`store.Catalog::base`](../crates/tl-store/src/catalog.rs#L136) | Historical comparisons read the seed header before binding, then load selected nodes. |
| Versioned inputs | [`plan.PlanRequest::selected_versions`](../crates/tl-plan/src/lib.rs#L122) → [`plan.PlanRequest::bind_versions`](../crates/tl-plan/src/lib.rs#L223) → [`plan.PlanRequest::bind`](../crates/tl-plan/src/lib.rs#L186) | Resolve selected ports in their own revisions before loading their canonical IDs. |
| Prepare | [`plan.PlanRequest::additional_nodes`](../crates/tl-plan/src/lib.rs#L168) → [`store.Catalog::load_selected`](../crates/tl-store/src/catalog.rs#L145) → [`plan.derive_keys`](../crates/tl-plan/src/lib.rs#L287) → [`store.Catalog::probe`](../crates/tl-store/src/catalog.rs#L152) → [`plan.finalize_plan`](../crates/tl-plan/src/lib.rs#L305) | [Owner preparation](../crates/tl-coord/src/owner.rs) loads additional nodes only when necessary and issues one probe. |
| Operation policy | [`store.Store::set_operation_policies`](../crates/tl-store/src/owner.rs#L99) → [`catalog.Pricing::policy`](../crates/tl-catalog/src/lib.rs#L229) → [`plan.finalize_plan`](../crates/tl-plan/src/lib.rs#L305) | Install site choices under an exclusive fence. Plan only against the matching executable and runtime. |
| Rust selection | [`job.RustSource::calls`](../crates/tl-job/src/build.rs#L20) → [`job.RustSource::key`](../crates/tl-job/src/build.rs#L33) | Collect the assigned Rust symbols, including direct loop steps, and key each build. |
| SQL | [`cli.local_sql`](../crates/tl-cli/src/client.rs#L121) → [`cli.Session::sql`](../crates/tl-cli/src/session.rs#L197) → [`coord.Project::sql`](../crates/tl-coord/src/project.rs#L156) → [`store.Store::read_branch`](../crates/tl-store/src/history/reads.rs#L51) → [`sql.PreparedQuery::parse`](../crates/tl-sql/src/selection.rs#L17) → [`store.Store::query_access`](../crates/tl-store/src/history/reads.rs#L216) → [`coord.authorize_query`](../crates/tl-coord/src/project.rs#L64) → [`node.query_worker`](../crates/tl-node/src/query.rs#L11) → [`sql.InputSchema::with_extensions`](../crates/tl-sql/src/aligned.rs#L25) → [`sql.DataFusion::query_prepared`](../crates/tl-sql/src/engine.rs#L145) → [`store.ArtifactReader::scan`](../crates/tl-store/src/lib.rs#L21) | Keep the snapshot protected while streaming Arrow results. |
| Historical names | [`plan.restore_versions`](../crates/tl-plan/src/archives.rs#L12) → [`plan.resolve_historical`](../crates/tl-plan/src/lib.rs#L320) | Recover archived producers before applying the stored KEEP map. |
| Health | [`cli.Session::watch`](../crates/tl-cli/src/session.rs#L229) → [`coord.Project::health`](../crates/tl-coord/src/project.rs#L127) | Library subscription to the current project state. |
| Local run | [`cli.local_run`](../crates/tl-cli/src/client/plan.rs#L144) → [`cli.Session::run`](../crates/tl-cli/src/session.rs#L104) → [`coord.Project::run`](../crates/tl-coord/src/project/run/admit.rs#L41) → [`repo.GitRepository::capture_assigned`](../crates/tl-repo/src/history.rs#L207) → [`store.Store::admit_run`](../crates/tl-store/src/history/retry.rs#L97) | Check the expected plan hash before capture. The owner keeps the executable plan. |
| Retry | [`cli.Session::retry`](../crates/tl-cli/src/session.rs#L108) → [`coord.Project::retry`](../crates/tl-coord/src/project/run/admit.rs#L47) → [`store.Store::failed_run`](../crates/tl-store/src/history/retry.rs#L45) → [`repo.GitRepository::run`](../crates/tl-repo/src/history.rs#L170) | Reopen the failed ref and check the archived selection before linked admission. |
| Full hit | [`store.Store::publish_cached`](../crates/tl-store/src/history/publication.rs#L143) | Record admission and the verified publication together after Git capture. |
| Observe | [`cli.Session::observe`](../crates/tl-cli/src/session.rs#L134) → [`coord.Project::observe`](../crates/tl-coord/src/project/observation.rs#L68) → [`store.Store::latest_run`](../crates/tl-store/src/history/observation.rs#L44) → [`store.Store::run_outcome`](../crates/tl-store/src/history/observation.rs#L52) | Select the run once. Stream coalesced updates or reopen its terminal outcome. |
| Cancel | [`cli.Session::cancel_run`](../crates/tl-cli/src/session.rs#L123) → [`coord.Project::cancel`](../crates/tl-coord/src/project/observation.rs#L86) | Request cancellation before the owner starts publication. |
| Log | [`cli.Session::log`](../crates/tl-cli/src/session/history.rs#L32) → [`coord.Project::log`](../crates/tl-coord/src/project/observation.rs#L98) → [`store.Store::history_page`](../crates/tl-store/src/history/observation.rs#L69) | Walk immutable parents from a single branch head in bounded pages. |
| Assignment | [`store.Store::grant_job`](../crates/tl-store/src/data/assignment.rs#L110) → [`node.launch`](../crates/tl-node/src/assigned.rs#L221) → [`exec.Driver::execute`](../crates/tl-exec/src/lib.rs#L265) → [`store.JobAccess::coverage`](../crates/tl-store/src/data/assignment.rs#L278) → [`exec.Task::complete`](../crates/tl-exec/src/driver.rs#L15) → [`store.Store::seal_job`](../crates/tl-store/src/history/seal.rs#L32) | The owner consumes the grant and checks coverage before accepting another unit or completing the stage. |
| Live input | [`plan.ExecutionPlan::stream_stage`](../crates/tl-plan/src/planning/propagation.rs#L85) → [`store.JobAccess::subscribe`](../crates/tl-store/src/data/assignment/peer.rs#L71) → [`exec.Invocation::take_cursors`](../crates/tl-exec/src/invocation.rs#L137) → [`exec.Cursors::pull`](../crates/tl-exec/src/cursors.rs#L51) → [`store.JobGrant::bind_parents`](../crates/tl-store/src/data/assignment/peer.rs#L238) | Project a page on demand. Accept the provisional child after every producer is verified. |
| Refresh selection | [`store.AssignedStreams::selection_input`](../crates/tl-store/src/lib.rs#L66) → [`store.AssignedStreams::select`](../crates/tl-store/src/lib.rs#L73) | Stream ordered predicate decisions over the pinned view. Bind selected positions across live blocks. |
| State | [`store.AssignedStreams::actor_state`](../crates/tl-store/src/lib.rs#L79) → [`store.AssignedStreams::actor_states`](../crates/tl-store/src/lib.rs#L85) → [`store.JobAccess::coverage`](../crates/tl-store/src/data/assignment.rs#L278) | Restore the prior call's state and bind the next journal to output coverage. |
| Actor service | [`coord.Project::start_actor`](../crates/tl-coord/src/project/service.rs#L59) → [`store.Store::grant_actor`](../crates/tl-store/src/actor/service.rs#L148) → [`node.start_actor`](../crates/tl-node/src/process/service.rs#L91) → [`store.ActorJournal::resume`](../crates/tl-store/src/actor/service.rs#L16) → [`store.ActorJournal::lookup`](../crates/tl-store/src/actor/service.rs#L23) → [`store.ActorJournal::seal`](../crates/tl-store/src/actor/service.rs#L17) | Authorize the declaration, restore a sealed prefix and persist replies before delivery. |
| Feedback | [`store.AssignedStreams::loop_snapshot`](../crates/tl-store/src/lib.rs#L55) → [`store.JobAccess::capture_positions`](../crates/tl-store/src/data/assignment/read.rs#L6) → [`exec.Iteration::prepare`](../crates/tl-exec/src/feedback/step.rs#L143) → [`exec.Iteration::evaluate`](../crates/tl-exec/src/feedback/step.rs#L210) → [`exec.LoopDriver::resume`](../crates/tl-exec/src/lib.rs#L149) → [`exec.LoopDriver::run`](../crates/tl-exec/src/lib.rs#L161) → [`store.AssignedStreams::seal_iteration`](../crates/tl-store/src/lib.rs#L57) | Resolve immutable captures once. Evaluate Python, Rust and SQL from a seed or a verified checkpoint. Seal all feedback exports together. |
| Parent outputs | [`store.AssignedStreams::persist_outputs`](../crates/tl-store/src/lib.rs#L86) → [`store.JobAccess::coverage`](../crates/tl-store/src/data/assignment.rs#L278) → [`store.Store::seal_job`](../crates/tl-store/src/history/seal.rs#L32) | Persist all output legs, offsets and route order under one lease before owner acceptance. |
| Literal and relational jobs | [`exec.literal`](../crates/tl-exec/src/driver.rs#L70) → [`exec.relational`](../crates/tl-exec/src/relational.rs#L168) → [`sql.DataFusion::filtered`](../crates/tl-sql/src/engine.rs#L194) | Materialize an immutable literal or consume ordered inputs for SQL and Union. |
| Selected map | [`store.Store::changes`](../crates/tl-store/src/selections.rs#L120) → [`coord.ranges::WorkCursor::open`](../crates/tl-coord/src/ranges.rs#L67) → [`coord.ranges::WorkCursor::accept`](../crates/tl-coord/src/ranges.rs#L91) → [`store.AssignedStreams::input`](../crates/tl-store/src/lib.rs#L91) → [`exec.execute`](../crates/tl-exec/src/driver.rs#L95) → [`plan.ExecutionPlan::complete_stage`](../crates/tl-plan/src/lib.rs#L104) | Expand a protected range, project its input positions and propagate verified output changes. |
| SDK edit | [`cli.local_edit`](../crates/tl-cli/src/client/edit.rs#L7) → [`coord.Project::edit`](../crates/tl-coord/src/project/edit.rs#L34) → [`store.Editable::stage_edit`](../crates/tl-store/src/lib.rs#L141) → [`repo.GitRepository::capture_edit`](../crates/tl-repo/src/edit.rs#L37) → [`store.Editable::publish_edit`](../crates/tl-store/src/lib.rs#L148) | Bind a declared editable table and conditionally publish the staged root. |
| Assembly preview | [`coord.Coordinator::new`](../crates/tl-coord/src/lib.rs#L84) → [`coord.Coordinator::plan`](../crates/tl-coord/src/lib.rs#L115) | Library fixtures supply a bound request and providers. |
| Run | [`coord.Coordinator::start_run`](../crates/tl-coord/src/lib.rs#L122) → [`coord.Scheduler::start`](../crates/tl-coord/src/lib.rs#L320) | Start from a captured GitRun. A stale plan hash fails before admission. |
| Node startup | [`node.bind`](../crates/tl-node/src/lib.rs#L86) → [`node.ComputeHost::bind`](../crates/tl-node/src/lib.rs#L79) → [`job.WorkerEvents::heartbeat`](../crates/tl-job/src/lib.rs#L362) | Install feedback before advertising capacity. |
| Dispatch | [`coord.StartedRun::dispatch`](../crates/tl-coord/src/lib.rs#L143) → [`job.Dispatch::assign`](../crates/tl-job/src/lib.rs#L356) | Validate the lease and revision. Admission and completion are separate events. |
| Worker | [`node.execute_compute`](../crates/tl-node/src/lib.rs#L97) → [`node.WorkerProfile::from_compute`](../crates/tl-node/src/lib.rs#L41) → [`node.WorkerPool::acquire`](../crates/tl-node/src/lib.rs#L65) → [`exec.Driver::execute`](../crates/tl-exec/src/lib.rs#L265) | Validate before acquiring a session. The driver receives a borrowed Task. |
| Execution contract | [`exec.Machine::start`](../crates/tl-exec/src/lib.rs#L87) → [`exec.Machine::step`](../crates/tl-exec/src/lib.rs#L88) | A borrowed Task and successive input events yield actions. A driver supplies I/O. |
| Progress contract | [`coord.ActiveJob::accept`](../crates/tl-coord/src/lib.rs#L181) → [`coord.RunJournal::record`](../crates/tl-coord/src/lib.rs#L50) | Only validated events can enter the journal. |
| Publication contract | [`coord.Scheduler::transition`](../crates/tl-coord/src/lib.rs#L323) → [`store.PublicationStore::publish`](../crates/tl-store/src/lib.rs#L103) | A publish decision carries run results. The owner must build the manifest and fence the write. |
| GC preview | [`coord.Coordinator::collect`](../crates/tl-coord/src/lib.rs#L94) → [`store.Maintenance::inventory`](../crates/tl-store/src/lib.rs#L127) → [`gc.RetentionPolicy::plan_gc`](../crates/tl-gc/src/lib.rs#L32) | Preview ends with a logical plan. |
| GC apply | [`store.apply_gc`](../crates/tl-store/src/lib.rs#L173) → [`store.Maintenance::exclusive`](../crates/tl-store/src/lib.rs#L128) → [`store.Reclaimer::tombstone`](../crates/tl-store/src/lib.rs#L114) → [`store.Reclaimer::delete`](../crates/tl-store/src/lib.rs#L120) | Fence on the inventory epoch. Only a committed tombstone permits deletion. |

## Crate dependencies

Each arrow points from a library to a direct workspace dependency. The map includes optional imports and excludes development dependencies. The [client](../crates/tl-cli/Cargo.toml) has no owner or node dependency. The [Python worker](runtime.md#native-python-worker) loads `tl-python` at runtime, so it appears as a standalone node. Generated Rust leaves link `rs-worker`, whose only workspace import is the field conversion derive macro.

```mermaid
flowchart LR
    rs-worker --> rs-worker-derive
    tl-api --> tl-core & tl-run
    tl-catalog --> tl-core & tl-graph & tl-run & tl-work
    tl-cli --> tl-api & tl-core & tl-lang & tl-net & tl-repo & tl-run & tl-source & tl-sql
    tl-coord --> tl-api & tl-catalog & tl-core & tl-graph & tl-job & tl-lang & tl-plan & tl-repo & tl-run & tl-sql & tl-store & tl-work
    tl-exec --> tl-core & tl-graph & tl-run & tl-work
    tl-gc --> tl-core & tl-run
    tl-graph --> tl-core
    tl-job --> tl-core & tl-graph & tl-run & tl-work
    tl-lang --> tl-core & tl-graph & tl-source
    tl-net --> tl-core
    tl-node --> tl-core & tl-exec & tl-graph & tl-job & tl-net & tl-repo & tl-run & tl-source & tl-sql & tl-store & tl-work
    tl-plan --> tl-catalog & tl-core & tl-graph & tl-run & tl-work
    tl-python
    tl-repo --> tl-core & tl-run & tl-source
    tl-run --> tl-core
    tl-server --> tl-api & tl-coord & tl-core & tl-job & tl-net & tl-run & tl-storage & tl-store
    tl-source --> tl-core
    tl-sql --> tl-api & tl-core & tl-graph & tl-run & tl-work
    tl-storage --> tl-core
    tl-store --> tl-catalog & tl-core & tl-graph & tl-run & tl-storage & tl-work
    tl-work --> tl-core & tl-graph & tl-run
```

| Library | Imports | Imported by |
| --- | --- | --- |
| [rs-worker](#rs-worker) | [rs-worker-derive](#rs-worker-derive) | — |
| [rs-worker-derive](#rs-worker-derive) | — | [rs-worker](#rs-worker) |
| [tl-api](#tl-api) | [core](#tl-core), [run](#tl-run) | [cli](#tl-cli), [coord](#tl-coord), [server](#tl-server), [sql](#tl-sql) |
| [tl-catalog](#tl-catalog) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [coord](#tl-coord), [plan](#tl-plan), [store](#tl-store) |
| [tl-cli](#tl-cli) | [api](#tl-api), [core](#tl-core), [lang](#tl-lang), [net](#tl-net), [repo](#tl-repo), [run](#tl-run), [source](#tl-source), [sql](#tl-sql) | — |
| [tl-coord](#tl-coord) | [api](#tl-api), [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [plan](#tl-plan), [repo](#tl-repo), [run](#tl-run), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) | [server](#tl-server) |
| [tl-core](#tl-core) | — | [api](#tl-api), [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [gc](#tl-gc), [graph](#tl-graph), [job](#tl-job), [lang](#tl-lang), [net](#tl-net), [node](#tl-node), [plan](#tl-plan), [repo](#tl-repo), [run](#tl-run), [server](#tl-server), [source](#tl-source), [sql](#tl-sql), [storage](#tl-storage), [store](#tl-store), [work](#tl-work) |
| [tl-exec](#tl-exec) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [node](#tl-node) |
| [tl-gc](#tl-gc) | [core](#tl-core), [run](#tl-run) | — |
| [tl-graph](#tl-graph) | [core](#tl-core) | [catalog](#tl-catalog), [coord](#tl-coord), [exec](#tl-exec), [job](#tl-job), [lang](#tl-lang), [node](#tl-node), [plan](#tl-plan), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) |
| [tl-job](#tl-job) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [coord](#tl-coord), [node](#tl-node), [server](#tl-server) |
| [tl-lang](#tl-lang) | [core](#tl-core), [graph](#tl-graph), [source](#tl-source) | [cli](#tl-cli), [coord](#tl-coord) |
| [tl-net](#tl-net) | [core](#tl-core) | [cli](#tl-cli), [node](#tl-node), [server](#tl-server) |
| [tl-node](#tl-node) | [core](#tl-core), [exec](#tl-exec), [graph](#tl-graph), [job](#tl-job), [net](#tl-net), [repo](#tl-repo), [run](#tl-run), [source](#tl-source), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) | — |
| [tl-plan](#tl-plan) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [coord](#tl-coord) |
| [tl-python](#tl-python) | — | — |
| [tl-repo](#tl-repo) | [core](#tl-core), [run](#tl-run), [source](#tl-source) | [cli](#tl-cli), [coord](#tl-coord), [node](#tl-node) |
| [tl-run](#tl-run) | [core](#tl-core) | [api](#tl-api), [catalog](#tl-catalog), [cli](#tl-cli), [coord](#tl-coord), [exec](#tl-exec), [gc](#tl-gc), [job](#tl-job), [node](#tl-node), [plan](#tl-plan), [repo](#tl-repo), [server](#tl-server), [sql](#tl-sql), [store](#tl-store), [work](#tl-work) |
| [tl-server](#tl-server) | [api](#tl-api), [coord](#tl-coord), [core](#tl-core), [job](#tl-job), [net](#tl-net), [run](#tl-run), [storage](#tl-storage), [store](#tl-store) | — |
| [tl-source](#tl-source) | [core](#tl-core) | [cli](#tl-cli), [lang](#tl-lang), [node](#tl-node), [repo](#tl-repo) |
| [tl-sql](#tl-sql) | [api](#tl-api), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [work](#tl-work) | [cli](#tl-cli), [coord](#tl-coord), [node](#tl-node) |
| [tl-storage](#tl-storage) | [core](#tl-core) | [server](#tl-server), [store](#tl-store) |
| [tl-store](#tl-store) | [catalog](#tl-catalog), [core](#tl-core), [graph](#tl-graph), [run](#tl-run), [storage](#tl-storage), [work](#tl-work) | [coord](#tl-coord), [node](#tl-node), [server](#tl-server) |
| [tl-work](#tl-work) | [core](#tl-core), [graph](#tl-graph), [run](#tl-run) | [catalog](#tl-catalog), [coord](#tl-coord), [exec](#tl-exec), [job](#tl-job), [node](#tl-node), [plan](#tl-plan), [sql](#tl-sql), [store](#tl-store) |

## rs-worker
Field conversion and value types for generated Rust operator records. [Source](../crates/rs-worker/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Timestamp`](../crates/rs-worker/src/lib.rs#L23) · [`Tensor`](../crates/rs-worker/src/lib.rs#L27) · [`Record`](../crates/rs-worker/src/lib.rs#L66) · [`Blob`](../crates/rs-worker/src/lib.rs#L75)

**Re-exports** [`f16`](../crates/rs-worker/src/lib.rs#L5) · [`Record`](../crates/rs-worker/src/lib.rs#L6) · [`Input`](../crates/rs-worker/src/lib.rs#L17) · [`Call`](../crates/rs-worker/src/lib.rs#L19) · [`Columns`](../crates/rs-worker/src/lib.rs#L19) · [`Value`](../crates/rs-worker/src/lib.rs#L19) · [`serve`](../crates/rs-worker/src/lib.rs#L19)

- [`fn Tensor::new(shape: Vec<usize>, values: Vec<T>) -> Result<Self, &'static str>`](../crates/rs-worker/src/lib.rs#L33)
- [`fn Tensor::shape(&self) -> &[usize]`](../crates/rs-worker/src/lib.rs#L42)
- [`fn Tensor::values(&self) -> &[T]`](../crates/rs-worker/src/lib.rs#L46)
- [`fn Tensor::into_values(self) -> Vec<T>`](../crates/rs-worker/src/lib.rs#L50)
- [`fn Record::into_fields(self) -> Self::Fields`](../crates/rs-worker/src/lib.rs#L69) *trait*
- [`fn Record::from_fields(fields: Self::Fields) -> Self`](../crates/rs-worker/src/lib.rs#L70) *trait*
- [`fn Blob::len(&self) -> u64`](../crates/rs-worker/src/lib.rs#L90)
- [`fn Blob::is_empty(&self) -> bool`](../crates/rs-worker/src/lib.rs#L94)
- [`fn Blob::read_range(&self, range: Range<u64>) -> io::Result<Bytes>`](../crates/rs-worker/src/lib.rs#L98)
- [`fn Input::get<T: Value>(&self, column: usize, row: usize) -> Result<T>`](../crates/rs-worker/src/input.rs#L78)
- [`fn Input::list<T: Value>(&self, rows: Range<usize>) -> Result<Vec<T>>`](../crates/rs-worker/src/input.rs#L87)
- [`fn Input::gather<T>(&self, rows: Range<usize>, mut read: impl FnMut(&Self, usize) -> Result<T>) -> Result<Vec<T>>`](../crates/rs-worker/src/input.rs#L95)
- [`fn Input::iter<T, F: FnMut(&Self, usize) -> Result<T>>(&self, rows: Range<usize>, mut read: F) -> impl Iterator<Item = T> + use<T, F>`](../crates/rs-worker/src/input.rs#L117)
- [`fn Value::read(array: &dyn Array, i: usize) -> Result<Self>`](../crates/rs-worker/src/process.rs#L16) *trait*
- [`fn Value::array(rows: Vec<Self>) -> ArrayRef`](../crates/rs-worker/src/process.rs#L17) *trait*
- [`fn Value::bytes(&self) -> usize`](../crates/rs-worker/src/process.rs#L18) *trait*
- [`fn Columns::column<T: Value>(&mut self, name: &str, values: Vec<T>)`](../crates/rs-worker/src/process.rs#L102)
- [`fn Call::input(&self, position: usize, name: &str, fields: &[&str]) -> Result<Input>`](../crates/rs-worker/src/process.rs#L110)
- [`fn Call::scalar<T>(&mut self, mut row: impl FnMut(Range<usize>) -> Result<T>, bytes: impl Fn(&T) -> usize, pack: impl Fn(&mut [Columns], Vec<T>)) -> Result<()>`](../crates/rs-worker/src/process.rs#L122)
- [`fn Call::sequence<T, I: IntoIterator<Item = T>>(&mut self, mut call: impl FnMut(Range<usize>) -> Result<I>, bytes: impl Fn(&T) -> usize, pack: impl Fn(&mut [Columns], Vec<T>)) -> Result<()>`](../crates/rs-worker/src/process.rs#L138)
- [`fn Call::independent(&mut self, mut call: impl FnMut(&mut Self, Range<usize>) -> Result<()>) -> Result<()>`](../crates/rs-worker/src/process.rs#L158)
- [`fn Call::leg<T>(&mut self, index: usize, port: usize, values: impl Iterator<Item = T>, size: impl Fn(&T) -> usize, pack: impl Fn(&mut [Columns], Vec<T>)) -> Result<()>`](../crates/rs-worker/src/process.rs#L165)
- [`fn serve(entry: &str, invoke: impl Fn(&str, &mut Call<'_>) -> Result<()>) -> Result<()>`](../crates/rs-worker/src/process.rs#L285)

## rs-worker-derive
Derive ordered field conversion for generated Rust records. [Source](../crates/rs-worker-derive/src/lib.rs) · [Map](#crate-dependencies)

- [`fn derive_record(input: TokenStream) -> TokenStream`](../crates/rs-worker-derive/src/lib.rs#L7)

## tl-api
Typed arguments and responses shared by clients and project handlers. [Source](../crates/tl-api/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Scalar`](../crates/tl-api/src/lib.rs#L8) · [`Parameters`](../crates/tl-api/src/lib.rs#L18) · [`Query`](../crates/tl-api/src/lib.rs#L25) · [`Target`](../crates/tl-api/src/lib.rs#L32) · [`Selection`](../crates/tl-api/src/lib.rs#L39) · [`Plan`](../crates/tl-api/src/lib.rs#L50) · [`PlanSummary`](../crates/tl-api/src/lib.rs#L62) · [`PlanNode`](../crates/tl-api/src/lib.rs#L79) · [`PlanStage`](../crates/tl-api/src/lib.rs#L91) · [`Volume`](../crates/tl-api/src/lib.rs#L99) · [`SESSION_STREAMS`](../crates/tl-api/src/lib.rs#L106) · [`FRAME_BYTES`](../crates/tl-api/src/lib.rs#L107) · [`WINDOW_FRAMES`](../crates/tl-api/src/lib.rs#L108) · [`PROTOCOL_VERSION`](../crates/tl-api/src/lib.rs#L109) · [`PLAN_FRAGMENT`](../crates/tl-api/src/lib.rs#L110) · [`PLAN_BYTES`](../crates/tl-api/src/lib.rs#L111) · [`EDIT_FRAGMENT`](../crates/tl-api/src/lib.rs#L114) · [`EDIT_END`](../crates/tl-api/src/lib.rs#L115) · [`EditAction`](../crates/tl-api/src/lib.rs#L118) · [`EditRequest`](../crates/tl-api/src/lib.rs#L126) · [`BranchHead`](../crates/tl-api/src/lib.rs#L139) · [`BranchChange`](../crates/tl-api/src/lib.rs#L147) · [`Request`](../crates/tl-api/src/lib.rs#L154) · [`Operation`](../crates/tl-api/src/lib.rs#L161) · [`Health`](../crates/tl-api/src/lib.rs#L201) · [`Resources`](../crates/tl-api/src/lib.rs#L210) · [`Reply`](../crates/tl-api/src/lib.rs#L223) · [`RunState`](../crates/tl-api/src/lib.rs#L241) · [`Status`](../crates/tl-api/src/lib.rs#L252) · [`Run`](../crates/tl-api/src/lib.rs#L263) · [`Retry`](../crates/tl-api/src/lib.rs#L272) · [`RunInfo`](../crates/tl-api/src/lib.rs#L282) · [`Observe`](../crates/tl-api/src/lib.rs#L308) · [`HistoryEntry`](../crates/tl-api/src/lib.rs#L316) · [`OpenActor`](../crates/tl-api/src/lib.rs#L339) · [`ActorPeer`](../crates/tl-api/src/lib.rs#L352)

**Re-exports** [`ColumnInfo`](../crates/tl-api/src/lib.rs#L334) · [`Inspection`](../crates/tl-api/src/lib.rs#L334) · [`PythonInputs`](../crates/tl-api/src/lib.rs#L334) · [`Snapshot`](../crates/tl-api/src/lib.rs#L334) · [`TableInfo`](../crates/tl-api/src/lib.rs#L334) · [`TraceRow`](../crates/tl-api/src/lib.rs#L334)

- [`fn RunState::terminal(&self) -> bool`](../crates/tl-api/src/lib.rs#L301)

## tl-catalog
Immutable, logical facts exchanged between the planner and store. [Source](../crates/tl-catalog/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ExternalSource`](../crates/tl-catalog/src/lib.rs#L16) · [`TableRoot`](../crates/tl-catalog/src/lib.rs#L26) · [`Completion`](../crates/tl-catalog/src/lib.rs#L38) · [`Changes`](../crates/tl-catalog/src/lib.rs#L52) · [`Recovery`](../crates/tl-catalog/src/lib.rs#L64) · [`Pinned`](../crates/tl-catalog/src/lib.rs#L74) · [`Observations`](../crates/tl-catalog/src/lib.rs#L84) · [`Origin`](../crates/tl-catalog/src/lib.rs#L92) · [`HistoricalInput`](../crates/tl-catalog/src/lib.rs#L101) · [`ProbeSpec`](../crates/tl-catalog/src/lib.rs#L111) · [`GroupProjection`](../crates/tl-catalog/src/lib.rs#L128) · [`ProbeResult`](../crates/tl-catalog/src/lib.rs#L131) · [`InputSnapshots`](../crates/tl-catalog/src/lib.rs#L159) · [`BaseSnapshot`](../crates/tl-catalog/src/lib.rs#L170) · [`RetentionPrice`](../crates/tl-catalog/src/lib.rs#L189) · [`OperationPolicy`](../crates/tl-catalog/src/lib.rs#L222) · [`Pricing`](../crates/tl-catalog/src/lib.rs#L236) · [`KeepMap`](../crates/tl-catalog/src/lib.rs#L243) · [`ResolvedTable`](../crates/tl-catalog/src/lib.rs#L247) · [`ResolvedGraph`](../crates/tl-catalog/src/lib.rs#L252) · [`ResolvedNode`](../crates/tl-catalog/src/lib.rs#L257) · [`NodePlanState`](../crates/tl-catalog/src/lib.rs#L272) · [`Reason`](../crates/tl-catalog/src/lib.rs#L281) · [`FailedAssignment`](../crates/tl-catalog/src/lib.rs#L339)

**Re-exports** [`ParentCoverage`](../crates/tl-catalog/src/lib.rs#L7) · [`Projection`](../crates/tl-catalog/src/lib.rs#L8)

- [`fn RetentionPrice::valid(&self) -> bool`](../crates/tl-catalog/src/lib.rs#L202)
- [`fn Pricing::policy(&self, node: &OpNode) -> Option<&OperationPolicy>`](../crates/tl-catalog/src/lib.rs#L229)
- [`fn TableRoot::valid(&self, width: usize) -> bool`](../crates/tl-catalog/src/lib.rs#L293)
- [`fn Completion::sealed(&self) -> bool`](../crates/tl-catalog/src/lib.rs#L305)
- [`fn Completion::matches(&self, op: &OpNode) -> bool`](../crates/tl-catalog/src/lib.rs#L314)
- [`fn ParentCoverage::of(node: &OpNode) -> Self`](../crates/tl-catalog/src/coverage.rs#L17)
- [`fn ParentCoverage::matches<'a, 'b>(&self, proof: &Completion, mut inputs: impl Iterator<Item = (&'a str, &'a InputRef)>, root: impl Fn(&NodeId, &str) -> Option<&'b TableRoot>) -> bool`](../crates/tl-catalog/src/coverage.rs#L36)
- [`fn TableRoot::inline(id: &NodeId, rows: u64) -> Self`](../crates/tl-catalog/src/inline.rs#L12)
- [`fn Projection::state(execution: &'a str) -> Self`](../crates/tl-catalog/src/projection.rs#L15)
- [`fn Projection::sealed(parent: &'a crate::ResolvedNode, slot: &str, port: &str) -> Option<Self>`](../crates/tl-catalog/src/projection.rs#L19)
- [`fn Projection::fields(node: &OpNode, source: &NodeId) -> Vec<usize>`](../crates/tl-catalog/src/projection.rs#L29)
- [`fn Projection::grouping(node: &OpNode) -> Option<(&NodeId, Vec<usize>)>`](../crates/tl-catalog/src/projection.rs#L43)
- [`fn Projection::slots(node: &OpNode) -> impl ExactSizeIterator<Item = (&str, &InputRef, bool)>`](../crates/tl-catalog/src/projection.rs#L64)
- [`fn Projection::fingerprint<'b>(id: &NodeId, slots: impl ExactSizeIterator<Item = (&'b str, &'b InputRef, bool)>, mut lookup: impl FnMut(&str, &NodeId, &str) -> Option<Projection<'a>>, observed: Option<&Observations>) -> Result<Hash>`](../crates/tl-catalog/src/projection.rs#L78)
- [`fn Observations::closed(node: &OpNode) -> Option<Self>`](../crates/tl-catalog/src/projection.rs#L134)

## tl-cli
Typed command inputs, repository tools, client sessions and presentation. [Source](../crates/tl-cli/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Format`](../crates/tl-cli/src/lib.rs#L19)

**Re-exports** [`Selection`](../crates/tl-cli/src/lib.rs#L17) · [`Target`](../crates/tl-cli/src/lib.rs#L17) · [`Command`](../crates/tl-cli/src/lib.rs#L27) · [`Invocation`](../crates/tl-cli/src/lib.rs#L27) · [`exit`](../crates/tl-cli/src/lib.rs#L27) · [`RunOptions`](../crates/tl-cli/src/lib.rs#L37) · [`local_edit`](../crates/tl-cli/src/lib.rs#L37) · [`local_plan`](../crates/tl-cli/src/lib.rs#L37) · [`local_run`](../crates/tl-cli/src/lib.rs#L37) · [`local_sql`](../crates/tl-cli/src/lib.rs#L37) · [`Session`](../crates/tl-cli/src/lib.rs#L38) · [`SqlRows`](../crates/tl-cli/src/lib.rs#L38) · [`Subscription`](../crates/tl-cli/src/lib.rs#L38)

- [`fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8>`](../crates/tl-cli/src/lib.rs#L8)
- [`fn repository_tool(command: Command, json: bool, locked: bool) -> Result<u8>`](../crates/tl-cli/src/lib.rs#L31)
- [`fn Invocation::parse() -> Self`](../crates/tl-cli/src/args.rs#L137)
- [`fn Invocation::execute(self) -> tl_core::Result<u8>`](../crates/tl-cli/src/args.rs#L141)
- [`fn exit(result: tl_core::Result<u8>, json: bool) -> ExitCode`](../crates/tl-cli/src/args.rs#L212)
- [`fn local_edit(store: Option<String>, branch: Option<String>, address: String, action: String, locked: bool) -> Result<u8>`](../crates/tl-cli/src/client/edit.rs#L7)
- [`fn local_plan(store: Option<String>, branch: Option<String>, args: (String, Vec<String>), from_ref: Option<String>, cache: Option<String>, locked: bool, json: bool) -> Result<u8>`](../crates/tl-cli/src/client/plan.rs#L69)
- [`fn local_run(args: (String, Vec<String>), options: RunOptions) -> Result<u8>`](../crates/tl-cli/src/client/plan.rs#L144)
- [`fn local_sql(store: Option<String>, branch: Option<String>, statement: String, params: Option<String>, format: Format) -> Result<u8>`](../crates/tl-cli/src/client.rs#L121)
- [`async fn Session::refs(&self, mut emit: impl FnMut(&tl_api::BranchHead) -> Result<()>) -> Result<()>`](../crates/tl-cli/src/session/history.rs#L7)
- [`async fn Session::change_branch(&self, branch: String, change: tl_api::BranchChange) -> Result<Option<tl_run::CommitId>>`](../crates/tl-cli/src/session/history.rs#L16)
- [`async fn Session::log(&self, branch: String, limit: u32, mut emit: impl FnMut(&tl_api::HistoryEntry) -> Result<()>) -> Result<()>`](../crates/tl-cli/src/session/history.rs#L32)
- [`async fn Session::connect(root: &Path, binary: Option<&Path>) -> Result<Self>`](../crates/tl-cli/src/session.rs#L33)
- [`async fn Session::run(&self, request: tl_api::Run) -> Result<tl_api::RunInfo>`](../crates/tl-cli/src/session.rs#L104)
- [`async fn Session::retry(&self, request: tl_api::Retry) -> Result<tl_api::RunInfo>`](../crates/tl-cli/src/session.rs#L108)
- [`async fn Session::cancel_run(&self, id: tl_run::RunId) -> Result<bool>`](../crates/tl-cli/src/session.rs#L123)
- [`async fn Session::observe(&self, branch: String, run: Option<tl_run::RunId>, mode: Observe, mut emit: impl FnMut(&tl_api::RunInfo) -> Result<()>) -> Result<tl_api::RunInfo>`](../crates/tl-cli/src/session.rs#L134)
- [`async fn Session::plan(&self, request: Plan) -> Result<PlanSummary>`](../crates/tl-cli/src/session.rs#L167)
- [`async fn Session::sql(&self, branch: String, query: Query) -> Result<SqlRows>`](../crates/tl-cli/src/session.rs#L197)
- [`async fn Session::resources(&self) -> Result<tl_api::Resources>`](../crates/tl-cli/src/session.rs#L205)
- [`async fn Session::health(&self) -> Result<Health>`](../crates/tl-cli/src/session.rs#L220)
- [`async fn Session::watch(&self) -> Result<Subscription>`](../crates/tl-cli/src/session.rs#L229)
- [`async fn Subscription::next(&mut self) -> Result<Option<Health>>`](../crates/tl-cli/src/session.rs#L344)
- [`async fn SqlRows::next(&mut self) -> Result<Option<RecordBatch>>`](../crates/tl-cli/src/session.rs#L357)

## tl-coord
One store owner for local and hosted projects. Previews and runs share preparation. Reads catalog metadata, checks provider scope and dispatches jobs. Scheduler decisions are pure. [Source](../crates/tl-coord/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`ActiveJob`](../crates/tl-coord/src/lib.rs#L31) · [`AcceptedEvent`](../crates/tl-coord/src/lib.rs#L40) · [`RunJournal`](../crates/tl-coord/src/lib.rs#L49) · [`Coordinator`](../crates/tl-coord/src/lib.rs#L55) · [`StartedRun`](../crates/tl-coord/src/lib.rs#L63) · [`PlanSummary`](../crates/tl-coord/src/lib.rs#L70) · [`RunRequest`](../crates/tl-coord/src/lib.rs#L78) · [`Subscription`](../crates/tl-coord/src/lib.rs#L186) · [`Runs`](../crates/tl-coord/src/lib.rs#L193) · [`Tables`](../crates/tl-coord/src/lib.rs#L206) · [`GcResult`](../crates/tl-coord/src/lib.rs#L218) · [`History`](../crates/tl-coord/src/lib.rs#L223) · [`Transfers`](../crates/tl-coord/src/lib.rs#L238) · [`StoreApi`](../crates/tl-coord/src/lib.rs#L266) · [`Placement`](../crates/tl-coord/src/lib.rs#L269) · [`RunScope`](../crates/tl-coord/src/lib.rs#L282) · [`RunResults`](../crates/tl-coord/src/lib.rs#L290) · [`Outcome`](../crates/tl-coord/src/lib.rs#L301) · [`Scheduler`](../crates/tl-coord/src/lib.rs#L315) · [`Fact`](../crates/tl-coord/src/lib.rs#L326) · [`Decision`](../crates/tl-coord/src/lib.rs#L349)

**Re-exports** [`BranchPages`](../crates/tl-coord/src/lib.rs#L25) · [`Build`](../crates/tl-coord/src/lib.rs#L25) · [`HistoryPages`](../crates/tl-coord/src/lib.rs#L25) · [`Launch`](../crates/tl-coord/src/lib.rs#L25) · [`Project`](../crates/tl-coord/src/lib.rs#L25) · [`QueryNode`](../crates/tl-coord/src/lib.rs#L25) · [`QueryResult`](../crates/tl-coord/src/lib.rs#L25) · [`StartActor`](../crates/tl-coord/src/lib.rs#L25) · [`authorize_query`](../crates/tl-coord/src/lib.rs#L25) · [`Provenance`](../crates/tl-coord/src/lib.rs#L28) · [`SourcePolicy`](../crates/tl-coord/src/lib.rs#L28)

- [`fn AcceptedEvent::event(&self) -> &JobEvent`](../crates/tl-coord/src/lib.rs#L43)
- [`fn RunJournal::record(&self, accepted: &[AcceptedEvent]) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L50) *trait*
- [`fn Coordinator::new(store: StoreId, catalog: C, workers: D) -> Self`](../crates/tl-coord/src/lib.rs#L84)
- [`fn Coordinator::store(&self) -> &StoreId`](../crates/tl-coord/src/lib.rs#L88)
- [`async fn Coordinator::collect(&self, caller: &Caller, provider: &StoreId, dry_run: bool, inventory: impl AsyncFnOnce() -> Result<LiveObjectGraph>, decide: impl FnOnce(&LiveObjectGraph) -> Result<GcPlan>, apply: impl AsyncFnOnce(GcPlan) -> Result<Reclaimed>) -> Result<GcResult>`](../crates/tl-coord/src/lib.rs#L94)
- [`async fn Coordinator::plan(&self, caller: &Caller, request: &PlanRequest) -> Result<PlanSummary>`](../crates/tl-coord/src/lib.rs#L115)
- [`async fn Coordinator::start_run<S: Scheduler>(&self, caller: &Caller, request: RunRequest, created_at_s: u64) -> Result<(StartedRun<S, D>, Vec<Decision>)>`](../crates/tl-coord/src/lib.rs#L122)
- [`fn StartedRun::scope(&self) -> &RunScope`](../crates/tl-coord/src/lib.rs#L138)
- [`async fn StartedRun::dispatch(&self, job: JobAssignment) -> Result<()>`](../crates/tl-coord/src/lib.rs#L143)
- [`async fn StartedRun::cancel(&self, lease: &Lease) -> Result<()>`](../crates/tl-coord/src/lib.rs#L148)
- [`fn RunScope::assign(&self, job: JobId, worker: WorkerId, generation: u64, resources: Capacity, task: JobTask) -> Result<JobAssignment>`](../crates/tl-coord/src/lib.rs#L155)
- [`fn RunScope::track(&self, assignment: JobAssignment) -> Result<ActiveJob>`](../crates/tl-coord/src/lib.rs#L168)
- [`fn ActiveJob::revoke(&mut self)`](../crates/tl-coord/src/lib.rs#L175)
- [`fn ActiveJob::accept(&mut self, live_epoch: u64, event: JobEvent) -> Result<AcceptedEvent>`](../crates/tl-coord/src/lib.rs#L181)
- [`fn Subscription::initial(&self) -> &Status`](../crates/tl-coord/src/lib.rs#L189) *trait*
- [`fn Subscription::next(&mut self) -> impl Future<Output = Result<Option<Status>>> + Send`](../crates/tl-coord/src/lib.rs#L190) *trait*
- [`fn Runs::plan(&self, caller: &Caller, request: &PlanRequest) -> impl Future<Output = Result<PlanSummary>> + Send`](../crates/tl-coord/src/lib.rs#L195) *trait*
- [`fn Runs::run(&self, caller: &Caller, request: RunRequest) -> impl Future<Output = Result<Self::Events>> + Send`](../crates/tl-coord/src/lib.rs#L201) *trait*
- [`fn Runs::observe(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<Self::Events>> + Send`](../crates/tl-coord/src/lib.rs#L202) *trait*
- [`fn Runs::cancel(&self, caller: &Caller, run: &RunId) -> impl Future<Output = Result<()>> + Send`](../crates/tl-coord/src/lib.rs#L203) *trait*
- [`fn Tables::sql(&self, caller: &Caller, query: Query) -> impl Future<Output = Result<Self::Stream>> + Send`](../crates/tl-coord/src/lib.rs#L208) *trait*
- [`fn Tables::edit(&self, caller: &Caller, head: Head, table: TargetPort, change: Edit<RecordBatch>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-coord/src/lib.rs#L209) *trait*
- [`fn History::pins(&self, caller: &Caller) -> impl Future<Output = Result<Vec<PinEntry>>> + Send`](../crates/tl-coord/src/lib.rs#L224) *trait*
- [`fn History::resolve(&self, caller: &Caller, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send`](../crates/tl-coord/src/lib.rs#L225) *trait*
- [`fn History::gc(&self, caller: &Caller, policy: Retention, dry_run: bool) -> impl Future<Output = Result<GcResult>> + Send`](../crates/tl-coord/src/lib.rs#L230) *trait*
- [`fn Transfers::fetch(&self, caller: &Caller, remote: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send`](../crates/tl-coord/src/lib.rs#L239) *trait*
- [`fn Transfers::pull(&self, caller: &Caller, transfer: Transfer, slice: Option<Query>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-coord/src/lib.rs#L245) *trait*
- [`fn Transfers::plan_push(&self, caller: &Caller, head: &Head, manifest: &CommitManifest) -> impl Future<Output = Result<Transfer>> + Send`](../crates/tl-coord/src/lib.rs#L251) *trait*
- [`fn Transfers::commit_push(&self, caller: &Caller, head: Head, transfer: Transfer) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-coord/src/lib.rs#L257) *trait*
- [`fn Outcome::published(&self, result: Publication) -> Result<RunState>`](../crates/tl-coord/src/lib.rs#L310)
- [`fn Scheduler::select_node(job: &Placement, available: &[Heartbeat]) -> Option<WorkerId>`](../crates/tl-coord/src/lib.rs#L318) *trait*
- [`fn Scheduler::start(plan: ExecutionPlan, scope: &RunScope) -> Result<(Self, Vec<Decision>)> where Self: Sized`](../crates/tl-coord/src/lib.rs#L320) *trait*
- [`fn Scheduler::transition(&mut self, fact: Fact) -> Result<Vec<Decision>>`](../crates/tl-coord/src/lib.rs#L323) *trait*
- [`fn Project::refs(&self, caller: &Caller) -> Result<BranchPages<S>>`](../crates/tl-coord/src/project/branches.rs#L17)
- [`async fn Project::change_branch(&self, caller: &Caller, branch: &str, change: BranchChange) -> Result<Option<CommitId>>`](../crates/tl-coord/src/project/branches.rs#L22)
- [`fn BranchPages::page(&mut self) -> Result<Option<Vec<BranchHead>>>`](../crates/tl-coord/src/project/branches.rs#L58)
- [`async fn Project::edit<B>(&self, caller: &Caller, request: EditRequest, rows: impl FnOnce(SchemaRef) -> B + Send) -> Result<CommitId> where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-coord/src/project/edit.rs#L34)
- [`fn Project::observe(&self, caller: &Caller, branch: &str, run: Option<RunId>) -> Result<watch::Receiver<RunInfo>>`](../crates/tl-coord/src/project/observation.rs#L68)
- [`fn Project::cancel(&self, caller: &Caller, id: &str) -> Result<bool>`](../crates/tl-coord/src/project/observation.rs#L86)
- [`fn Project::log(&self, caller: &Caller, branch: String, limit: u32) -> Result<HistoryPages<S>>`](../crates/tl-coord/src/project/observation.rs#L98)
- [`fn HistoryPages::page(&mut self) -> Result<Vec<HistoryEntry>>`](../crates/tl-coord/src/project/observation.rs#L157)
- [`async fn Project::plan(&self, caller: &Caller, request: Plan) -> Result<PlanSummary>`](../crates/tl-coord/src/project/preview.rs#L19)
- [`fn Project::with_node(mut self, launch: Launch<S>, build: Option<Build>) -> Self`](../crates/tl-coord/src/project/run/admit.rs#L35)
- [`async fn Project::run(&self, caller: &Caller, request: Run) -> Result<RunInfo>`](../crates/tl-coord/src/project/run/admit.rs#L41)
- [`async fn Project::retry(&self, caller: &Caller, request: tl_api::Retry) -> Result<RunInfo>`](../crates/tl-coord/src/project/run/admit.rs#L47)
- [`fn Project::with_actor_node(mut self, launch: StartActor<S>) -> Self`](../crates/tl-coord/src/project/service.rs#L54)
- [`async fn Project::start_actor<F: Future<Output = Result<()>>>(&self, caller: &Caller, request: OpenActor, notify: impl FnOnce(ActorPeer) -> F) -> Result<()>`](../crates/tl-coord/src/project/service.rs#L59)
- [`fn QueryResult::batches(&mut self) -> &mut Batches`](../crates/tl-coord/src/project.rs#L59)
- [`fn authorize_query(store: &StoreId, reader: &impl Scoped, views: &[CatalogView]) -> Result<()>`](../crates/tl-coord/src/project.rs#L64)
- [`fn Project::new(store: Store<S>, repository: PathBuf, store_directory: PathBuf) -> Result<Self>`](../crates/tl-coord/src/project.rs#L89)
- [`fn Project::with_query_node(mut self, query: QueryNode<S>) -> Self`](../crates/tl-coord/src/project.rs#L110)
- [`fn Project::store(&self) -> &StoreId`](../crates/tl-coord/src/project.rs#L115)
- [`fn Project::health(&self, caller: &Caller) -> Result<watch::Receiver<Health>>`](../crates/tl-coord/src/project.rs#L127)
- [`fn Project::resources(&self, caller: &Caller) -> Result<Resources>`](../crates/tl-coord/src/project.rs#L133)
- [`async fn Project::sql(&self, caller: &Caller, branch: String, request: Query) -> Result<QueryResult>`](../crates/tl-coord/src/project.rs#L156)
- [`async fn Project::inspect(&self, caller: &Caller, branch: String, request: Query, read: tl_api::Inspection) -> Result<(tl_api::Snapshot, QueryResult)>`](../crates/tl-coord/src/project.rs#L160)
- [`fn Provenance::clean(&self) -> bool`](../crates/tl-coord/src/provenance.rs#L16)
- [`fn SourcePolicy::verify(&self, source: Provenance<'_>) -> Result<()>`](../crates/tl-coord/src/provenance.rs#L28) *trait*
- [`fn SourcePolicy::verified_snapshot<R: Repository>(&self, source: Provenance<'_>, repo: &R, dependencies: &Map<String, Dependency>) -> Result<R::Snapshot>`](../crates/tl-coord/src/provenance.rs#L30) *trait*
- [`fn ranges::WorkCursor::open(plan: &ExecutionPlan, stage: usize, max_units: usize, max_bytes: usize) -> Result<Self>`](../crates/tl-coord/src/ranges.rs#L67)
- [`fn ranges::WorkCursor::next_request(&self) -> Option<(&str, Option<&UnitKey>)>`](../crates/tl-coord/src/ranges.rs#L85)
- [`fn ranges::WorkCursor::accept(&mut self, plan: &ExecutionPlan, token: &str, page: impl IntoIterator<Item = (ChangedUnit, Option<CheckpointRef>)>) -> Result<StageWork>`](../crates/tl-coord/src/ranges.rs#L91)

## tl-core
Shared errors, hashing, ordered collections and repository path checks. Pure functions and values. Path checks never open files. [Source](../crates/tl-core/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Hash`](../crates/tl-core/src/lib.rs#L8) · [`Digest`](../crates/tl-core/src/lib.rs#L11) · [`Error`](../crates/tl-core/src/lib.rs#L39) · [`Result`](../crates/tl-core/src/lib.rs#L49)

**Re-exports** [`Map`](../crates/tl-core/src/lib.rs#L6) · [`Set`](../crates/tl-core/src/lib.rs#L6)

- [`fn Digest::new(domain: &str) -> Self`](../crates/tl-core/src/lib.rs#L14)
- [`fn Digest::add(&mut self, field: &[u8])`](../crates/tl-core/src/lib.rs#L20)
- [`fn Digest::finish(self) -> Hash`](../crates/tl-core/src/lib.rs#L25)
- [`fn digest(domain: &str, values: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Hash`](../crates/tl-core/src/lib.rs#L30)
- [`fn Error::context(mut self, site: &str) -> Self`](../crates/tl-core/src/lib.rs#L69)
- [`fn invalid(msg: impl Into<String>) -> Error`](../crates/tl-core/src/lib.rs#L106)
- [`fn runtime(e: impl std::fmt::Display) -> Error`](../crates/tl-core/src/lib.rs#L109)
- [`fn repo_path(path: &str) -> Result<&str>`](../crates/tl-core/src/lib.rs#L114)

## tl-exec
Pure execution transitions and a driver for one borrowed task. The driver receives scoped streams, worker calls, a SQL view and progress reporting. [Source](../crates/tl-exec/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`InputEvent`](../crates/tl-exec/src/lib.rs#L17) · [`Action`](../crates/tl-exec/src/lib.rs#L58) · [`Task`](../crates/tl-exec/src/lib.rs#L74) · [`Machine`](../crates/tl-exec/src/lib.rs#L86) · [`LoopBody`](../crates/tl-exec/src/lib.rs#L110) · [`LoopDriver`](../crates/tl-exec/src/lib.rs#L136) · [`Emission`](../crates/tl-exec/src/lib.rs#L169) · [`Output`](../crates/tl-exec/src/lib.rs#L178) · [`WorkerCall`](../crates/tl-exec/src/lib.rs#L184) · [`Progress`](../crates/tl-exec/src/lib.rs#L200) · [`Report`](../crates/tl-exec/src/lib.rs#L211) · [`Read`](../crates/tl-exec/src/lib.rs#L220) · [`Streams`](../crates/tl-exec/src/lib.rs#L249) · [`Driver`](../crates/tl-exec/src/lib.rs#L264) · [`InvocationId`](../crates/tl-exec/src/lib.rs#L279)

**Re-exports** [`Cursors`](../crates/tl-exec/src/lib.rs#L97) · [`relational`](../crates/tl-exec/src/lib.rs#L101) · [`worker_fields`](../crates/tl-exec/src/lib.rs#L103) · [`execute`](../crates/tl-exec/src/lib.rs#L104) · [`literal`](../crates/tl-exec/src/lib.rs#L104) · [`Iteration`](../crates/tl-exec/src/lib.rs#L105) · [`CheckedOutput`](../crates/tl-exec/src/lib.rs#L167) · [`Invocation`](../crates/tl-exec/src/lib.rs#L167)

- [`fn InputEvent::iteration(operation: &OpNode, iteration: u32, values: impl IntoIterator<Item = Option<bool>>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L33)
- [`fn Machine::start(task: Task<'_>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L87) *trait*
- [`fn Machine::step(&mut self, event: InputEvent) -> Result<Vec<Action>>`](../crates/tl-exec/src/lib.rs#L88) *trait*
- [`fn LoopBody::evaluate(&mut self, task: Task<'_>, iteration: u32, previous: Option<&Self::Snapshot>) -> impl Future<Output = Result<(Self::Snapshot, Self::Predicate)>> + Send`](../crates/tl-exec/src/lib.rs#L114) *trait*
- [`fn LoopBody::seal(&mut self, task: Task<'_>, iteration: u32, snapshot: &Self::Snapshot, stop: bool) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L124) *trait*
- [`fn LoopBody::cancelled(&self) -> bool`](../crates/tl-exec/src/lib.rs#L132) *trait*
- [`fn LoopDriver::new(task: Task<'a>) -> Result<Self>`](../crates/tl-exec/src/lib.rs#L144)
- [`fn LoopDriver::resume(&mut self, completed: u32, previous: S) -> Result<()>`](../crates/tl-exec/src/lib.rs#L149)
- [`async fn LoopDriver::run(&mut self, body: &mut impl LoopBody<Snapshot = S>) -> Result<&S>`](../crates/tl-exec/src/lib.rs#L161)
- [`fn Output::emit(&mut self, item: Emission) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L179) *trait*
- [`fn WorkerCall::call(&mut self, input: Invocation<'_>, output: &mut CheckedOutput<'_, impl Output>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L185) *trait*
- [`fn WorkerCall::cancelled(&self) -> bool`](../crates/tl-exec/src/lib.rs#L190) *trait*
- [`fn WorkerCall::finish_actor(&mut self) -> impl Future<Output = Result<Vec<u8>>> + Send`](../crates/tl-exec/src/lib.rs#L192) *trait*
- [`fn WorkerCall::actor_log(&self) -> &Map<BucketKey, CheckpointRef>`](../crates/tl-exec/src/lib.rs#L195) *trait*
- [`fn Progress::committed(&mut self, receipt: UnitReceipt) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L201) *trait*
- [`fn Progress::skipped(&mut self, artifact: ArtifactId) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L202) *trait*
- [`fn Progress::persistence(&mut self, mode: PersistMode) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L203) *trait*
- [`fn Progress::checkpoint(&mut self, bucket: BucketKey, checkpoint: CheckpointRef) -> impl Future<Output = Result<()>> + Send`](../crates/tl-exec/src/lib.rs#L204) *trait*
- [`fn Read::validate(self, task: Task<'_>) -> Result<()>`](../crates/tl-exec/src/lib.rs#L226)
- [`fn Streams::input(&self, read: Read<'_>) -> impl Future<Output = Result<Self::Input>> + Send`](../crates/tl-exec/src/lib.rs#L251) *trait*
- [`fn Streams::literal(&self, destination: Destination) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-exec/src/lib.rs#L253) *trait*
- [`fn Streams::persist(&self, destination: Destination, batches: impl Stream<Item = Result<RecordBatch>> + Send) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-exec/src/lib.rs#L254) *trait*
- [`fn Driver::execute<B, W: WorkerCall>(&self, task: Task<'_>, view: impl Fn(&SqlSpec, Vec<(Schema, Self::Input)>) -> Result<B> + Send + Sync, worker: impl Future<Output = Result<W>> + Send, progress: &mut impl Progress) -> impl Future<Output = Result<Report>> + Send where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-exec/src/lib.rs#L265) *trait*
- [`fn Task::input_digest(self, id: InvocationId<'_>, versions: &Map<SlotKey, Hash>, ready_order: Option<&Hash>) -> Result<Hash>`](../crates/tl-exec/src/lib.rs#L311)
- [`fn worker_fields(schema: &[tl_graph::Field]) -> Result<Fields>`](../crates/tl-exec/src/batch.rs#L8)
- [`fn Cursors::slots(&self) -> impl ExactSizeIterator<Item = &SlotKey>`](../crates/tl-exec/src/cursors.rs#L46)
- [`async fn Cursors::pull(&mut self, slot: &str) -> Result<(RecordBatch, bool)>`](../crates/tl-exec/src/cursors.rs#L51)
- [`async fn Task::complete(self, unit: UnitKey, ports: Map<tl_graph::PortId, PortReceipt>, coverage: Coverage, progress: &mut impl Progress) -> Result<Report>`](../crates/tl-exec/src/driver.rs#L15)
- [`async fn literal(task: Task<'_>, inputs: &impl Streams) -> Result<PortReceipt>`](../crates/tl-exec/src/driver.rs#L70)
- [`async fn execute(task: Task<'_>, inputs: &impl Streams, worker: &mut impl WorkerCall, output: &mut impl Output) -> Result<u64>`](../crates/tl-exec/src/driver.rs#L95)
- [`async fn Iteration::prepare(task: Task<'a>, inputs: &impl Streams, mut fields: Map<String, Field>, positions: impl Fn(&str, &str, usize) -> Result<Option<Vec<u64>>> + Send) -> Result<Self>`](../crates/tl-exec/src/feedback/step.rs#L143)
- [`async fn Iteration::evaluate<W: WorkerCall, B: Stream<Item = Result<RecordBatch>> + Send>(&mut self, previous: Option<&Snapshot>, worker: impl Fn(&'a OpNode) -> Result<W> + Send, literal: impl Fn(&OpNode) -> Result<RecordBatch> + Send, mut view: impl FnMut(&SqlSpec, Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>) -> Result<B> + Send) -> Result<(Snapshot, Option<RecordBatch>)>`](../crates/tl-exec/src/feedback/step.rs#L210)
- [`fn Invocation::bind(operation: &'a OpNode, actor: Option<&'a ActorId>, batches: Map<SlotKey, RecordBatch>) -> Result<Self>`](../crates/tl-exec/src/invocation.rs#L70)
- [`fn Invocation::bound_to<O>(&self, operation: &OpNode, output: &CheckedOutput<'_, O>) -> bool`](../crates/tl-exec/src/invocation.rs#L109)
- [`fn Invocation::runtime(&self) -> Runtime`](../crates/tl-exec/src/invocation.rs#L112)
- [`fn Invocation::shape(&self) -> ComputeShape`](../crates/tl-exec/src/invocation.rs#L115)
- [`fn Invocation::call(&self) -> &CallSpec`](../crates/tl-exec/src/invocation.rs#L118)
- [`fn Invocation::outputs(&self) -> &Map<PortId, Schema>`](../crates/tl-exec/src/invocation.rs#L121)
- [`fn Invocation::width(&self) -> Option<u32>`](../crates/tl-exec/src/invocation.rs#L124)
- [`fn Invocation::actor(&self) -> Option<&ActorId>`](../crates/tl-exec/src/invocation.rs#L127)
- [`fn Invocation::batches(&self) -> &Map<SlotKey, RecordBatch>`](../crates/tl-exec/src/invocation.rs#L130)
- [`fn Invocation::take_memberships(&mut self) -> Map<SlotKey, Vec<u32>>`](../crates/tl-exec/src/invocation.rs#L134)
- [`fn Invocation::take_cursors(&mut self) -> super::Cursors`](../crates/tl-exec/src/invocation.rs#L137)
- [`fn Invocation::into_batches(self) -> Map<SlotKey, RecordBatch>`](../crates/tl-exec/src/invocation.rs#L140)
- [`async fn Invocation::invoke(self, worker: &mut impl WorkerCall, output: &mut impl Output) -> Result<()>`](../crates/tl-exec/src/invocation.rs#L145)
- [`fn CheckedOutput::scopes(&self) -> u64`](../crates/tl-exec/src/invocation.rs#L214)
- [`fn CheckedOutput::rows(&self) -> &Map<PortId, u64>`](../crates/tl-exec/src/invocation.rs#L217)
- [`async fn relational<B>(task: Task<'_>, inputs: &impl Streams<Input = BoxStream<'static, Result<RecordBatch>>>, fields: &Map<SlotKey, Field>, view: impl Fn(&SqlSpec, Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>) -> Result<B> + Send + Sync, output: &mut impl Output) -> Result<u64> where B: Stream<Item = Result<RecordBatch>> + Send`](../crates/tl-exec/src/relational.rs#L168)

## tl-gc
Decide which logical objects to retain using inventory, active runs and supplied time. Pure policy. The store performs deletion under exclusive access. [Source](../crates/tl-gc/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`MIN_ORPHAN_GRACE_S`](../crates/tl-gc/src/lib.rs#L7) · [`ActiveRuns`](../crates/tl-gc/src/lib.rs#L10) · [`RetentionPolicy`](../crates/tl-gc/src/lib.rs#L28)

- [`fn effective_grace_s(policy: &Retention) -> u64`](../crates/tl-gc/src/lib.rs#L17)
- [`fn ActiveRuns::protects(&self, id: &ArtifactId) -> bool`](../crates/tl-gc/src/lib.rs#L23)
- [`fn RetentionPolicy::plan_gc(graph: &LiveObjectGraph, active: &ActiveRuns, policy: &Retention, now_s: u64) -> Result<GcPlan>`](../crates/tl-gc/src/lib.rs#L32) *trait*

## tl-graph
Checked computations, schemas, anonymous identities and source names. Data only. Compilation keeps the serializable graph separate from local names. [Source](../crates/tl-graph/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Compilation`](../crates/tl-graph/src/lib.rs#L11) · [`NodeId`](../crates/tl-graph/src/lib.rs#L16) · [`ActorId`](../crates/tl-graph/src/lib.rs#L17) · [`PortId`](../crates/tl-graph/src/lib.rs#L18) · [`SlotKey`](../crates/tl-graph/src/lib.rs#L19) · [`ACTOR_STATE`](../crates/tl-graph/src/lib.rs#L22) · [`LineageId`](../crates/tl-graph/src/lib.rs#L26) · [`TargetPort`](../crates/tl-graph/src/lib.rs#L36) · [`InputRef`](../crates/tl-graph/src/lib.rs#L50) · [`PortRef`](../crates/tl-graph/src/lib.rs#L65) · [`SourceMap`](../crates/tl-graph/src/lib.rs#L77) · [`DesiredGraph`](../crates/tl-graph/src/lib.rs#L92) · [`PersistMode`](../crates/tl-graph/src/lib.rs#L98) · [`Runtime`](../crates/tl-graph/src/lib.rs#L104) · [`ComputeShape`](../crates/tl-graph/src/lib.rs#L109) · [`TuneHints`](../crates/tl-graph/src/lib.rs#L118) · [`ActorSpec`](../crates/tl-graph/src/lib.rs#L121) · [`InputSpec`](../crates/tl-graph/src/lib.rs#L129) · [`SqlSpec`](../crates/tl-graph/src/lib.rs#L152) · [`OpKind`](../crates/tl-graph/src/lib.rs#L176) · [`OpNode`](../crates/tl-graph/src/lib.rs#L194) · [`LoopExport`](../crates/tl-graph/src/lib.rs#L235) · [`LoopBindings`](../crates/tl-graph/src/lib.rs#L242) · [`InvocationScope`](../crates/tl-graph/src/lib.rs#L250) · [`RankAssignment`](../crates/tl-graph/src/lib.rs#L270) · [`InputOrder`](../crates/tl-graph/src/lib.rs#L276) · [`Delivery`](../crates/tl-graph/src/lib.rs#L283) · [`OutputDelivery`](../crates/tl-graph/src/lib.rs#L295) · [`CallSpec`](../crates/tl-graph/src/lib.rs#L306) · [`Arg`](../crates/tl-graph/src/lib.rs#L318) · [`Projection`](../crates/tl-graph/src/lib.rs#L329) · [`TypeSpec`](../crates/tl-graph/src/lib.rs#L337) · [`Field`](../crates/tl-graph/src/lib.rs#L352) · [`Schema`](../crates/tl-graph/src/lib.rs#L357)

**Re-exports** [`ROW_COLUMNS`](../crates/tl-graph/src/lib.rs#L8) · [`SYSTEM_COLUMNS`](../crates/tl-graph/src/lib.rs#L8) · [`can_widen`](../crates/tl-graph/src/lib.rs#L8) · [`system_type`](../crates/tl-graph/src/lib.rs#L8)

- [`fn TargetPort::version_hash(&self, reference: &str) -> Hash`](../crates/tl-graph/src/lib.rs#L42)
- [`fn InputRef::target(&self) -> TargetPort`](../crates/tl-graph/src/lib.rs#L56)
- [`fn InputRef::at(&self, index: usize) -> Self`](../crates/tl-graph/src/lib.rs#L59)
- [`fn SqlSpec::filtered(&self) -> bool`](../crates/tl-graph/src/lib.rs#L170)
- [`fn lineage(op: &str, inputs: &Map<SlotKey, InputRef>) -> LineageId`](../crates/tl-graph/src/lib.rs#L205)
- [`fn DesiredGraph::insert(&mut self, mut node: OpNode) -> Result<NodeId>`](../crates/tl-graph/src/lib.rs#L209)
- [`fn same_outputs(left: &Map<PortId, Schema>, right: &Map<PortId, Schema>) -> bool`](../crates/tl-graph/src/lib.rs#L225)
- [`fn Field::new(name: impl Into<String>, ty: TypeSpec) -> Self`](../crates/tl-graph/src/lib.rs#L359)
- [`fn OpNode::selection_slot(&self) -> Option<&'static str>`](../crates/tl-graph/src/bindings.rs#L18)
- [`fn OpNode::projection_slot(&self) -> Option<&'static str>`](../crates/tl-graph/src/bindings.rs#L37)
- [`fn LoopBindings::inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef>`](../crates/tl-graph/src/bindings.rs#L62)
- [`fn LoopBindings::hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash`](../crates/tl-graph/src/bindings.rs#L69)
- [`fn LoopBindings::captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef>`](../crates/tl-graph/src/bindings.rs#L86)
- [`fn SourceMap::target(&self, path: &str) -> Option<impl Iterator<Item = &InputRef>>`](../crates/tl-graph/src/bindings.rs#L120)
- [`fn PortRef::collect_origins<'a>(&self, selected: &mut super::Set<String>, columns: impl IntoIterator<Item = &'a str>)`](../crates/tl-graph/src/bindings.rs#L128)
- [`fn CallSpec::vectorized(&self) -> bool`](../crates/tl-graph/src/delivery.rs#L5)
- [`fn CallSpec::participants(&self) -> impl Iterator<Item = &SlotKey>`](../crates/tl-graph/src/delivery.rs#L11)
- [`fn CallSpec::group_slot(domain: &str, position: usize) -> SlotKey`](../crates/tl-graph/src/delivery.rs#L18)
- [`fn SqlSpec::streams_rows(&self) -> bool`](../crates/tl-graph/src/delivery.rs#L25)
- [`fn OpNode::scalar_actor(&self) -> bool`](../crates/tl-graph/src/delivery.rs#L35)
- [`fn OpNode::actor_parent(&self) -> Option<&NodeId>`](../crates/tl-graph/src/delivery.rs#L49)
- [`fn OpNode::value_slots(&self) -> impl Iterator<Item = &SlotKey>`](../crates/tl-graph/src/delivery.rs#L53)
- [`fn OpNode::routes_alternatives(&self) -> bool`](../crates/tl-graph/src/delivery.rs#L59)
- [`fn OpNode::pulls_from(&self, parents: &[NodeId]) -> bool`](../crates/tl-graph/src/delivery.rs#L67)
- [`fn OpNode::has_side_inputs(&self) -> bool`](../crates/tl-graph/src/delivery.rs#L113)
- [`fn OpNode::input_delivery(&self, slot: &str) -> Option<Delivery>`](../crates/tl-graph/src/delivery.rs#L119)
- [`fn system_type(name: &str) -> Option<TypeSpec>`](../crates/tl-graph/src/schema.rs#L38)
- [`fn can_widen(previous: &[Field], current: &[Field]) -> bool`](../crates/tl-graph/src/schema.rs#L47)
- [`fn TypeSpec::contains_blob(&self) -> bool`](../crates/tl-graph/src/schema.rs#L58)
- [`fn TypeSpec::accepts(&self, source: &Self) -> bool`](../crates/tl-graph/src/schema.rs#L66)

## tl-job
Worker assignments, capacity, leases and ordered progress events. Validates supplied values without contacting workers or storage. [Source](../crates/tl-job/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`WorkerId`](../crates/tl-job/src/lib.rs#L22) · [`JobId`](../crates/tl-job/src/lib.rs#L32) · [`Capacity`](../crates/tl-job/src/lib.rs#L42) · [`Heartbeat`](../crates/tl-job/src/lib.rs#L51) · [`JobTask`](../crates/tl-job/src/lib.rs#L65) · [`JobAssignment`](../crates/tl-job/src/lib.rs#L73) · [`Lease`](../crates/tl-job/src/lib.rs#L163) · [`JobInput`](../crates/tl-job/src/lib.rs#L176) · [`Execution`](../crates/tl-job/src/lib.rs#L192) · [`JobEvent`](../crates/tl-job/src/lib.rs#L209) · [`JobUpdate`](../crates/tl-job/src/lib.rs#L217) · [`Dispatch`](../crates/tl-job/src/lib.rs#L355) · [`WorkerEvents`](../crates/tl-job/src/lib.rs#L361)

**Re-exports** [`RustSource`](../crates/tl-job/src/lib.rs#L8)

- [`fn JobAssignment::for_run(source: &GitRun, lease: Lease, resources: Capacity, task: JobTask) -> Result<Self>`](../crates/tl-job/src/lib.rs#L82)
- [`fn JobAssignment::validate(&self) -> Result<()>`](../crates/tl-job/src/lib.rs#L93)
- [`fn JobAssignment::accepts(&self, event: &JobEvent, epoch: u64, next_sequence: u64) -> bool`](../crates/tl-job/src/lib.rs#L114)
- [`fn JobEvent::matches(&self, active: Option<&Lease>, epoch: u64, next_sequence: u64) -> bool`](../crates/tl-job/src/lib.rs#L234)
- [`fn Execution::has_output(&self, target: &TargetPort) -> bool`](../crates/tl-job/src/lib.rs#L240)
- [`fn Execution::validate(&self) -> Result<()>`](../crates/tl-job/src/lib.rs#L248)
- [`fn Dispatch::assign(&self, job: JobAssignment) -> impl Future<Output = Result<()>> + Send`](../crates/tl-job/src/lib.rs#L356) *trait*
- [`fn Dispatch::cancel(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send`](../crates/tl-job/src/lib.rs#L357) *trait*
- [`fn WorkerEvents::heartbeat(&self, capabilities: Heartbeat) -> impl Future<Output = Result<()>> + Send`](../crates/tl-job/src/lib.rs#L362) *trait*
- [`fn WorkerEvents::report(&self, event: JobEvent) -> impl Future<Output = Result<()>> + Send`](../crates/tl-job/src/lib.rs#L363) *trait*
- [`fn RustSource::calls(kind: &OpKind) -> impl Iterator<Item = &CallSpec>`](../crates/tl-job/src/build.rs#L20)
- [`fn RustSource::key(&self) -> Result<Hash>`](../crates/tl-job/src/build.rs#L33)

## tl-lang
Compile a repository snapshot into a Compilation or return diagnostics and editor results. Reads the supplied Vfs and calls a schema validator. No direct filesystem, network or store access. [Source](../crates/tl-lang/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`SqlLogicalValidator`](../crates/tl-lang/src/lib.rs#L14) · [`Frontend`](../crates/tl-lang/src/lib.rs#L28) · [`Check`](../crates/tl-lang/src/lib.rs#L92) · [`Severity`](../crates/tl-lang/src/lib.rs#L99) · [`Diagnostic`](../crates/tl-lang/src/lib.rs#L106) · [`Manifest`](../crates/tl-lang/src/lib.rs#L202) · [`Project`](../crates/tl-lang/src/lib.rs#L212) · [`Dep`](../crates/tl-lang/src/lib.rs#L224) · [`DependencyStore`](../crates/tl-lang/src/lib.rs#L232) · [`Preset`](../crates/tl-lang/src/lib.rs#L239) · [`Python`](../crates/tl-lang/src/lib.rs#L247) · [`Rust`](../crates/tl-lang/src/lib.rs#L258) · [`Lock`](../crates/tl-lang/src/lib.rs#L270) · [`Pin`](../crates/tl-lang/src/lib.rs#L278) · [`PackageInputs`](../crates/tl-lang/src/lib.rs#L319) · [`WARNINGS`](../crates/tl-lang/src/lib.rs#L329)

**Re-exports** [`PythonSyntax`](../crates/tl-lang/src/lib.rs#L5) · [`rust_worker`](../crates/tl-lang/src/lib.rs#L5) · [`project_pins`](../crates/tl-lang/src/lib.rs#L150) · [`valid_reference`](../crates/tl-lang/src/lib.rs#L150) · [`Editor`](../crates/tl-lang/src/lib.rs#L292)

- [`fn SqlLogicalValidator::validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-lang/src/lib.rs#L15) *trait*
- [`fn Frontend::new(sql: S) -> Self`](../crates/tl-lang/src/lib.rs#L33)
- [`fn Frontend::with_python_syntax(mut self, syntax: PythonSyntax) -> Self`](../crates/tl-lang/src/lib.rs#L38)
- [`fn Frontend::compile(&mut self, snapshot: &dyn Vfs) -> Result<Compilation>`](../crates/tl-lang/src/lib.rs#L45)
- [`fn Frontend::compile_proposal(&mut self, snapshot: &dyn Vfs) -> Result<Compilation>`](../crates/tl-lang/src/lib.rs#L51)
- [`fn Frontend::check(&mut self, snapshot: &dyn Vfs) -> Result<Check>`](../crates/tl-lang/src/lib.rs#L62)
- [`fn Frontend::editor_request(&mut self, snapshot: &dyn Vfs, path: &str, method: &str, params: &Value) -> Result<Value>`](../crates/tl-lang/src/lib.rs#L81)
- [`fn generate(vfs: &dyn Vfs) -> Result<Map<String, String>>`](../crates/tl-lang/src/lib.rs#L118)
- [`fn format(source: &str) -> Result<String>`](../crates/tl-lang/src/lib.rs#L126)
- [`fn summary(file: &str, text: &str, symbol: &str) -> Result<Option<String>>`](../crates/tl-lang/src/lib.rs#L130)
- [`fn capabilities() -> Value`](../crates/tl-lang/src/lib.rs#L134)
- [`fn editor_request(vfs: &dyn Vfs, path: &str, method: &str, params: &Value, names: Option<&SourceMap>) -> Result<Value>`](../crates/tl-lang/src/lib.rs#L139)
- [`fn project_manifest(vfs: &dyn Vfs, fallback: Option<&str>) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L153)
- [`fn parse_manifest(src: &str) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L166)
- [`fn read_manifest(vfs: &dyn Vfs) -> Result<Manifest>`](../crates/tl-lang/src/lib.rs#L170)
- [`fn lock(vfs: &dyn Vfs, cfg: &Manifest) -> Result<Lock>`](../crates/tl-lang/src/lib.rs#L176)
- [`fn verify_lock(vfs: &dyn Vfs, cfg: &Manifest, pins: &Lock) -> Result<()>`](../crates/tl-lang/src/lib.rs#L182)
- [`fn package_hash(vfs: &dyn Vfs, name: &str) -> Result<Hash>`](../crates/tl-lang/src/lib.rs#L196)
- [`fn package_inputs(vfs: &dyn Vfs, cfg: &Manifest) -> Result<PackageInputs>`](../crates/tl-lang/src/lib.rs#L324)
- [`fn valid_reference(name: &str) -> bool`](../crates/tl-lang/src/config.rs#L32)
- [`fn project_pins(vfs: &dyn tl_source::Vfs, locked: bool) -> Result<(Manifest, Lock)>`](../crates/tl-lang/src/config.rs#L172)
- [`fn rust_worker(vfs: &dyn Vfs, entry: &str, symbols: &Set<String>) -> Result<(Map<String, Hash>, String)>`](../crates/tl-lang/src/leaf/rust/worker.rs#L32)
- [`fn Editor::request<S: crate::SqlLogicalValidator>(&mut self, frontend: &mut crate::Frontend<S>, vfs: &dyn Vfs, path: &str, method: &str, params: &Value) -> Result<Value>`](../crates/tl-lang/src/lsp.rs#L136)

## tl-net
Peer connections, tickets and bounded frame transport. Transport implementations connect peers and exchange frames. [Source](../crates/tl-net/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`PeerTicket`](../crates/tl-net/src/lib.rs#L24) · [`Carrier`](../crates/tl-net/src/lib.rs#L34) · [`Credit`](../crates/tl-net/src/lib.rs#L46) · [`PeerStream`](../crates/tl-net/src/lib.rs#L67) · [`Connect`](../crates/tl-net/src/lib.rs#L80) · [`Payload`](../crates/tl-net/src/lib.rs#L91)

**Re-exports** [`HostSocket`](../crates/tl-net/src/lib.rs#L12) · [`Channel`](../crates/tl-net/src/lib.rs#L16) · [`Received`](../crates/tl-net/src/lib.rs#L16) · [`in_process`](../crates/tl-net/src/lib.rs#L16) · [`IncomingPool`](../crates/tl-net/src/lib.rs#L17) · [`OutgoingPool`](../crates/tl-net/src/lib.rs#L17) · [`PoolLayout`](../crates/tl-net/src/lib.rs#L17) · [`Sealed`](../crates/tl-net/src/lib.rs#L19) · [`send_socket`](../crates/tl-net/src/lib.rs#L19) · [`Endpoint`](../crates/tl-net/src/lib.rs#L21) · [`spki_pin`](../crates/tl-net/src/lib.rs#L21) · [`ticket_digest`](../crates/tl-net/src/lib.rs#L21)

- [`fn Credit::reserve(&mut self, size: u64) -> bool`](../crates/tl-net/src/lib.rs#L53)
- [`fn PeerStream::carrier(&self) -> Carrier`](../crates/tl-net/src/lib.rs#L69) *trait*
- [`fn PeerStream::finish(&self) -> Result<()>`](../crates/tl-net/src/lib.rs#L71) *trait*
- [`fn PeerStream::cancel(&self)`](../crates/tl-net/src/lib.rs#L72) *trait*
- [`fn PeerStream::send(&self, frame: Self::Frame) -> impl Future<Output = Result<()>> + Send`](../crates/tl-net/src/lib.rs#L74) *trait*
- [`fn PeerStream::receive(&self) -> impl Future<Output = Result<Option<Received<Self::Frame>>>> + Send`](../crates/tl-net/src/lib.rs#L77) *trait*
- [`fn Connect::open(&self, ticket: PeerTicket<Peer>, stream: &Hash) -> impl Future<Output = Result<Self::Stream>> + Send`](../crates/tl-net/src/lib.rs#L82) *trait*
- [`fn Payload::size(&self) -> u64`](../crates/tl-net/src/lib.rs#L98)
- [`fn unix(socket: tokio::net::UnixStream, uid: u32, windows: &[Credit]) -> Result<Vec<Channel<Payload>>>`](../crates/tl-net/src/lib.rs#L112)
- [`fn in_process<T: Send>(window: Credit, measure: fn(&T) -> Result<u64>) -> Result<(Channel<T>, Channel<T>)>`](../crates/tl-net/src/flow.rs#L172)
- [`fn HostSocket::new(root: &Path) -> Result<Self>`](../crates/tl-net/src/local.rs#L16)
- [`fn PoolLayout::new(connections: usize, windows: &[Credit], budget: Credit) -> Result<Self>`](../crates/tl-net/src/pool.rs#L28)
- [`fn PoolLayout::outgoing(self, endpoint: Endpoint, ticket: PeerTicket<Hash>, scope: Hash) -> OutgoingPool`](../crates/tl-net/src/pool.rs#L57)
- [`fn PoolLayout::incoming(self, endpoint: Endpoint, expected_client: Hash, scope: Hash) -> IncomingPool`](../crates/tl-net/src/pool.rs#L64)
- [`async fn OutgoingPool::open(&self, stream: usize) -> Result<Channel<Payload>>`](../crates/tl-net/src/pool.rs#L101)
- [`async fn IncomingPool::accept(&self, socket: TcpStream, route: Carrier) -> Result<Vec<(usize, Channel<Payload>)>>`](../crates/tl-net/src/pool.rs#L146)
- [`fn Sealed::new(file: File) -> Result<Self>`](../crates/tl-net/src/shared.rs#L22)
- [`fn Sealed::file(&self) -> &File`](../crates/tl-net/src/shared.rs#L32)
- [`fn Sealed::size(&self) -> u64`](../crates/tl-net/src/shared.rs#L36)
- [`async fn Sealed::send(&self, socket: &UnixStream) -> io::Result<()>`](../crates/tl-net/src/shared.rs#L40)
- [`async fn Sealed::receive_tag(socket: &UnixStream) -> Result<(u8, Option<Self>)>`](../crates/tl-net/src/shared.rs#L45)
- [`async fn send_socket(socket: &UnixStream, endpoint: &std::os::unix::net::UnixStream) -> io::Result<()>`](../crates/tl-net/src/shared.rs#L89)
- [`fn spki_pin(cert: &CertificateDer<'_>) -> Result<Hash>`](../crates/tl-net/src/tls.rs#L46)
- [`fn ticket_digest(client: &str, server: &str, ca: &str, scope: &str, expires_at_s: u64) -> Hash`](../crates/tl-net/src/tls.rs#L58)
- [`fn Endpoint::new(ca: CertificateDer<'static>, chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>, issuer: [u8; 32], name: ServerName<'static>, window: Credit, deadline: Duration) -> Result<Self>`](../crates/tl-net/src/tls.rs#L79)
- [`async fn Endpoint::accept(&self, socket: TcpStream, expected_client: &str, scope: &str, windows: &[Credit], route: Carrier) -> Result<Vec<Channel<Payload>>>`](../crates/tl-net/src/tls.rs#L135)
- [`async fn Endpoint::connect(&self, ticket: PeerTicket<Hash>, scope: &Hash, windows: &[Credit]) -> Result<Vec<Channel<Payload>>>`](../crates/tl-net/src/tls.rs#L190)

## tl-node
Validate assignments and bind compute hosts, worker pools and event reporting. Pool, host and event interfaces grant session, peer and progress access. [Source](../crates/tl-node/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`WorkerProfile`](../crates/tl-node/src/lib.rs#L32) · [`WorkerPool`](../crates/tl-node/src/lib.rs#L61) · [`ComputeHost`](../crates/tl-node/src/lib.rs#L77)

**Re-exports** [`query_worker`](../crates/tl-node/src/lib.rs#L8) · [`launch`](../crates/tl-node/src/lib.rs#L17) · [`build`](../crates/tl-node/src/lib.rs#L19) · [`ProcessWorker`](../crates/tl-node/src/lib.rs#L21) · [`start_actor`](../crates/tl-node/src/lib.rs#L21)

- [`fn WorkerProfile::from_compute(job: &JobAssignment, abi: String) -> Result<(Self, &Execution)>`](../crates/tl-node/src/lib.rs#L41)
- [`fn WorkerPool::acquire(&self, lease: &Lease, revision: &GitRevision, profile: WorkerProfile) -> impl Future<Output = Result<Self::Session>> + Send`](../crates/tl-node/src/lib.rs#L65) *trait*
- [`fn WorkerPool::scale(&self, profile: WorkerProfile, count: u32) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L71) *trait*
- [`fn WorkerPool::drain(&self, profile: WorkerProfile) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L72) *trait*
- [`fn ComputeHost::bind(&mut self, events: impl WorkerEvents + 'static) -> Result<()>`](../crates/tl-node/src/lib.rs#L79) *trait*
- [`fn ComputeHost::capabilities(&self) -> Heartbeat`](../crates/tl-node/src/lib.rs#L80) *trait*
- [`fn ComputeHost::connect_peer(&self, ticket: PeerTicket<WorkerId>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-node/src/lib.rs#L81) *trait*
- [`async fn bind<N: ComputeHost + Dispatch>(mut host: N, events: impl WorkerEvents + Clone + 'static) -> Result<N>`](../crates/tl-node/src/lib.rs#L86)
- [`async fn execute_compute<P: WorkerPool>(job: &JobAssignment, abi: String, pool: &P, driver: &impl Driver, sql: &impl View, progress: &mut impl Progress) -> Result<Report> where P::Session: WorkerCall`](../crates/tl-node/src/lib.rs#L97)
- [`fn launch<S: Send + Sync + 'static>(job: Arc<JobAssignment>, source: Arc<GitVfs>, mut access: JobAccess<S>, cancelled: watch::Receiver<bool>, events: mpsc::Sender<JobEvent>) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> where JobAccess<S>: AssignedStreams`](../crates/tl-node/src/assigned.rs#L221)
- [`fn build(job: Arc<JobAssignment>, source: Arc<GitVfs>, request: RustSource, mut cancelled: watch::Receiver<bool>) -> Pin<Box<dyn Future<Output = Result<[JobEvent; 2]>> + Send>>`](../crates/tl-node/src/build/mod.rs#L143)
- [`fn ProcessWorker::assigned(job: &'job JobAssignment, source: impl Into<Arc<GitVfs>>, python: Option<PathBuf>, scratch: PathBuf, cancelled: watch::Receiver<bool>) -> Result<Self>`](../crates/tl-node/src/process/mod.rs#L46)
- [`fn start_actor<S>(activation: ActorActivation<S, JobAssignment>, source: Arc<GitVfs>, ticket: String, ready: oneshot::Sender<JobEvent>) -> Pin<Box<dyn Future<Output = Result<JobEvent>> + Send>> where ActorLog<S>: ActorJournal`](../crates/tl-node/src/process/service.rs#L91)
- [`fn query_worker<S>(memory_bytes: usize, partitions: usize) -> Result<impl Fn(PreparedQuery, Vec<CatalogView>, QueryAccess<S>) -> Result<Batches> + Send + Sync> where QueryAccess<S>: ArtifactReader + Send + 'static`](../crates/tl-node/src/query.rs#L11)

## tl-plan
Bind names, derive metadata probes and turn the supplied facts into an execution plan. Pure computation over snapshots. The owner performs the catalog reads. [Source](../crates/tl-plan/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`CacheRule`](../crates/tl-plan/src/lib.rs#L24) · [`RetrySpec`](../crates/tl-plan/src/lib.rs#L38) · [`PlanRequest`](../crates/tl-plan/src/lib.rs#L45) · [`PlanReport`](../crates/tl-plan/src/lib.rs#L61) · [`ExecutionPlan`](../crates/tl-plan/src/lib.rs#L73) · [`StageCompletion`](../crates/tl-plan/src/lib.rs#L93) · [`VersionInputs`](../crates/tl-plan/src/lib.rs#L112) · [`DerivedKeys`](../crates/tl-plan/src/lib.rs#L246)

**Re-exports** [`restore_versions`](../crates/tl-plan/src/lib.rs#L11) · [`CacheStatement`](../crates/tl-plan/src/lib.rs#L12) · [`parse_cache`](../crates/tl-plan/src/lib.rs#L12)

- [`fn ExecutionPlan::complete_stage(&mut self, result: StageCompletion) -> Result<Vec<usize>>`](../crates/tl-plan/src/lib.rs#L104)
- [`fn PlanRequest::selected_versions(&self) -> Result<VersionInputs>`](../crates/tl-plan/src/lib.rs#L122)
- [`fn PlanRequest::base_nodes(&self) -> Result<Set<NodeId>>`](../crates/tl-plan/src/lib.rs#L156)
- [`fn PlanRequest::additional_nodes(&self, base: &BaseSnapshot<'_>) -> Result<Set<NodeId>>`](../crates/tl-plan/src/lib.rs#L168)
- [`fn PlanRequest::bind(current: Compilation, paths: &[String], branch: String, cache: Option<&str>, base: Option<(&Compilation, &BaseSnapshot<'_>)>) -> Result<Self>`](../crates/tl-plan/src/lib.rs#L186)
- [`fn PlanRequest::bind_versions(self, names: SourceMap, versions: Map<NodeId, (TargetPort, CommitId)>) -> Result<Compilation>`](../crates/tl-plan/src/lib.rs#L223)
- [`fn DerivedKeys::bind_closed_inputs(&self, probe: &mut ProbeResult) -> Result<()>`](../crates/tl-plan/src/lib.rs#L260)
- [`fn DerivedKeys::resolve_names(&self, graph: &DesiredGraph, names: &mut SourceMap) -> Result<()>`](../crates/tl-plan/src/lib.rs#L277)
- [`fn derive_keys<'a>(request: &PlanRequest, base: &BaseSnapshot<'a>) -> Result<(DerivedKeys<'a>, ProbeSpec)>`](../crates/tl-plan/src/lib.rs#L287)
- [`fn finalize_plan(keys: DerivedKeys<'_>, probe: &ProbeResult, inputs: &InputSnapshots, pricing: &Pricing) -> Result<ExecutionPlan>`](../crates/tl-plan/src/lib.rs#L305)
- [`fn resolve_historical<'a>(base: &BaseSnapshot<'a>, graph: &DesiredGraph, names: &mut SourceMap) -> Result<&'a Map<NodeId, ResolvedNode>>`](../crates/tl-plan/src/lib.rs#L320)
- [`fn restore_versions(proposal: Compilation, recorded: &Map<u64, (TargetPort, CommitId)>) -> Result<Compilation>`](../crates/tl-plan/src/archives.rs#L12)
- [`fn ExecutionPlan::stream_stage(&self, index: usize) -> Option<StageWork>`](../crates/tl-plan/src/planning/propagation.rs#L85)
- [`fn ExecutionPlan::assignment_stage(&self, index: usize) -> Result<StageWork>`](../crates/tl-plan/src/planning/propagation.rs#L121)
- [`fn parse_cache(src: &str) -> Result<Vec<Statement<'_>>>`](../crates/tl-plan/src/targets/statements.rs#L47)

## tl-python
Native Python worker bindings. Convert typed projections and results at the Python boundary and deliver bounded Arrow batches. [Source](../crates/tl-python/src/lib.rs) · [Map](#crate-dependencies)

## tl-repo
Repository snapshots, per-run commits, dependency pins and transfers. Repository providers perform Git reads, writes and network transfers. [Source](../crates/tl-repo/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Dependency`](../crates/tl-repo/src/lib.rs#L14) · [`Repository`](../crates/tl-repo/src/lib.rs#L19) · [`Capture`](../crates/tl-repo/src/lib.rs#L29) · [`RunHistory`](../crates/tl-repo/src/lib.rs#L35) · [`GitTransfer`](../crates/tl-repo/src/lib.rs#L44) · [`WorkingTree`](../crates/tl-repo/src/lib.rs#L79) · [`Resolver`](../crates/tl-repo/src/lib.rs#L179)

**Re-exports** [`EditSource`](../crates/tl-repo/src/lib.rs#L62) · [`init`](../crates/tl-repo/src/lib.rs#L66) · [`GitRepository`](../crates/tl-repo/src/lib.rs#L75) · [`GitVfs`](../crates/tl-repo/src/lib.rs#L75) · [`Preview`](../crates/tl-repo/src/lib.rs#L76)

- [`fn Repository::working_tree(&self, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>`](../crates/tl-repo/src/lib.rs#L21) *trait*
- [`fn Repository::at_commit(&self, revision: &GitRevision, dependencies: &Map<String, Dependency>) -> Result<Self::Snapshot>`](../crates/tl-repo/src/lib.rs#L22) *trait*
- [`fn RunHistory::capture(&mut self, snapshot: &Self::Snapshot, request: Capture) -> Result<GitRun>`](../crates/tl-repo/src/lib.rs#L39) *trait*
- [`fn RunHistory::release(&mut self, run: &RunId, expected: &GitRevision) -> Result<()>`](../crates/tl-repo/src/lib.rs#L41) *trait*
- [`fn GitTransfer::fetch(&self, remote: &str, reference: &str) -> impl Future<Output = Result<GitRevision>> + Send`](../crates/tl-repo/src/lib.rs#L45) *trait*
- [`fn GitTransfer::push_run(&self, remote: &str, run: &RunId, revision: &GitRevision) -> impl Future<Output = Result<()>> + Send`](../crates/tl-repo/src/lib.rs#L46) *trait*
- [`fn GitTransfer::pin_dependency(&self, git: &str, rev: &str, expected: Option<&Hash>) -> impl Future<Output = Result<GitRevision>> + Send`](../crates/tl-repo/src/lib.rs#L53) *trait*
- [`fn WorkingTree::discover(dir: &Path) -> Result<Self>`](../crates/tl-repo/src/lib.rs#L87)
- [`fn WorkingTree::root(&self) -> &Path`](../crates/tl-repo/src/lib.rs#L90)
- [`fn WorkingTree::contains(&self, path: &str) -> bool`](../crates/tl-repo/src/lib.rs#L93)
- [`fn WorkingTree::local_config(&self) -> Result<Option<String>>`](../crates/tl-repo/src/lib.rs#L96)
- [`fn WorkingTree::mount_override(&mut self, alias: &str, dir: &Path) -> Result<()>`](../crates/tl-repo/src/lib.rs#L99)
- [`fn WorkingTree::mount(&mut self, alias: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/lib.rs#L102)
- [`fn WorkingTree::mount_project(&mut self, locked: bool, mut resolve: impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>) -> Result<()>`](../crates/tl-repo/src/lib.rs#L107)
- [`fn WorkingTree::pin_children(&self, pins: &Map<String, Dependency>, mut resolve: impl FnMut(&dyn Vfs, bool) -> Result<Map<String, Dependency>>) -> Result<()>`](../crates/tl-repo/src/lib.rs#L151)
- [`fn WorkingTree::pin(&self, url: &str, revision: &str) -> Result<GitRevision>`](../crates/tl-repo/src/lib.rs#L169)
- [`fn WorkingTree::write(&self, changes: &Map<String, String>) -> Result<()>`](../crates/tl-repo/src/lib.rs#L173)
- [`fn Resolver::stage(tree: &WorkingTree) -> Result<Self>`](../crates/tl-repo/src/lib.rs#L181)
- [`fn Resolver::lock(&self, manifest: &str) -> Result<String>`](../crates/tl-repo/src/lib.rs#L184)
- [`fn GitRepository::assign_edit(&self, store: &Path, proposed: &Preview) -> Result<GitVfs>`](../crates/tl-repo/src/edit.rs#L23)
- [`fn GitRepository::capture_edit(&self, snapshot: &GitVfs) -> Result<EditSource>`](../crates/tl-repo/src/edit.rs#L37)
- [`fn GitRepository::run(&self, run: &str) -> Result<GitRun>`](../crates/tl-repo/src/history.rs#L170)
- [`fn GitRepository::protect(&self, watermark: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/history.rs#L177)
- [`fn GitRepository::verify_protection(&self, watermark: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/history.rs#L188)
- [`fn GitRepository::unprotect(&self, watermark: &str, sha: &GitRevision) -> Result<()>`](../crates/tl-repo/src/history.rs#L197)
- [`fn GitRepository::capture_assigned(&mut self, mut view: GitVfs, request: Capture) -> Result<(GitRun, GitVfs)>`](../crates/tl-repo/src/history.rs#L207)
- [`fn init(directory: &Path) -> Result<PathBuf>`](../crates/tl-repo/src/init.rs#L65)
- [`fn GitRepository::root(&self) -> &Path`](../crates/tl-repo/src/preview.rs#L31)
- [`fn GitRepository::local_config(&self) -> Result<Option<String>>`](../crates/tl-repo/src/preview.rs#L35)
- [`fn GitRepository::assign_run(&self, store: &Path, proposed: &Preview) -> Result<GitVfs>`](../crates/tl-repo/src/preview.rs#L63)
- [`fn GitRepository::proposal(&self, store: &Path, locked: bool, declared: impl FnOnce(&dyn Vfs) -> Result<Set<String>>) -> Result<(Preview, Map<String, Preview>)>`](../crates/tl-repo/src/preview.rs#L71)
- [`fn GitRepository::at_preview(&self, source: &Preview) -> Result<GitVfs>`](../crates/tl-repo/src/preview.rs#L96)
- [`fn GitRepository::mount_preview(&self, mut source: GitVfs, pins: &Map<String, Dependency>, proposed: &Map<String, Preview>, resolve: impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>) -> Result<GitVfs>`](../crates/tl-repo/src/preview.rs#L103)
- [`fn GitVfs::blob_id(&self, path: &str) -> Option<&str>`](../crates/tl-repo/src/preview.rs#L144)
- [`fn GitVfs::preview(&self) -> Preview`](../crates/tl-repo/src/snapshot.rs#L63)
- [`fn GitVfs::copy_file(&self, path: &str, limit: u64, out: &mut impl Write) -> Result<u64>`](../crates/tl-repo/src/snapshot.rs#L73)
- [`fn GitRepository::open(dir: &Path) -> Result<Self>`](../crates/tl-repo/src/snapshot.rs#L93)
- [`fn GitRepository::at_tree(&self, tree: &GitRevision, deps: &Map<String, Dependency>) -> Result<GitVfs>`](../crates/tl-repo/src/snapshot.rs#L106)
- [`fn GitRepository::with_overrides(&self, deps: &Map<String, Dependency>, overrides: &Map<String, PathBuf>) -> Result<GitVfs>`](../crates/tl-repo/src/snapshot.rs#L121)

## tl-run
Store, caller and run identities, Git provenance, inventory and retention data. Values and validation only. No Git or store access. [Source](../crates/tl-run/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`RunId`](../crates/tl-run/src/lib.rs#L7) · [`CommitId`](../crates/tl-run/src/lib.rs#L8) · [`StoreId`](../crates/tl-run/src/lib.rs#L12) · [`ArtifactId`](../crates/tl-run/src/lib.rs#L22) · [`GitRevision`](../crates/tl-run/src/lib.rs#L33) · [`Preview`](../crates/tl-run/src/lib.rs#L37) · [`GitRun`](../crates/tl-run/src/lib.rs#L62) · [`Caller`](../crates/tl-run/src/lib.rs#L73) · [`LiveObjectGraph`](../crates/tl-run/src/lib.rs#L81) · [`RunRef`](../crates/tl-run/src/lib.rs#L91) · [`LiveArtifact`](../crates/tl-run/src/lib.rs#L97) · [`Eviction`](../crates/tl-run/src/lib.rs#L106) · [`Retention`](../crates/tl-run/src/lib.rs#L114) · [`GcPlan`](../crates/tl-run/src/lib.rs#L122) · [`Reclaimed`](../crates/tl-run/src/lib.rs#L129)

- [`fn GitRevision::parse(hex: &str) -> Result<Self>`](../crates/tl-run/src/lib.rs#L43)
- [`fn GitRevision::as_str(&self) -> &str`](../crates/tl-run/src/lib.rs#L49)

## tl-server
Authorize sessions and select the owning project. Host interfaces scope repository reads, uploads and recovery. No worker execution. [Source](../crates/tl-server/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`Permission`](../crates/tl-server/src/lib.rs#L11) · [`Credential`](../crates/tl-server/src/lib.rs#L22) · [`Authorized`](../crates/tl-server/src/lib.rs#L24) · [`Registry`](../crates/tl-server/src/lib.rs#L28) · [`UploadScope`](../crates/tl-server/src/lib.rs#L38) · [`PartUrl`](../crates/tl-server/src/lib.rs#L46) · [`UploadAuthority`](../crates/tl-server/src/lib.rs#L51) · [`Recovery`](../crates/tl-server/src/lib.rs#L66)

**Re-exports** [`serve_local`](../crates/tl-server/src/lib.rs#L74)

- [`fn Registry::authorize(&self, credential: &Credential, store: &StoreId, permission: Permission) -> Result<Authorized<'_, Self::Owner>>`](../crates/tl-server/src/lib.rs#L30) *trait*
- [`fn UploadAuthority::mint_part_urls(&self, caller: &Caller, scope: &UploadScope, parts: &[u32]) -> impl Future<Output = Result<Vec<PartUrl>>> + Send`](../crates/tl-server/src/lib.rs#L52) *trait*
- [`fn UploadAuthority::finish(&self, caller: &Caller, scope: &UploadScope, parts: Vec<Part>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-server/src/lib.rs#L58) *trait*
- [`fn Recovery::recover(&mut self, store: &StoreId) -> impl Future<Output = Result<Vec<RunId>>> + Send`](../crates/tl-server/src/lib.rs#L68) *trait*
- [`fn serve_local(root: &Path, launch: tl_coord::Launch<Local>, build: tl_coord::Build, actor: tl_coord::StartActor<Local>, query: impl FnOnce() -> Result<tl_coord::QueryNode<Local>>) -> Result<()>`](../crates/tl-server/src/local.rs#L187)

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

**Types and constants** [`CatalogView`](../crates/tl-sql/src/lib.rs#L14) · [`InputSchema`](../crates/tl-sql/src/lib.rs#L25) · [`Logical`](../crates/tl-sql/src/lib.rs#L37) · [`Engine`](../crates/tl-sql/src/lib.rs#L49) · [`View`](../crates/tl-sql/src/lib.rs#L64)

**Re-exports** [`arrow_schema`](../crates/tl-sql/src/lib.rs#L86) · [`predicate_inputs`](../crates/tl-sql/src/lib.rs#L88) · [`Batches`](../crates/tl-sql/src/lib.rs#L89) · [`DataFusion`](../crates/tl-sql/src/lib.rs#L89) · [`constant_predicate`](../crates/tl-sql/src/lib.rs#L90) · [`predicate_columns`](../crates/tl-sql/src/lib.rs#L90) · [`PreparedQuery`](../crates/tl-sql/src/lib.rs#L91)

- [`fn Logical::validate_view(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L39) *trait*
- [`fn Logical::describe(&self, query: &Query, schemas: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L44) *trait*
- [`fn Engine::query<B>(&self, request: Query, views: &[CatalogView], read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static) -> impl Future<Output = Result<Self::Output>> + Send where B: Stream<Item = Result<RecordBatch>> + Send + 'static`](../crates/tl-sql/src/lib.rs#L52) *trait*
- [`fn View::view(&self, spec: &SqlSpec, inputs: Vec<(impl Into<InputSchema>, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>) -> Result<Self::Output>`](../crates/tl-sql/src/lib.rs#L67) *trait*
- [`fn validate_view(query: &str, inputs: &Map<String, Schema>) -> Result<Schema>`](../crates/tl-sql/src/lib.rs#L95)
- [`fn InputSchema::with_extensions(mut self, rows: u64, sources: Vec<(Hash, Schema)>, columns: Vec<Option<(usize, usize)>>) -> Result<Self>`](../crates/tl-sql/src/aligned.rs#L25)
- [`fn predicate_inputs(sql: &str) -> Result<Set<String>>`](../crates/tl-sql/src/bind.rs#L264)
- [`fn InputSchema::stored(fields: Schema, rows: u64, inline: &Map<usize, u64>) -> Result<Self>`](../crates/tl-sql/src/blobs.rs#L44)
- [`fn DataFusion::new(memory_bytes: usize, partitions: usize) -> Result<Self>`](../crates/tl-sql/src/engine.rs#L44)
- [`fn Batches::new(schema: SchemaRef, stream: impl Stream<Item = Result<RecordBatch>> + Send + 'static) -> Self`](../crates/tl-sql/src/engine.rs#L100)
- [`fn Batches::schema(&self) -> &SchemaRef`](../crates/tl-sql/src/engine.rs#L104)
- [`fn DataFusion::query_prepared<B>(&self, request: PreparedQuery, views: &[CatalogView], read: impl Fn(Scan<'_>) -> B + Send + Sync + 'static) -> Result<Batches> where B: Stream<Item = Result<RecordBatch>> + Send + 'static`](../crates/tl-sql/src/engine.rs#L145)
- [`fn DataFusion::filtered(&self, spec: &SqlSpec, mut inputs: Vec<(Schema, impl Stream<Item = Result<RecordBatch>> + Send + 'static)>) -> Result<Batches>`](../crates/tl-sql/src/engine.rs#L194)
- [`fn predicate_columns(path: &str, expression: &str, inputs: &Map<String, Schema>) -> Result<tl_core::Set<String>>`](../crates/tl-sql/src/schema.rs#L177)
- [`fn constant_predicate(expression: &str) -> Result<bool>`](../crates/tl-sql/src/schema.rs#L226)
- [`fn PreparedQuery::parse(request: &tl_api::Query) -> Result<Self>`](../crates/tl-sql/src/selection.rs#L17)
- [`fn PreparedQuery::tables(&self) -> impl Iterator<Item = (Option<&str>, &str)>`](../crates/tl-sql/src/selection.rs#L22)
- [`fn arrow_schema(schema: &Schema) -> Result<SchemaRef>`](../crates/tl-sql/src/types.rs#L11)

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

**Types and constants** [`ArtifactReader`](../crates/tl-store/src/lib.rs#L19) · [`ArtifactWriter`](../crates/tl-store/src/lib.rs#L25) · [`OutputFrame`](../crates/tl-store/src/lib.rs#L38) · [`AssignedStreams`](../crates/tl-store/src/lib.rs#L53) · [`PublicationStore`](../crates/tl-store/src/lib.rs#L102) · [`Reclaimer`](../crates/tl-store/src/lib.rs#L112) · [`Maintenance`](../crates/tl-store/src/lib.rs#L125) · [`References`](../crates/tl-store/src/lib.rs#L131) · [`Editable`](../crates/tl-store/src/lib.rs#L139) · [`SyncStore`](../crates/tl-store/src/lib.rs#L158)

**Re-exports** [`Catalog`](../crates/tl-store/src/lib.rs#L8) · [`CommitManifest`](../crates/tl-store/src/lib.rs#L8) · [`Edit`](../crates/tl-store/src/lib.rs#L8) · [`FailedRun`](../crates/tl-store/src/lib.rs#L8) · [`Head`](../crates/tl-store/src/lib.rs#L8) · [`PinEntry`](../crates/tl-store/src/lib.rs#L8) · [`PlanningBase`](../crates/tl-store/src/lib.rs#L8) · [`Publication`](../crates/tl-store/src/lib.rs#L8) · [`RefEdit`](../crates/tl-store/src/lib.rs#L8) · [`RefEntry`](../crates/tl-store/src/lib.rs#L8) · [`RunSelection`](../crates/tl-store/src/lib.rs#L8) · [`RunStats`](../crates/tl-store/src/lib.rs#L8) · [`Scoped`](../crates/tl-store/src/lib.rs#L8) · [`Transfer`](../crates/tl-store/src/lib.rs#L8) · [`ActorActivation`](../crates/tl-store/src/lib.rs#L185) · [`ActorCall`](../crates/tl-store/src/lib.rs#L185) · [`ActorJournal`](../crates/tl-store/src/lib.rs#L185) · [`ActorLog`](../crates/tl-store/src/lib.rs#L185) · [`DatabaseStats`](../crates/tl-store/src/lib.rs#L188) · [`Store`](../crates/tl-store/src/lib.rs#L189) · [`Blob`](../crates/tl-store/src/lib.rs#L194) · [`DenseWriter`](../crates/tl-store/src/lib.rs#L198) · [`JobAccess`](../crates/tl-store/src/lib.rs#L198) · [`JobBase`](../crates/tl-store/src/lib.rs#L198) · [`JobGrant`](../crates/tl-store/src/lib.rs#L198) · [`MapPrefix`](../crates/tl-store/src/lib.rs#L198) · [`MapStep`](../crates/tl-store/src/lib.rs#L198) · [`StagedEdit`](../crates/tl-store/src/lib.rs#L198) · [`BuildGrant`](../crates/tl-store/src/lib.rs#L199) · [`JobResult`](../crates/tl-store/src/lib.rs#L199) · [`QueryAccess`](../crates/tl-store/src/lib.rs#L199) · [`ReadSnapshot`](../crates/tl-store/src/lib.rs#L199) · [`ReadTable`](../crates/tl-store/src/lib.rs#L199) · [`RefCursor`](../crates/tl-store/src/lib.rs#L199) · [`RowLink`](../crates/tl-store/src/lib.rs#L199)

- [`fn ArtifactReader::scan(&self, request: Scan<'_>) -> Self::Stream`](../crates/tl-store/src/lib.rs#L21) *trait*
- [`fn ArtifactWriter::persist(&self, destination: Destination, batches: impl Stream<Item = Result<RecordBatch>> + Send) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-store/src/lib.rs#L28) *trait*
- [`fn AssignedStreams::loop_snapshot(&self) -> impl Future<Output = Result<Option<(u32, Map<PortId, RecordBatch>)>>> + Send`](../crates/tl-store/src/lib.rs#L55) *trait*
- [`fn AssignedStreams::seal_iteration(&self, iteration: u32, snapshot: &Map<PortId, RecordBatch>, stop: bool) -> impl Future<Output = Result<Option<Map<PortId, PortReceipt>>>> + Send`](../crates/tl-store/src/lib.rs#L57) *trait*
- [`fn AssignedStreams::loop_literal(&self, id: &tl_graph::NodeId) -> Result<RecordBatch>`](../crates/tl-store/src/lib.rs#L64) *trait*
- [`fn AssignedStreams::selection_input(&self, actions: &[tl_work::SliceAction], projection: &[usize]) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>>`](../crates/tl-store/src/lib.rs#L66) *trait*
- [`fn AssignedStreams::select(&mut self, decisions: futures::stream::BoxStream<'_, Result<Vec<i8>>>) -> impl Future<Output = Result<tl_work::ChangedUnit>> + Send`](../crates/tl-store/src/lib.rs#L73) *trait*
- [`fn AssignedStreams::actor_state(&self, actor: &tl_graph::ActorId, execution: &str) -> impl Future<Output = Result<Vec<u8>>> + Send`](../crates/tl-store/src/lib.rs#L79) *trait*
- [`fn AssignedStreams::actor_states(&self, scopes: u64, states: Vec<u8>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-store/src/lib.rs#L85) *trait*
- [`fn AssignedStreams::persist_outputs(&self, unit: UnitKey, frames: impl Stream<Item = Result<OutputFrame>> + Send) -> impl Future<Output = Result<Map<PortId, PortReceipt>>> + Send`](../crates/tl-store/src/lib.rs#L86) *trait*
- [`fn AssignedStreams::input(&self, slot: &str, unit: &tl_work::UnitKey) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>>`](../crates/tl-store/src/lib.rs#L91) *trait*
- [`fn AssignedStreams::literal(&self, destination: Destination) -> impl Future<Output = Result<PortReceipt>> + Send`](../crates/tl-store/src/lib.rs#L96) *trait*
- [`fn PublicationStore::publish(&self, head: Head, manifest: CommitManifest) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-store/src/lib.rs#L103) *trait*
- [`fn Reclaimer::tombstone(&mut self, expected_epoch: u64, artifacts: &Set<ArtifactId>) -> impl Future<Output = Result<Self::Tombstone>> + Send`](../crates/tl-store/src/lib.rs#L114) *trait*
- [`fn Reclaimer::delete(&mut self, committed: Self::Tombstone) -> impl Future<Output = Result<u64>> + Send`](../crates/tl-store/src/lib.rs#L120) *trait*
- [`fn Maintenance::inventory(&self) -> impl Future<Output = Result<LiveObjectGraph>> + Send`](../crates/tl-store/src/lib.rs#L127) *trait*
- [`fn Maintenance::exclusive(&self, expected_epoch: u64) -> impl Future<Output = Result<Self::Owner>> + Send`](../crates/tl-store/src/lib.rs#L128) *trait*
- [`fn References::resolve(&self, reference: &str) -> impl Future<Output = Result<CommitManifest>> + Send`](../crates/tl-store/src/lib.rs#L132) *trait*
- [`fn References::pins(&self) -> impl Future<Output = Result<Vec<PinEntry>>> + Send`](../crates/tl-store/src/lib.rs#L133) *trait*
- [`fn References::refs(&self, cursor: &mut RefCursor) -> Result<Option<Map<String, RefEntry>>>`](../crates/tl-store/src/lib.rs#L134) *trait*
- [`fn References::edit_ref(&self, edit: RefEdit) -> impl Future<Output = Result<Option<CommitId>>> + Send`](../crates/tl-store/src/lib.rs#L136) *trait*
- [`fn Editable::stage_edit(&self, head: Head, target: TargetPort, schema: tl_graph::Schema, change: Edit<impl Stream<Item = Result<RecordBatch>> + Send>) -> impl Future<Output = Result<StagedEdit>> + Send`](../crates/tl-store/src/lib.rs#L141) *trait*
- [`fn Editable::publish_edit(&self, edit: StagedEdit, source: tl_run::GitRun) -> Result<CommitId>`](../crates/tl-store/src/lib.rs#L148) *trait*
- [`fn Editable::edit(&self, head: Head, table: TargetPort, change: Edit<RecordBatch>) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-store/src/lib.rs#L150) *trait*
- [`fn SyncStore::fetch(&self, store: &StoreId, reference: &str) -> impl Future<Output = Result<RefEntry>> + Send`](../crates/tl-store/src/lib.rs#L160) *trait*
- [`fn SyncStore::pull(&self, transfer: Transfer) -> impl Future<Output = Result<CommitId>> + Send`](../crates/tl-store/src/lib.rs#L161) *trait*
- [`fn SyncStore::plan_push(&self, head: &Head, manifest: &CommitManifest) -> impl Future<Output = Result<Transfer>> + Send`](../crates/tl-store/src/lib.rs#L162) *trait*
- [`fn SyncStore::commit_push(&self, head: Head, transfer: Transfer) -> impl Future<Output = Result<Publication>> + Send`](../crates/tl-store/src/lib.rs#L167) *trait*
- [`async fn apply_gc(store: &impl Maintenance, plan: GcPlan) -> Result<Reclaimed>`](../crates/tl-store/src/lib.rs#L173)
- [`fn ActorJournal::next(&self) -> u64`](../crates/tl-store/src/actor/service.rs#L14) *trait*
- [`fn ActorJournal::end_replay(&mut self)`](../crates/tl-store/src/actor/service.rs#L15) *trait*
- [`fn ActorJournal::resume(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send`](../crates/tl-store/src/actor/service.rs#L16) *trait*
- [`fn ActorJournal::seal(&mut self, start: u64, initial: &[u8], calls: &[ActorCall]) -> impl Future<Output = Result<()>> + Send`](../crates/tl-store/src/actor/service.rs#L17) *trait*
- [`fn ActorJournal::lookup(&mut self, seq: u64, request: &[u8]) -> impl Future<Output = Result<Option<(u8, Vec<u8>)>>> + Send`](../crates/tl-store/src/actor/service.rs#L23) *trait*
- [`fn ActorActivation::into_parts(self) -> (Arc<T>, ActorLog<S>)`](../crates/tl-store/src/actor/service.rs#L60)
- [`fn Store::bind_actor<T>(&self, assignment: Arc<T>, log: ActorLog<S>) -> Result<ActorActivation<S, T>>`](../crates/tl-store/src/actor/service.rs#L68)
- [`fn ActorLog::cancellation(&self) -> tokio::sync::watch::Receiver<bool>`](../crates/tl-store/src/actor/service.rs#L112)
- [`fn ActorLog::permits(&self, actor: &str, run: &str, store: &tl_run::StoreId, owner_term: u64, authorization: &str, epoch: u64) -> bool`](../crates/tl-store/src/actor/service.rs#L118)
- [`fn Store::grant_actor(&self, caller: &Caller, head: &Head, actor: &str, lifetime: &str, source: &Preview, run: &str) -> Result<ActorLog<S>> where Self: Clone`](../crates/tl-store/src/actor/service.rs#L148)
- [`fn Store::evict(&self, execution: &str, port: &str, epoch: u64) -> Result<()>`](../crates/tl-store/src/availability.rs#L126)
- [`async fn Store::sweep(&self, owner: &mut (impl ObjectDeleter + Send)) -> Result<u64>`](../crates/tl-store/src/availability.rs#L142)
- [`async fn Store::recover_uploads(&self, after: &str) -> Result<Option<String>>`](../crates/tl-store/src/availability.rs#L168)
- [`async fn Store::blobs(&self, values: &[Bytes]) -> Result<Vec<Blob>>`](../crates/tl-store/src/blobs.rs#L87)
- [`async fn Store::read_blob(&self, blob: &Blob) -> Result<Bytes>`](../crates/tl-store/src/blobs.rs#L190)
- [`async fn Store::blob_range(&self, blob: &Blob, range: std::ops::Range<u64>) -> Result<Bytes>`](../crates/tl-store/src/blobs.rs#L197)
- [`fn PlanningBase::head(&self, branch: String) -> Head`](../crates/tl-store/src/catalog.rs#L98)
- [`fn PlanningBase::snapshot(&self) -> BaseSnapshot<'_>`](../crates/tl-store/src/catalog.rs#L109)
- [`fn Scoped::store(&self) -> &StoreId`](../crates/tl-store/src/catalog.rs#L127) *trait*
- [`fn Catalog::base(&self, caller: &Caller, branch: &str, from: Option<&str>, retry: Option<&RunId>, selected: &Set<NodeId>) -> impl Future<Output = Result<PlanningBase>> + Send`](../crates/tl-store/src/catalog.rs#L136) *trait*
- [`fn Catalog::load_selected(&self, base: &mut PlanningBase, ids: &Set<NodeId>) -> impl Future<Output = Result<()>> + Send`](../crates/tl-store/src/catalog.rs#L145) *trait*
- [`fn Catalog::probe(&self, base: &PlanningBase, spec: &ProbeSpec) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send`](../crates/tl-store/src/catalog.rs#L152) *trait*
- [`fn JobAccess::subscribe(sources: &mut [(&mut Self, &JobGrant)], children: &[&OpNode], deferred: bool) -> Result<Vec<JobBase<'static>>>`](../crates/tl-store/src/data/assignment/peer.rs#L71)
- [`fn JobGrant::bind_parents(&mut self, producers: &[tl_graph::NodeId], dependencies: &str, open: &UnitKey, closed: &UnitKey) -> Result<()>`](../crates/tl-store/src/data/assignment/peer.rs#L238)
- [`fn JobAccess::capture_positions(&self, driver: &str, source: &str, limit: usize) -> Result<Option<Vec<u64>>>`](../crates/tl-store/src/data/assignment/read.rs#L6)
- [`fn JobAccess::fields(&self) -> Result<Map<SlotKey, Field>>`](../crates/tl-store/src/data/assignment/read.rs#L14)
- [`fn Store::grant_job<'a>(&self, head: &Head, run: &str, node: &OpNode, unit: &UnitKey, inputs: impl Fn(&str) -> Option<&'a ResolvedTable>, base: Option<JobBase<'_>>) -> Result<(JobGrant, JobAccess<S>)> where Self: Clone`](../crates/tl-store/src/data/assignment.rs#L110)
- [`fn JobAccess::coverage(&self, scopes: u64) -> Result<Coverage>`](../crates/tl-store/src/data/assignment.rs#L278)
- [`fn Store::row_ids(&self, root: &str, block: u64) -> Result<Vec<u64>>`](../crates/tl-store/src/data/edits.rs#L45)
- [`async fn Store::replace_column(&self, root: &TableRoot, block: u64, column: usize, positions: &[u64], values: &ArrayRef) -> Result<TableRoot>`](../crates/tl-store/src/data/edits.rs#L192)
- [`fn Store::inspection_page(&self, root: &TableRoot, block: u64, position: Option<u64>) -> Result<(Range<u64>, u64)>`](../crates/tl-store/src/data/inspection.rs#L32)
- [`async fn Store::ingest(&self, id: &LineageId, schema: &Schema, batch: &RecordBatch) -> Result<TableRoot>`](../crates/tl-store/src/data/mod.rs#L239)
- [`async fn Store::aligned(&self, parent: &TableRoot, schema: &Schema, batch: &RecordBatch) -> Result<TableRoot>`](../crates/tl-store/src/data/mod.rs#L242)
- [`async fn Store::compact(&self, root: &str, index: u64) -> Result<()>`](../crates/tl-store/src/data/reader.rs#L174)
- [`fn Store::map_step(&self, index: &WorkIndex, previous: Option<Box<MapPrefix>>) -> Result<MapStep>`](../crates/tl-store/src/data/step.rs#L35)
- [`fn MapStep::change(&self) -> &ChangedUnit`](../crates/tl-store/src/data/step.rs#L48)
- [`fn Store::dense_writer(&self, run: &str, destination: &Destination, schema: Schema, rows: u64) -> Result<DenseWriter<'_, S>>`](../crates/tl-store/src/data/writer.rs#L127)
- [`fn Store::put_source(&self, head: &Head, id: &NodeId, root: &TableRoot) -> Result<CommitId>`](../crates/tl-store/src/history/mod.rs#L142)
- [`fn Store::snapshot(&self, reference: &str) -> Result<CommitManifest>`](../crates/tl-store/src/history/mod.rs#L236)
- [`fn BuildGrant::accept(self, events: impl FnOnce(u64) -> Result<ArtifactId>) -> Result<ArtifactId>`](../crates/tl-store/src/history/observation.rs#L17)
- [`fn Store::grant_build(&self, head: &crate::Head, run: &str) -> Result<BuildGrant<S>> where Self: Clone`](../crates/tl-store/src/history/observation.rs#L30)
- [`fn Store::latest_run(&self, branch: &str) -> Result<RunId>`](../crates/tl-store/src/history/observation.rs#L44)
- [`fn Store::run_outcome(&self, id: &str) -> Result<(Publication, CommitManifest)>`](../crates/tl-store/src/history/observation.rs#L52)
- [`fn Store::history_page(&self, branch: &str, start: Option<&str>, limit: usize) -> Result<Vec<CommitManifest>>`](../crates/tl-store/src/history/observation.rs#L69)
- [`fn Store::checkpoint(&self, run_id: &str, progress: &Recovery) -> Result<()>`](../crates/tl-store/src/history/publication.rs#L99)
- [`fn Store::publish_cached(&self, head: Head, seed: Option<CommitId>, manifest: CommitManifest) -> Result<Publication>`](../crates/tl-store/src/history/publication.rs#L143)
- [`fn ReadSnapshot::base(&self) -> &PlanningBase`](../crates/tl-store/src/history/reads.rs#L33)
- [`fn Store::read_branch(&self, branch: &str) -> Result<ReadSnapshot>`](../crates/tl-store/src/history/reads.rs#L51)
- [`fn Store::read_at(&self, branch: &str, revision: Option<&str>, live: bool) -> Result<ReadSnapshot>`](../crates/tl-store/src/history/reads.rs#L55)
- [`fn Store::read_tables(&self, snapshot: &ReadSnapshot, selected: &Set<NodeId>) -> Result<Map<(NodeId, String), ReadTable>>`](../crates/tl-store/src/history/reads.rs#L94)
- [`fn QueryAccess::bound_reads(&mut self, blocks: Option<std::ops::Range<u64>>)`](../crates/tl-store/src/history/reads.rs#L185)
- [`fn QueryAccess::tables(&self) -> &Map<(NodeId, String), ReadTable>`](../crates/tl-store/src/history/reads.rs#L188)
- [`fn Store::query_access(self, snapshot: Arc<ReadSnapshot>, selected: &Set<(NodeId, String)>) -> Result<QueryAccess<S>>`](../crates/tl-store/src/history/reads.rs#L216)
- [`fn Store::recover_local_runs(&self) -> Result<u64>`](../crates/tl-store/src/history/recovery.rs#L42)
- [`fn Store::failed_run(&self, branch: &str, id: Option<&str>) -> Result<crate::FailedRun>`](../crates/tl-store/src/history/retry.rs#L45)
- [`fn Store::begin_run(&self, head: &Head, git: &GitRun, seed: Option<CommitId>, plan: Option<(&str, usize)>) -> Result<()>`](../crates/tl-store/src/history/retry.rs#L85)
- [`fn Store::admit_run(&self, head: &Head, git: &GitRun, seed: Option<CommitId>, stats: RunStats, selection: &RunSelection) -> Result<()>`](../crates/tl-store/src/history/retry.rs#L97)
- [`fn Store::seal(&self, node: &OpNode, dependencies: &str, ports: Map<PortId, TableRoot>, scopes: u64) -> Result<Completion>`](../crates/tl-store/src/history/seal.rs#L19)
- [`fn Store::seal_job(&self, node: &OpNode, mut grant: JobGrant, accept: impl FnOnce(u64) -> Result<UnitReceipt>) -> Result<JobResult>`](../crates/tl-store/src/history/seal.rs#L32)
- [`fn QueryAccess::row_lineage(&self, row: &(NodeId, String), block: u64, position: u64, graph: &DesiredGraph) -> Result<Vec<RowLink>>`](../crates/tl-store/src/history/trace.rs#L28)
- [`fn Store::create(directory: impl AsRef<Path>, objects: S) -> Result<Self>`](../crates/tl-store/src/owner.rs#L53)
- [`fn Store::open(directory: impl AsRef<Path>, objects: S) -> Result<Self>`](../crates/tl-store/src/owner.rs#L58)
- [`fn Store::set_operation_policies(&mut self, policies: Map<Hash, tl_catalog::OperationPolicy>) -> Result<()>`](../crates/tl-store/src/owner.rs#L99)
- [`fn Store::stats(&self) -> DatabaseStats`](../crates/tl-store/src/owner.rs#L134)
- [`fn Store::head(&self, branch: &str) -> Result<Head>`](../crates/tl-store/src/owner.rs#L137)
- [`fn Store::traffic(&self) -> tl_storage::Traffic`](../crates/tl-store/src/owner.rs#L187)
- [`fn Store::revoke(&mut self) -> Result<()>`](../crates/tl-store/src/owner.rs#L193)
- [`fn Store::index_changes(&self, units: impl IntoIterator<Item = (UnitKey, Vec<u64>)>) -> Result<WorkIndex>`](../crates/tl-store/src/selections.rs#L117)
- [`fn Store::changes(&self, index: &WorkIndex, start: u64, limit: usize) -> Result<Vec<ChangedUnit>>`](../crates/tl-store/src/selections.rs#L120)
- [`fn Store::positions(&self, index: &WorkIndex, unit: u64, page: u64) -> Result<Vec<u64>>`](../crates/tl-store/src/selections.rs#L137)

## tl-work
Logical units, stage descriptions and receipts. Data only. No storage or worker handles. [Source](../crates/tl-work/src/lib.rs) · [Map](#crate-dependencies)

**Types and constants** [`BucketKey`](../crates/tl-work/src/lib.rs#L9) · [`UnitKey`](../crates/tl-work/src/lib.rs#L12) · [`ChunkVersion`](../crates/tl-work/src/lib.rs#L19) · [`RefreshOverlay`](../crates/tl-work/src/lib.rs#L30) · [`CheckpointRef`](../crates/tl-work/src/lib.rs#L36) · [`Cursor`](../crates/tl-work/src/lib.rs#L51) · [`WorkKind`](../crates/tl-work/src/lib.rs#L59) · [`WorkVolume`](../crates/tl-work/src/lib.rs#L73) · [`MaskSpec`](../crates/tl-work/src/lib.rs#L78) · [`SliceAction`](../crates/tl-work/src/lib.rs#L90) · [`RowFilter`](../crates/tl-work/src/lib.rs#L96) · [`StageWork`](../crates/tl-work/src/lib.rs#L107) · [`TelemetrySnapshot`](../crates/tl-work/src/lib.rs#L121) · [`UnitReceipt`](../crates/tl-work/src/lib.rs#L138) · [`PortReceipt`](../crates/tl-work/src/lib.rs#L150) · [`Coverage`](../crates/tl-work/src/lib.rs#L162) · [`ChangedUnit`](../crates/tl-work/src/lib.rs#L175) · [`WorkIndex`](../crates/tl-work/src/lib.rs#L185) · [`Scan`](../crates/tl-work/src/lib.rs#L192) · [`Destination`](../crates/tl-work/src/lib.rs#L201) · [`UnitPage`](../crates/tl-work/src/lib.rs#L209) · [`ValuePolicy`](../crates/tl-work/src/lib.rs#L220) · [`ValueMode`](../crates/tl-work/src/lib.rs#L226)

- [`fn TelemetrySnapshot::break_even_days(&self, storage_usd_per_gb_day: f64) -> f64`](../crates/tl-work/src/lib.rs#L128)
- [`fn WorkIndex::valid(&self) -> bool`](../crates/tl-work/src/proof.rs#L8)
- [`fn Coverage::sealed(&self) -> bool`](../crates/tl-work/src/proof.rs#L21)
- [`fn Coverage::matches(&self, op: &OpNode, mut rows: impl Iterator<Item = u64>) -> bool`](../crates/tl-work/src/proof.rs#L25)
- [`fn PortReceipt::needs_blob_root(schema: &Schema, rows: u64) -> bool`](../crates/tl-work/src/proof.rs#L65)
- [`fn UnitReceipt::matches(&self, op: &OpNode, attempt: u64) -> bool`](../crates/tl-work/src/proof.rs#L72)
- [`fn CheckpointRef::matches(&self, op: &OpNode, attempt: u64) -> bool`](../crates/tl-work/src/proof.rs#L97)
- [`fn CheckpointRef::advances(&self, old: &Self) -> bool`](../crates/tl-work/src/proof.rs#L110)
- [`fn UnitKey::matches(&self, op: &OpNode) -> bool`](../crates/tl-work/src/proof.rs#L136)
- [`fn UnitKey::key(&self) -> &str`](../crates/tl-work/src/proof.rs#L152)
- [`fn Destination::matches(&self, receipt: &UnitReceipt) -> bool`](../crates/tl-work/src/proof.rs#L161)
