//! Exercise the real assembly, compiler, planner and coordinator. Only the
//! unimplemented providers and scheduler are supplied by this test.
mod maintenance;
#[path = "../../../tl-lang/tests/fixtures/numbers.rs"]
mod pipeline;
mod streams;
use std::sync::Arc;
use tl_api::Permission;
use tl_api::Query;
use tl_catalog::{InputSnapshots, ProbeResult, ProbeSpec};
use tl_coord::{Coordinator, Decision, Fact, Placement, RunRequest, RunScope, Scheduler};
use tl_core::{Error, Map, Result};
use tl_graph::{ComputeShape, Field, Schema, TypeSpec};
use tl_job::{Capacity, Dispatch, Heartbeat, JobAssignment, JobTask, Lease, WorkerEvents, WorkerId};
use tl_lang::{Frontend, SqlLogicalValidator};
use tl_net::PeerTicket;
use tl_node::ComputeHost;
use tl_plan::{ExecutionPlan, PlanRequest};
use tl_run::{Caller, GitRevision, GitRun, StoreId};
use tl_server::{Ask, Authorized, Credential, Registry};
use tl_source::InMemoryVfs;
use tl_sql::Logical;
use tl_store::{Catalog, CommitManifest, PlanningBase};

#[path = "../../../tl-catalog/tests/support/snapshot.rs"]
mod snapshot;

#[path = "../../../tl-node/tests/support/mod.rs"]
mod support;
use support::{Calls, ready};

fn project<C: Catalog, D: Dispatch>(
    store: StoreId,
    catalog: C,
    workers: D,
    sql: impl Logical,
) -> (Coordinator<C, D>, Frontend<impl SqlLogicalValidator>) {
    let compiler =
        Frontend::new(move |query: &str, inputs: &Map<String, Schema>| sql.validate_view(query, inputs));
    (Coordinator::new(store, catalog, workers), compiler)
}

#[derive(Clone)]
struct Metadata {
    id: StoreId,
    calls: Calls,
    manifest: Arc<CommitManifest>,
    destination: Option<String>,
}

impl Metadata {
    fn new(calls: &Calls) -> Self {
        let manifest = CommitManifest {
            id: "base-1".into(),
            branch: "main".into(),
            nodes: snapshot::nodes(false),
            targets: vec![tl_graph::TargetPort {
                node: tl_graph::LineageId(snapshot::OUTPUT.into()),
                port: None,
            }],
            ..Default::default()
        };
        Self {
            id: caller().store,
            calls: calls.clone(),
            destination: Some(manifest.id.clone()),
            manifest: Arc::new(manifest),
        }
    }
}

impl tl_pack::Scoped for Metadata {
    fn store(&self) -> &StoreId {
        &self.id
    }
}

impl Catalog for Metadata {
    async fn base(
        &self,
        principal: &tl_run::Caller,
        branch: &str,
        from: Option<&str>,
        retry: Option<&String>,
        selected: &tl_core::Set<tl_graph::NodeId>,
    ) -> Result<PlanningBase> {
        self.calls.record("base");
        assert_eq!(selected.len(), 2);
        assert_eq!((branch, retry), ("main", None));
        assert!(matches!(from, None | Some("seed")));
        Ok(PlanningBase {
            local_origins: Default::default(),
            manifest: self.manifest.clone(),
            authorization: principal.principal.clone(),
            destination: self.destination.clone(),
            generation: 9,
            owner_term: 2,
            eviction_epoch: 3,
            downloads: Default::default(),
            imports: Map::new(),
            pricing: Default::default(),
        })
    }

    async fn load_selected(&self, _: &mut PlanningBase, _: &tl_core::Set<tl_graph::NodeId>) -> Result<()> {
        panic!("no additional KEEP bindings in this fixture")
    }

    async fn probe(&self, base: &PlanningBase, spec: &ProbeSpec) -> Result<(ProbeResult, InputSnapshots)> {
        self.calls.record("probe");
        assert!(Arc::ptr_eq(&self.manifest, &base.manifest));
        assert_eq!(spec.nodes.len(), 2);
        assert_eq!(
            spec.roots.len(),
            spec.nodes.iter().filter(|n| self.manifest.nodes.contains_key(*n)).count()
        );
        Ok((catalog::sealed(spec, &base.manifest.nodes, 3), Map::new()))
    }
}

struct Types(Calls);
impl Logical for Types {
    fn validate_view(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
        self.0.record("validate");
        assert!(query.contains("value + 1.5"));
        assert_eq!(inputs["$in0"][0].ty, TypeSpec::Int);
        Ok(vec![Field::new("x", TypeSpec::Float)])
    }
    fn describe(&self, _: &Query, _: &Map<String, Schema>) -> Result<Schema> {
        panic!("no interactive queries during compilation")
    }
}

struct Local(Calls);
impl Dispatch for Local {
    async fn assign(&self, _: JobAssignment) -> Result<()> {
        self.0.record("local");
        Ok(())
    }
    async fn cancel(&self, _: &Lease) -> Result<()> {
        self.0.record("cancel");
        Ok(())
    }
}
impl WorkerEvents for Calls {
    async fn heartbeat(&self, capabilities: Heartbeat) -> Result<()> {
        assert_eq!(capabilities.worker.0, "node-a");
        self.record("heartbeat");
        Ok(())
    }
    async fn report(&self, _: tl_job::JobEvent) -> Result<()> {
        panic!("unexpected worker event")
    }
}

impl ComputeHost for Local {
    fn bind(&mut self, _: impl WorkerEvents + 'static) -> Result<()> {
        self.0.record("bind");
        Ok(())
    }
    fn capabilities(&self) -> Heartbeat {
        self.0.record("capabilities");
        Heartbeat {
            worker: WorkerId("node-a".into()),
            region: "local".into(),
            labels: Default::default(),
            abi: "linux".into(),
            free: Capacity::default(),
            warm_ops: Default::default(),
            warm_artifacts: Default::default(),
            peer_addr: String::new(),
            can_build_rust: false,
        }
    }
    async fn connect_peer(&self, _: PeerTicket<WorkerId>) -> Result<()> {
        panic!("planning must not contact a peer")
    }
}

struct Joined(Calls);
impl Dispatch for Joined {
    async fn assign(&self, _: JobAssignment) -> Result<()> {
        self.0.record("joined");
        Ok(())
    }
    async fn cancel(&self, _: &Lease) -> Result<()> {
        self.0.record("cancel");
        Ok(())
    }
}

struct Hosted(Coordinator<Metadata, Joined>);
impl Registry for Hosted {
    type Owner = Coordinator<Metadata, Joined>;
    fn authorize(
        &self,
        credential: &Credential,
        store: &StoreId,
        ask: Ask<'_>,
    ) -> Result<Authorized<'_, Self::Owner>> {
        if credential.0 != "valid" || store != self.0.store() || !matches!(ask, Ask::Whole([Permission::Run]))
        {
            return Err(Error::PermissionDenied("denied".into()));
        }
        Ok((&self.0, caller()))
    }
}

struct Observed {
    plan: ExecutionPlan,
}

impl Scheduler for Observed {
    fn start(plan: ExecutionPlan, _: &RunScope) -> Result<(Self, Vec<Decision>)> {
        Ok((Self { plan }, vec![]))
    }
    fn select_node(_: &Placement, _: &[Heartbeat]) -> Option<WorkerId> {
        panic!("no placement during planning")
    }
    fn transition(&mut self, _: Fact) -> Result<Vec<Decision>> {
        panic!("no asynchronous events during admission")
    }
}

fn caller() -> Caller {
    Caller::unlimited("user", StoreId("demo".into()))
}

fn request(compiler: &mut Frontend<impl SqlLogicalValidator>) -> Result<PlanRequest> {
    let compiled = compiler.compile(&pipeline::sources())?;
    PlanRequest::bind(compiled, &["main.tlane:result".into()], "main".into(), None, None)
}

fn exercise(
    owner: &Coordinator<Metadata, impl Dispatch>,
    caller: &Caller,
    compiler: &mut Frontend<impl SqlLogicalValidator>,
    calls: &Calls,
) -> Result<String> {
    let mut plan = request(compiler)?;
    let summary = ready(owner.plan(caller, &plan))?;
    assert_eq!(summary.report.cached, 2);
    calls.expect(&["base", "probe"]);
    plan.expected_plan_hash = Some(summary.plan_hash.clone());
    let source = GitRun { run_id: "new-run".into(), git_sha: "b".repeat(40), ..Default::default() };
    let (started, _) = ready(owner.start_run::<Observed>(caller, RunRequest { source, plan }, 123))?;
    assert_eq!(started.scheduler.plan.plan_hash, summary.plan_hash);
    assert!(started.scheduler.plan.stages.is_empty());
    assert_eq!(started.scope().head.eviction_epoch, 3);
    assert_eq!(started.scope().head.generation, 9);
    assert_eq!(started.scope().head.owner_term, 2);
    assert_eq!(started.scope().head.expected.as_deref(), Some("base-1"));
    assert_eq!(started.scope().source.run_id, "new-run");
    calls.expect(&["base", "probe"]);
    Ok(summary.plan_hash)
}

#[test]
fn same_owner_path_for_local_and_hosted_projects() -> Result<()> {
    let calls = Calls::default();
    let user = caller();
    let host = ready(tl_node::bind(Local(calls.clone()), calls.clone()))?;
    calls.expect(&["bind", "capabilities", "heartbeat"]);
    let (local, mut frontend) =
        project(user.store.clone(), Metadata::new(&calls), host, Types(calls.clone()));
    let local_hash = exercise(&local, &user, &mut frontend, &calls)?;
    let (owner, mut frontend) =
        project(user.store.clone(), Metadata::new(&calls), Joined(calls.clone()), Types(calls.clone()));
    let server = Hosted(owner);
    assert!(
        server.authorize(&Credential("bad".into()), &user.store, Ask::Whole(&[Permission::Run])).is_err()
    );
    calls.expect(&[]);
    let (remote, caller) =
        server.authorize(&Credential("valid".into()), &user.store, Ask::Whole(&[Permission::Run]))?;
    assert!(std::ptr::eq(remote, &server.0));
    assert_eq!(local_hash, exercise(remote, &caller, &mut frontend, &calls)?);
    dispatch_expand(&local, &user)?;
    dispatch_expand(remote, &caller)?;
    calls.expect(&["base", "probe", "local", "cancel", "base", "probe", "joined", "cancel"]);
    Ok(())
}

#[test]
fn admission_rejects_bad_store_revision_and_stale_hash() -> Result<()> {
    let calls = Calls::default();
    let user = caller();
    let (owner, mut frontend) =
        project(user.store.clone(), Metadata::new(&calls), Local(calls.clone()), Types(calls.clone()));
    let mut plan = request(&mut frontend)?;
    let other = Caller { store: StoreId("other".into()), ..caller() };
    assert!(matches!(ready(owner.plan(&other, &plan)), Err(Error::PermissionDenied(_))));
    let source = GitRun { run_id: "run".into(), git_sha: "main".into(), ..Default::default() };
    let invalid = RunRequest { source: source.clone(), plan: plan.clone() };
    assert!(ready(owner.start_run::<Observed>(&user, invalid, 0)).is_err());
    calls.expect(&[]);
    plan.expected_plan_hash = Some("old".into());
    let source = GitRun { git_sha: "c".repeat(40), ..source };
    let run = RunRequest { source, plan };
    assert!(matches!(ready(owner.start_run::<Observed>(&user, run, 0)), Err(Error::PlanStale)));
    calls.expect(&["base", "probe"]);
    Ok(())
}

#[test]
fn compiler_can_request_schema_inference_without_store_access() -> Result<()> {
    let calls = Calls::default();
    let (_, mut frontend) =
        project(caller().store, Metadata::new(&calls), Local(calls.clone()), Types(calls.clone()));
    let mut files = InMemoryVfs::default();
    files.add("main.tlane", "let a=[1] let b=sql`SELECT value + 1.5 AS x FROM ${a}`");
    let names = frontend.compile(&files)?.names;
    assert_eq!(names.tables["main.tlane:b"].schema[0].ty, TypeSpec::Float);
    calls.expect(&["validate"]);
    Ok(())
}

#[test]
fn node_binds_events_before_advertising_capacity() -> Result<()> {
    let calls = Calls::default();
    let node = ready(tl_node::bind(Local(calls.clone()), calls.clone()))?;
    ready(node.assign(assignment(ComputeShape::Expand1ToN)))?;
    calls.expect(&["bind", "capabilities", "heartbeat", "local"]);
    Ok(())
}

fn dispatch_expand(owner: &Coordinator<Metadata, impl Dispatch>, user: &Caller) -> Result<()> {
    let job = assignment(ComputeShape::Expand1ToN);
    let JobTask::Execute(work) = &job.task else { panic!() };
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&pipeline::sources())?;
    let plan = PlanRequest::bind(compiled, &["main.tlane:expanded".into()], "main".into(), None, None)?;
    let source =
        GitRun { run_id: job.lease.run.clone(), git_sha: job.git_sha.as_str().into(), ..Default::default() };
    let (run, _) = ready(owner.start_run::<Observed>(user, RunRequest { source, plan }, 123))?;
    assert_eq!(run.scheduler.plan.stages.last().unwrap().node_id, work.stage.node_id);
    for change in 0..4 {
        let mut bad = job.clone();
        match change {
            0 => bad.lease.store = StoreId("another".into()),
            1 => bad.lease.run.push_str("-other"),
            2 => bad.lease.eviction_epoch += 1,
            _ => bad.git_sha = GitRevision::parse(&"c".repeat(40))?,
        }
        if change != 3 {
            assert!(matches!(ready(run.cancel(&bad.lease)), Err(Error::PermissionDenied(_))));
        }
        assert!(matches!(ready(run.dispatch(bad)), Err(Error::PermissionDenied(_))));
    }
    ready(run.dispatch(job.clone()))?;
    ready(run.cancel(&job.lease))
}

#[test]
fn cached_run_keeps_the_seed_and_fences_the_destination() -> Result<()> {
    let calls = Calls::default();
    let user = caller();
    let owner = |destination: Option<String>| {
        let metadata = Metadata { destination, ..Metadata::new(&calls) };
        project(user.store.clone(), metadata, Joined(calls.clone()), Types(calls.clone()))
    };
    let (new_branch, mut compiler) = owner(None);
    let mut plan = request(&mut compiler)?;
    plan.from_ref = Some("seed".into());
    let source = GitRun { run_id: "run".into(), git_sha: "a".repeat(40), ..Default::default() };
    let hash = ready(new_branch.plan(&user, &plan))?.plan_hash;
    plan.expected_plan_hash = Some(hash);
    let req = RunRequest { source: source.clone(), plan: plan.clone() };
    let (run, _) = ready(new_branch.start_run::<Observed>(&user, req, 123))?;
    assert_eq!(run.base.manifest.id, "base-1");
    assert_eq!(run.scope().head.expected, None);
    assert!(run.scheduler.plan.stages.is_empty());
    let (advanced, _) = owner(Some("created".into()));
    let changed = RunRequest { source, plan };
    assert!(matches!(ready(advanced.start_run::<Observed>(&user, changed, 124)), Err(Error::PlanStale)));
    calls.expect(&["base", "probe", "base", "probe", "base", "probe"]);
    Ok(())
}

#[path = "../../../tl-catalog/tests/support/mod.rs"]
mod catalog;

#[path = "../../../tl-job/tests/assignment/mod.rs"]
mod assignment;
use assignment::{assignment, branch::numbers};
