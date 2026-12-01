//! Jobs: submitting a planned graph (`facts::plan`) as leases, the job state machine, and the
//! in-memory states that `wait` reads. A refusal is a typed `PlanError`, so callers raise it as a
//! planning error; no job row exists for it.
//!
//! States: queued → running → succeeded, partial, failed or cancelled; terminal states never
//! change. An op whose every row failed fails the job; some failed rows make it partial. A job
//! record that cannot be stored fails the job, and `wait` reports why.

use crate::blocks::IdGrant;
use crate::{Run, Shared, facts, preflight};
use fg_logic::ir::{LeaseIr, Name, Node};
use fg_logic::refuse::PlanError;
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::{Args, File, Job, JobState, Recipe, TableKind, Time};
use fg_model::rpc::{Submit, WorkerDef};
use fg_model::wire::{Lease, Work};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;
use tokio::sync::watch;

/// Terminal states kept in memory for `wait`; older ones are read from the catalog.
const KEPT: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    #[error(transparent)]
    Plan(#[from] PlanError),
    /// Another running job defines the column `table.column` with other code.
    #[error("{column} is defined differently by running job {job}")]
    RecipeConflict { column: String, job: JobId },
    #[error(transparent)]
    Fault(#[from] Error),
}

#[derive(Debug)]
pub enum Event {
    Start,
    /// The job's leases ended; the rows done and failed of each op.
    End(Vec<Count>),
    Fail(String),
    Cancel,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Count {
    pub done: u64,
    /// Cells whose value is a hit: an entry referring to another run's.
    pub cached: u64,
    pub failed: u64,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Status {
    pub state: JobState,
    /// Why a job failed outside its rows.
    pub reason: Option<String>,
}

pub fn terminal(s: JobState) -> bool {
    !matches!(s, JobState::Queued | JobState::Running)
}

pub fn next(state: JobState, event: &Event) -> JobState {
    use JobState::*;
    match (state, event) {
        (s, _) if terminal(s) => s,
        (Queued, Event::Start) => Running,
        (Running, Event::End(ops)) if ops.iter().any(|c| c.failed > 0 && c.done == 0) => Failed,
        (Running, Event::End(ops)) if ops.iter().any(|c| c.failed > 0) => Partial,
        (Running, Event::End(_)) => Succeeded,
        (_, Event::Fail(_)) => Failed,
        (_, Event::Cancel) => Cancelled,
        (s, _) => s,
    }
}

/// Running jobs and the latest terminal ones.
#[derive(Default)]
pub struct Jobs(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    states: HashMap<JobId, watch::Sender<Status>>,
    ended: VecDeque<JobId>,
}

impl Jobs {
    pub fn begin(&self, job: JobId) {
        let status = Status { state: JobState::Running, reason: None };
        self.0.lock().unwrap().states.insert(job, watch::channel(status).0);
    }

    /// Ends `job` in `state` (failed for `reason`) once `stored` tells whether its record was
    /// stored; returns the state it ends in.
    pub fn settle(
        &self,
        job: JobId,
        state: JobState,
        reason: Option<String>,
        stored: Result<()>,
    ) -> JobState {
        let status = match stored {
            Ok(()) => Status { state, reason },
            Err(e) => {
                let reason = Some(format!("the job record could not be stored: {e}"));
                Status { state: JobState::Failed, reason }
            }
        };
        let (mut inner, state) = (self.0.lock().unwrap(), status.state);
        let Some(tx) = inner.states.get(&job) else { return state };
        tx.send_replace(status);
        inner.ended.push_back(job);
        while inner.ended.len() > KEPT {
            let old = inner.ended.pop_front().expect("over KEPT");
            inner.states.remove(&old);
        }
        state
    }

    pub fn state(&self, job: JobId) -> Option<JobState> {
        self.0.lock().unwrap().states.get(&job).map(|tx| tx.borrow().state)
    }

    /// The terminal status of `job`, once it ends; `None` when this coordinator does not hold it.
    pub async fn wait(&self, job: JobId) -> Option<Status> {
        let mut rx = self.0.lock().unwrap().states.get(&job)?.subscribe();
        let status = rx.wait_for(|s| terminal(s.state)).await.ok()?;
        Some(status.clone())
    }

    /// The status of `job` now; `None` when this coordinator does not hold it.
    pub fn status(&self, job: JobId) -> Option<Status> {
        self.0.lock().unwrap().states.get(&job).map(|tx| tx.borrow().clone())
    }
}

pub fn now() -> Time {
    let d = SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970");
    Time(d.as_micros() as i64)
}

/// The `fg.jobs` record of a job.
pub fn record(id: JobId, status: JobState, submitted: Time) -> Job {
    let finished = terminal(status).then(now);
    let started = (status != JobState::Queued).then_some(submitted);
    Job {
        id,
        name: None,
        status,
        submitted,
        started,
        finished,
        git_commit: None,
        git_dirty_hash: None,
        bundle: None,
        client_host: None,
        pinned: false,
        project_id: 1,
        ir: None,
        targets: "[]".into(),
        inputs: "[]".into(),
        options: "{}".into(),
        workers: "[]".into(),
        error: None,
    }
}

/// An output table of a job: the nodes writing it and the recipes they define.
pub(crate) struct Target {
    pub(crate) table: String,
    pub(crate) t: TableId,
    pub(crate) names: Vec<Name>,
    /// `(column, op key, recipe key, args)`.
    pub(crate) recipes: Vec<(String, Key, Key, Args)>,
    /// The other members of its loop component: their tables and recipes, their names in `names`.
    pub(crate) also: Vec<Target>,
}

impl Shared {
    /// Plans `ir`, records the job and its recipes, and grants a lease per output table coverage
    /// lacks. A job with nothing to compute ends at once and skips preflight (it needs no worker).
    pub(crate) async fn submit(self: &Arc<Self>, submit: &Submit) -> Result<JobId, ControlError> {
        let filled = crate::options::stored_recipes(&self.catalog, submit).await?;
        let submit = filled.as_ref().unwrap_or(submit);
        let plan = facts::plan(&self.store, &self.catalog, &self.facts, &submit.ir, &submit.options).await?;
        let mut outputs: BTreeMap<String, Vec<Name>> = BTreeMap::new();
        for name in &plan.selection.run {
            let table = fg_logic::loops::output_table(&plan.graph, name);
            let table = table.ok_or_else(|| Error::Invalid("values run from MVP 3 on".into()))?;
            outputs.entry(table.to_owned()).or_default().push(name.clone());
        }
        let (mut targets, mut ops) = (vec![], BTreeMap::new());
        for (table, names) in outputs {
            let t = self.output(&table, &names).await?;
            let recipe = |n: &Name| match (n, plan.graph.nodes.get(n)) {
                (Name::Column { column, .. }, Some(node @ Node::Column { op, constants, params, .. })) => {
                    let args = node.columns().into_iter().map(String::from).collect();
                    let binding = fg_logic::ir::binding(params.values());
                    let recipe = fg_logic::keys::recipe_key(&op.op_key, &constants.0, &binding);
                    Some((column.clone(), op.op_key, recipe, Args(args), op.name.clone()))
                }
                _ => None,
            };
            let recipes: Vec<_> = names.iter().filter_map(recipe).collect();
            ops.extend(recipes.iter().map(|r| (r.0.clone(), r.4.clone())));
            let recipes = recipes.into_iter().map(|(c, k, r, a, _)| (c, k, r, a)).collect();
            targets.push(Target { table, t, names, recipes, also: vec![] });
        }
        facts::fold_loops(&plan, &mut targets);
        let job = self.blocks.job().await?;
        self.claim(job, &targets)?;
        if self.stale(job, &plan, &targets).await {
            return Box::pin(self.submit(submit)).await; // a compaction retired what it planned on
        }
        let names: Vec<&Name> = targets.iter().flat_map(|t| &t.names).collect();
        let mut record = facts::describe(job, submit, &plan, &names);
        let mut grants = self.start(&mut record, &plan, targets, submit).await;
        if grants.as_ref().is_ok_and(|g| !g.is_empty()) {
            grants = self.preflight(&plan.graph, &submit.workers).await.and(grants);
        }
        let grants = match grants {
            Ok(grants) => grants,
            Err(e) => {
                self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
                (record.status, record.finished, record.error) =
                    (JobState::Failed, Some(now()), Some(e.to_string()));
                let _ = self.record_failure(job, &e.to_string()).await;
                let _ = crate::blocks::defer(
                    self,
                    vec![(
                        fg_store::reconcile::PROJECT,
                        fg_store::reconcile::CatalogEdit::Job(record.clone()),
                    )],
                )
                .await;
                return Err(e.into());
            }
        };
        self.jobs.begin(job);
        if grants.is_empty() {
            self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
            self.jobs.settle(job, JobState::Succeeded, None, Ok(()));
            self.notify(fg_model::wire::Notice {
                jobs: vec![(job, JobState::Succeeded)],
                ..Default::default()
            });
            return Ok(job);
        }
        let open = grants.iter().map(Vec::len).sum();
        let (since, meters) = (std::time::Instant::now(), BTreeMap::new());
        let run = Run { record, counts: BTreeMap::new(), open, ops, since, meters };
        self.runs.lock().unwrap().insert(job, run);
        for group in grants {
            let leases = group.into_iter().map(|(lease, ids)| {
                self.intake.lock().unwrap().lease(lease.generation, job, ids);
                lease
            });
            self.grant_group(leases.collect()).await;
        }
        Ok(job)
    }

    /// Fails a job that cannot run, before it has a lease.
    async fn preflight(&self, graph: &fg_logic::ir::GraphSpec, workers: &[WorkerDef]) -> Result<()> {
        let nodes = self.fleet.lock().unwrap().capacities();
        let facts = preflight::Facts { secrets: self.open_secrets().await?.into_keys().collect(), nodes };
        let dir = |d: &str| std::path::Path::new(d).is_dir();
        let findings = preflight::check(graph, workers, &facts, crate::leases::VERSION, dir);
        preflight::failures(&findings).map_or(Ok(()), |why| Err(Error::Invalid(why)))
    }

    /// Claims the columns `job` defines; a running job defining one with other code refuses it.
    fn claim(&self, job: JobId, targets: &[Target]) -> Result<(), ControlError> {
        let mut claims = self.claims.lock().unwrap();
        let all = || targets.iter().flat_map(|t| std::iter::once(t).chain(&t.also));
        for t in all() {
            for (column, key, ..) in &t.recipes {
                if let Some((other, k)) = claims.get(&(t.t, column.clone()))
                    && k != key
                {
                    let column = format!("{}.{column}", t.table);
                    return Err(ControlError::RecipeConflict { column, job: *other });
                }
            }
        }
        for t in all() {
            for (column, key, ..) in &t.recipes {
                claims.insert((t.t, column.clone()), (job, *key));
            }
        }
        Ok(())
    }

    /// Records the changed recipes, then the job with its grants (blocks and id blocks persisted
    /// first), or the job as succeeded when coverage holds every output.
    async fn start(
        &self,
        record: &mut Job,
        plan: &facts::Plan,
        targets: Vec<Target>,
        submit: &Submit,
    ) -> Result<Vec<Vec<(Lease, IdGrant)>>> {
        let job = record.id;
        let all = targets.iter().flat_map(|t| std::iter::once(t).chain(&t.also));
        let outputs: BTreeMap<String, TableId> = all.map(|t| (t.table.clone(), t.t)).collect();
        // Every table a lease may read: the planned ones, and the outputs this job creates (no head).
        let new = outputs.iter().filter(|o| !plan.heads.contains_key(o.0)).map(|(n, t)| (n, (*t, None)));
        let heads = plan.heads.iter().map(|(n, (t, v))| (n, (*t, *v))).chain(new);
        let mut heads: Vec<(String, TableId, Option<u64>)> =
            heads.map(|(n, (t, v))| (n.clone(), t, v)).collect();
        let mut grants = vec![];
        for Target { t, names, recipes, also, .. } in targets {
            for (t, recipes) in
                std::iter::once((t, recipes)).chain(also.into_iter().map(|a| (a.t, a.recipes)))
            {
                let current = self.catalog.recipes(t).await?;
                for (column, op_key, recipe, args) in &recipes {
                    let same =
                        |r: &&Recipe| &r.column_name == column && r.recipe == *recipe && &r.args == args;
                    if !current.iter().any(|r| same(&r)) {
                        let op = facts::ops(submit, record.id).into_iter().find(|o| o.op_key == *op_key);
                        self.define(t, column, (*op_key, *recipe), args, record.id, op).await?;
                        let head = self.catalog.head(t).await?; // same rows; its manifest is held
                        heads.iter_mut().filter(|h| h.1 == t && h.2.is_some()).for_each(|h| h.2 = head);
                    }
                }
            }
            let columns = facts::columns_of(&plan.graph, &names);
            if crate::options::unchanged(&self.catalog, &plan.graph, (t, &names), &submit.options).await? {
                continue;
            }
            let head = heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
            let mut fragments = None;
            if let (Some(columns), Some(head)) = (&columns, head) {
                let files = self.catalog.files(t, head).await?;
                if !crate::options::refreshes(&plan.graph, &names, &submit.options)
                    && facts::covered(
                        &files,
                        &self.catalog.coverage(t).await?,
                        columns,
                        &self.catalog.recipes(t).await?,
                    )
                {
                    continue;
                }
                // A per-row lease names its fragments, so an idle node can steal some; a `limit=`
                // lease reads one prefix, so it stays whole.
                let live = |f: &&File| f.column_name.is_none() && f.retired.is_none();
                let ids = files.iter().filter(live).map(|f| f.id).collect();
                fragments = submit.options.limit.is_none().then_some(ids);
            }
            let (generation, mut ids) = (self.blocks.generation().await?, IdGrant::default());
            let first = self.blocks.ids(&mut ids).await?;
            let mut env = facts::env(&plan.graph, &names, submit);
            if let Some(hash) = &env.bundle {
                let at = self.blob_at(hash).await?;
                env.bundle_at = Some(
                    at.ok_or_else(|| Error::Invalid(format!("bundle {hash} was not sent with the run")))?,
                );
            }
            let inputs = facts::live_inputs(plan, &names, &outputs, t);
            let options = (&self.store, &self.catalog, t, &submit.options);
            let options = crate::options::lease_options(options, &plan.graph, &names).await?;
            let n = crate::groups::size(&plan.graph, &names, &env.workers);
            let (op_keys, ticket) = (facts::op_keys(&plan.graph, &names), crate::chains::ticket(&names));
            let block = self.blocks.block(t).await?;
            let ir = LeaseIr { graph: plan.graph.clone(), run: names, read: vec![] }.encode();
            let mut lease = Lease::new(job, generation, t, Work::Graph(ir), first);
            (lease.heads, lease.blocks, lease.region.session) = (heads.clone(), block..block + 1, ticket);
            lease.system = self.system_blocks().await?;
            lease.lance = facts::lance(&self.catalog, &heads).await?;
            let columns = columns.unwrap_or_default();
            lease.state = facts::lease_state(&self.catalog, t, &heads, &columns, &op_keys).await?;
            (lease.ttl_ms, lease.env, lease.inputs) = (self.config.lease_ttl.as_millis() as u64, env, inputs);
            lease.options = options;
            lease.state.chains = crate::chains::starts(self, &lease, &op_keys).await?;
            lease.state.secrets = self.lease_secrets(&plan.graph).await?;
            lease.region.fragments = fragments.filter(|_| n == 1 && !submit.options.follow);
            grants.push(self.ranks(lease, ids, n).await?);
        }
        if grants.is_empty() {
            (record.status, record.finished) = (JobState::Succeeded, Some(now()));
        }
        let ops = facts::ops(submit, record.id).into_iter();
        let ops = ops.map(|o| (fg_store::reconcile::PROJECT, fg_store::reconcile::CatalogEdit::Op(o)));
        crate::blocks::defer(
            self,
            std::iter::once((
                fg_store::reconcile::PROJECT,
                fg_store::reconcile::CatalogEdit::Job(record.clone()),
            ))
            .chain(ops)
            .collect(),
        )
        .await?;
        Ok(grants)
    }

    /// The output table of `names`: a view's or writers' is created on first use; a column's exists.
    async fn output(&self, table: &str, names: &[Name]) -> Result<TableId> {
        match names.iter().find(|n| !matches!(n, Name::Column { .. })) {
            Some(Name::View(_)) => self.catalog.table(table, TableKind::View).await,
            Some(_) => self.catalog.table(table, TableKind::Op).await,
            None => {
                self.catalog.table_id(table).await?.ok_or_else(|| Error::NotFound(format!("table {table:?}")))
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/jobs.rs"]
mod tests;
