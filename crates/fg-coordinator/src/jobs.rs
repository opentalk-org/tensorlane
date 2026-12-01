//! Jobs: submitting a planned graph (`facts::plan`) as leases, the job state machine, and the
//! in-memory states that `wait` reads. A refusal is a typed `PlanError`: no job row exists for it.
//! States: queued → running → succeeded, partial, failed or cancelled; terminal states never
//! change. An op whose every row failed fails the job; some failed rows make it partial. A job
//! record that cannot be stored fails the job, and `wait` reports why.

use crate::{Run, Shared, blocks::IdGrant, facts, preflight};
use fg_logic::ir::{LeaseIr, Name, Node};
use fg_logic::refuse::PlanError;
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::{Args, File, Job, JobState, Recipe, Time};
use fg_model::rpc::{Submit, WorkerDef};
use fg_model::wire::{Lease, Work};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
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
    /// Why, and the op whose lease failed when the lease runs one.
    Fail(String, Option<String>),
    Cancel,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Count {
    pub done: u64,
    pub cached: u64, // cells whose value is a hit: an entry referring to another run's
    pub failed: u64,
    /// The rows the op has to read, known at submit (its table's rows at the head it reads).
    pub total: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Status {
    pub state: JobState,
    pub reason: Option<String>, // why a job failed outside its rows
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
        (_, Event::Fail(..)) => Failed,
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
        self.0.lock().unwrap().states.entry(job).or_insert_with(|| watch::channel(status).0); // once
    }

    /// Ends `job` in `state` (failed for `reason`) once `stored` says its record was stored.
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
                let stored = format!("the job record could not be stored: {e}");
                let reason = Some(reason.map_or(stored.clone(), |r| format!("{r}; {stored}")));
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

/// An output table of a job: the nodes writing it and the recipes they define.
pub(crate) struct Target {
    pub(crate) table: String,
    pub(crate) t: TableId,
    pub(crate) names: Vec<Name>,
    pub(crate) recipes: Vec<(String, Key, Key, Args)>, // column, op key, recipe key, args
    /// The other members of its loop component: their tables and recipes, their names in `names`.
    pub(crate) also: Vec<Target>,
}

/// A target's table and what it runs: two targets may share a table (`edges::later`).
pub(crate) type TargetKey = (String, Vec<Name>);

impl Target {
    pub(crate) fn key(&self) -> TargetKey {
        (self.table.clone(), self.names.clone())
    }
}

impl Shared {
    /// Plans `ir`, records the job and its recipes, and grants a lease per output table coverage
    /// lacks; with nothing to compute it ends at once, without preflight. `job` is given to a job
    /// that waited for one computing its cells (`claim`), so it reuses them.
    pub(crate) async fn submit(
        self: &Arc<Self>,
        job: Option<JobId>,
        submit: &Submit,
    ) -> Result<JobId, ControlError> {
        Box::pin(self.submit_boxed(job, submit)).await // its state is large: keep it off callers' stacks
    }

    async fn submit_boxed(
        self: &Arc<Self>,
        job: Option<JobId>,
        submit: &Submit,
    ) -> Result<JobId, ControlError> {
        let filled = crate::options::stored_recipes(&self.catalog, submit).await?;
        let submit = filled.as_ref().unwrap_or(submit);
        let (plan, targets, ops) = Box::pin(self.targets(submit)).await?;
        let job = if let Some(job) = job { job } else { self.blocks.job().await? };
        if let Some(other) = self.claim(job, &targets)? {
            self.jobs.begin(job);
            tokio::spawn(crate::options::after(Arc::downgrade(self), other, job, submit.clone()));
            return Ok(job);
        }
        if self.stale(job, &plan, &targets).await {
            return Box::pin(self.submit(Some(job), submit)).await; // a compaction retired its heads
        }
        let rerun = !submit.options.refresh.is_empty() || !submit.options.slices.is_empty();
        let mut counts = BTreeMap::new();
        for target in &targets {
            counts.extend(crate::edges::known(&self.catalog, target, rerun).await);
        }
        let names: Vec<&Name> = targets.iter().flat_map(|t| &t.names).collect();
        let mut record = facts::describe(job, submit, &plan, &names);
        let edges = crate::edges::Edges::of(&plan, &targets);
        let edited = self.editable(&plan, &targets).await?;
        let mut grants = Box::pin(self.start(&mut record, &plan, targets, submit)).await;
        if grants.as_ref().is_ok_and(|g| !g.0.is_empty()) {
            grants = self.preflight(&plan.graph, &submit.workers).await.and(grants);
        }
        let (grants, later, deferred) = match grants {
            Ok(grants) => grants,
            Err(e) => {
                self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
                if let Err(lost) = self.record_failed(record, e.to_string()).await {
                    return Err(Error::Failed(format!("{e} (its failure was not recorded: {lost})")).into());
                }
                return Err(e.into());
            }
        };
        // The job and its ops (unless they rode new recipes'), with a leaseless job's edges: one transaction.
        let skip = deferred && !grants.is_empty();
        let mut edits = if skip { vec![] } else { facts::job_edits(&record, submit) };
        self.jobs.begin(job);
        if grants.is_empty() {
            self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
            edits.extend(edges.edits(job, &counts, std::iter::empty()));
            crate::blocks::hold(self, edits).await?;
            self.settle_job(job, JobState::Succeeded, None, Ok(()));
            return Ok(job);
        }
        if !edits.is_empty() {
            crate::blocks::defer(self, edits).await?;
        }
        let open = grants.iter().map(Vec::len).sum();
        let (since, meters) = (std::time::Instant::now(), BTreeMap::new());
        let again =
            (!edited.is_empty() || !later.is_empty()).then(|| (Arc::new(submit.clone()), edited, later));
        let run = Run { record, counts, open, ops, since, meters, restarts: 0, again, edges, stale: false };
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

    /// The plan of `submit` and its targets, with the op name of each column they compute.
    pub(crate) async fn targets(
        &self,
        submit: &Submit,
    ) -> Result<(facts::Plan, Vec<Target>, BTreeMap<String, String>), ControlError> {
        let plan =
            facts::plan(&self.store, &self.catalog, &self.facts, &submit.ir, Some(&submit.options)).await?;
        let mut outputs: BTreeMap<String, Vec<Name>> = BTreeMap::new();
        for name in &plan.selection.run {
            // A value (N→1) runs in the lease of the table it reads, else in its op's hidden table.
            let reads = |n: &Node| match n {
                Node::Value { op, .. } if n.streams().is_empty() => Some(format!("_{}", op.op_key)),
                n => n.streams().first().map(|t| t.to_string()),
            };
            let table = fg_logic::loops::output_table(&plan.graph, name).map(String::from);
            let table = table.or_else(|| reads(plan.graph.nodes.get(name)?));
            let table = table.ok_or_else(|| Error::Invalid(format!("{name:?} reads no table")))?;
            outputs.entry(table).or_default().push(name.clone());
        }
        let (mut targets, mut ops) = (vec![], BTreeMap::new());
        let valued = crate::values::with_values(self, &plan.graph).await?; // recipes of the values read
        for (table, names) in outputs {
            let t = self.output(&table, &names, &plan.graph).await?;
            for n in &names {
                if let (Name::View(_), Some(Node::View { sql, params })) = (n, plan.graph.nodes.get(n)) {
                    self.stored_view(t, &table, sql, params).await?;
                }
            }
            for names in crate::edges::split(&plan, names) {
                let recipes: Vec<_> =
                    names.iter().filter_map(|n| crate::values::recipe(&valued, n)).collect();
                let made = crate::metrics::made(&plan.graph, &names);
                ops.extend(recipes.iter().map(|r| (r.0.clone(), r.4.clone())).chain(made));
                let recipes = recipes.into_iter().map(|(c, k, r, a, _)| (c, k, r, a)).collect();
                targets.push(Target { table: table.clone(), t, names, recipes, also: vec![] });
            }
        }
        facts::fold_loops(&plan, &mut targets);
        Ok((plan, targets, ops))
    }

    /// Fails a job that cannot run, before it has a lease.
    async fn preflight(&self, graph: &fg_logic::ir::GraphSpec, workers: &[WorkerDef]) -> Result<()> {
        let nodes = self.fleet.lock().unwrap().capacities();
        let facts = preflight::Facts { secrets: self.open_secrets().await?.into_keys().collect(), nodes };
        let dir = |d: &str| std::path::Path::new(d).is_dir();
        let findings = preflight::check(graph, workers, &facts, crate::leases::VERSION, dir);
        preflight::settle(self, &findings, workers).await
    }

    /// Records the changed recipes, then the job with its grants, or as succeeded when covered.
    pub(crate) async fn start(
        &self,
        record: &mut Job,
        plan: &facts::Plan,
        targets: Vec<Target>,
        submit: &Submit,
    ) -> Result<(Vec<Vec<(Lease, IdGrant)>>, BTreeSet<TargetKey>, bool)> {
        let job = record.id;
        let all = || targets.iter().flat_map(|t| std::iter::once(t).chain(&t.also));
        let mut outputs: BTreeMap<String, TableId> = all().map(|t| (t.table.clone(), t.t)).collect();
        // Every table a lease may read: the planned ones, and the outputs this job creates (no head).
        let new =
            outputs.iter().filter(|o| !plan.heads.contains_key(o.0)).map(|(n, t)| (n.clone(), *t, None));
        let heads = plan.heads.iter().map(|(n, (t, v))| (n.clone(), *t, *v));
        let mut heads: Vec<(String, TableId, Option<u64>)> = heads.chain(new).collect();
        // Every output's recipes first (a view reads another's columns), but a target taking a value
        // the job computes waits for it (`waiting`).
        let waits = crate::edges::waiting(plan, &targets);
        let ready =
            targets.iter().zip(&waits).filter(|w| !w.1).flat_map(|(t, _)| [t].into_iter().chain(&t.also));
        let defined: Vec<(TableId, &Vec<_>)> = ready.map(|x| (x.t, &x.recipes)).collect();
        let (mut edits, mut floor, mut changed) = (vec![], 0, vec![]);
        for (t, recipes) in defined {
            let current = self.catalog.recipes(t).await?;
            for (column, op_key, recipe, args) in recipes {
                let same = |r: &&Recipe| &r.column_name == column && r.recipe == *recipe && &r.args == args;
                if !current.iter().any(|r| same(&r)) {
                    let op = facts::ops(submit, record.id).into_iter().find(|o| o.op_key == *op_key);
                    let define =
                        self.define(t, (column, args), (*op_key, *recipe), (record.id, op), &mut floor);
                    edits.extend(define.await?);
                    changed.push(t);
                }
            }
        }
        // New recipes and system tables, with the job and its ops: one transaction leases then read.
        let (made, unlogged) = self.blocks.system_rows().await?;
        let deferred = !edits.is_empty() || !made.is_empty() || !unlogged.edits.is_empty();
        if deferred {
            edits.extend(made.into_iter().chain(facts::job_edits(record, submit)));
            crate::blocks::defer_with(self, edits, unlogged).await?;
        }
        for t in changed {
            let head = self.catalog.head(t).await?; // same rows; its manifest is held
            let at = heads.iter_mut().filter(|h| h.1 == t && !h.0.contains('@')); // not a pin
            at.for_each(|h| h.2 = h.2.and(head));
        }
        // A settled target gets no lease; readers read it, or a values-only lease's table, committed.
        let (mut runs, mut settled) = (vec![], vec![]);
        for (target, waits) in targets.iter().zip(waits) {
            let at = (target.t, &target.names[..]);
            settled.push(!waits && self.settled(plan, at, &heads, &submit.options).await?);
        }
        crate::edges::unsettle(plan, &targets, &mut settled);
        for (target, settled) in targets.into_iter().zip(settled) {
            if settled || target.names.iter().all(|n| matches!(n, Name::Value(_))) {
                outputs.remove(&target.table);
            }
            runs.extend((!settled).then_some(target));
        }
        let later = crate::edges::later(plan, &runs, &outputs);
        let valued = crate::values::with_values(self, &plan.graph).await?; // what the leases read
        let mut grants = vec![];
        for Target { t, names, .. } in runs.into_iter().filter(|r| !later.contains(&r.key())) {
            let column = |n: &Name| facts::columns_of(&plan.graph, std::slice::from_ref(n));
            let columns: Vec<_> = names.iter().filter_map(column).flatten().collect(); // beside a value too
            let head = heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
            let mut fragments = None;
            if let (Some(_), Some(head)) = (facts::columns_of(&plan.graph, &names), head) {
                let files = self.catalog.files(t, head).await?;
                // A per-row lease names its fragments (an idle node steals some); a `limit=` one is whole.
                let live = |f: &&File| f.column_name.is_none() && f.retired.is_none();
                let ids = files.iter().filter(live).map(|f| f.id).collect();
                fragments = submit.options.limit.is_none().then_some(ids);
            }
            let mut env = facts::env(&plan.graph, &names, submit);
            if let Some(hash) = &env.bundle {
                env.bundle_at = self.blob_at(hash).await?; // or no pack holds it yet: it rides the leases
                if env.bundle_at.is_none() && !self.carried.lock().unwrap().iter().any(|c| c.0 == *hash) {
                    return Err(Error::Invalid(format!("bundle {hash} was not sent with the run")));
                }
            }
            let inputs = facts::live_inputs(plan, &names, &outputs, t);
            let options = (&self.store, &self.catalog, t, &submit.options);
            let options = crate::options::lease_options(options, &plan.graph, &names).await?;
            let n = crate::groups::size(&plan.graph, &names, &env.workers);
            let (op_keys, ticket) = (facts::op_keys(&plan.graph, &names), crate::chains::ticket(&names));
            // A rows op's ranks share one lease, a block each; an actor's are a lease each.
            let leases = if ticket.is_some() { n } else { 1 };
            let ir = LeaseIr { graph: valued.clone(), run: names, read: vec![] }.encode();
            let mut lease = Lease::new(job, fg_model::ids::GenId(0), t, Work::Graph(ir), 0..0);
            lease.blocks = 0..(n / leases) as i64;
            let ids = self.regen(&mut lease).await?;
            (lease.heads, lease.region.session) = (heads.clone(), ticket);
            lease.lance = facts::lance(&self.catalog, &heads).await?;
            lease.state = facts::lease_state(&self.catalog, t, &heads, &columns, &op_keys).await?;
            (lease.ttl_ms, lease.env, lease.inputs) = (self.config.lease_ttl.as_millis() as u64, env, inputs);
            lease.options = options;
            lease.state.stale = crate::resume::stale(self, &lease, &op_keys).await?;
            lease.state.chains = crate::resume::starts(self, &lease, &op_keys).await?;
            lease.state.secrets = self.lease_secrets(&plan.graph).await?;
            lease.region.fragments = fragments.filter(|_| n == 1 && !submit.options.follow);
            grants.push(self.ranks(lease, ids, leases).await?);
        }
        if grants.is_empty() {
            self.store_owed(record.bundle.as_deref()).await?;
            (record.status, record.finished) = (JobState::Succeeded, Some(now()));
        }
        Ok((crate::edges::readers_first(grants), later, deferred))
    }
}

#[cfg(test)]
#[path = "tests/jobs.rs"]
mod tests;
