//! Jobs: submitting planned graphs as leases, the job state machine, and in-memory states for `wait`.

use crate::{Run, Shared, blocks::IdGrant, edges, facts, options, system};
use fg_logic::ir::{LeaseIr, Name, Node};
use fg_logic::refuse::PlanError;
use fg_model::ids::{GenId, JobId, Key, TableId};
use fg_model::record::{Args, Job, JobState, Time};
use fg_model::rpc::Submit;
use fg_model::wire::{Lease, Work};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;
use tokio::sync::watch;

const KEPT: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    #[error(transparent)]
    Plan(#[from] PlanError),
    #[error(transparent)]
    Fault(#[from] Error),
}

#[derive(Debug)]
pub enum Event {
    Start,
    End(Vec<Count>),
    Fail(String, Option<String>),
    Cancel,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Count {
    pub done: u64,
    pub cached: u64,
    pub failed: u64,
    pub total: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Status {
    pub state: JobState,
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
        (Running, Event::End(ops)) if ops.iter().any(|c| c.failed > 0 && c.done | c.cached == 0) => Failed,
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
        let s = Status { state: JobState::Running, reason: None };
        self.0.lock().unwrap().states.entry(job).or_insert_with(|| watch::channel(s).0);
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
                let msg = format!("the job record could not be stored: {e}");
                let reason = Some(reason.map_or(msg.clone(), |r| format!("{r}; {msg}")));
                Status { state: JobState::Failed, reason }
            }
        };
        let (mut inner, state) = (self.0.lock().unwrap(), status.state);
        let Some(tx) = inner.states.get(&job) else { return state };
        tx.send_replace(status);
        inner.ended.push_back(job);
        while inner.ended.len() > KEPT {
            drop(inner.ended.pop_front().and_then(|old| inner.states.remove(&old)));
        }
        state
    }

    pub fn state(&self, job: JobId) -> Option<JobState> {
        self.0.lock().unwrap().states.get(&job).map(|tx| tx.borrow().state)
    }

    pub async fn wait(&self, job: JobId) -> Option<Status> {
        let mut rx = self.0.lock().unwrap().states.get(&job)?.subscribe();
        Some(rx.wait_for(|s| terminal(s.state)).await.ok()?.clone())
    }

    pub fn status(&self, job: JobId) -> Option<Status> {
        self.0.lock().unwrap().states.get(&job).map(|tx| tx.borrow().clone())
    }
}

pub fn now() -> Time {
    Time(SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970").as_micros() as i64)
}

/// An output table of a job: the nodes writing it and the recipes they define.
pub(crate) struct Target {
    pub(crate) table: String,
    pub(crate) t: TableId,
    pub(crate) names: Vec<Name>,
    pub(crate) recipes: Vec<(String, Key, Key, Args)>,
    pub(crate) also: Vec<Target>,
}

pub(crate) type TargetKey = (String, Vec<Name>);

impl Target {
    pub(crate) fn key(&self) -> TargetKey {
        (self.table.clone(), self.names.clone())
    }
}

impl Shared {
    /// Plans `ir`, records the job and its recipes, and grants leases per uncovered output table.
    pub(crate) async fn submit(
        self: &Arc<Self>,
        job: Option<JobId>,
        submit: &Submit,
    ) -> Result<JobId, ControlError> {
        Box::pin(self.submit_boxed(job, submit)).await
    }

    async fn submit_boxed(
        self: &Arc<Self>,
        job: Option<JobId>,
        submit: &Submit,
    ) -> Result<JobId, ControlError> {
        let filled = crate::options::stored_recipes(&self.catalog, submit).await?;
        let submit = filled.as_ref().unwrap_or(submit);
        let (plan, targets, ops) = Box::pin(self.targets(submit)).await?;
        let job = if let Some(j) = job { j } else { self.blocks.job().await? };
        let rerun = !submit.options.refresh.is_empty() || !submit.options.slices.is_empty();
        if let Some(other) = self.claim(job, &targets, !rerun)? {
            let names: Vec<&Name> = targets.iter().flat_map(|t| &t.names).collect();
            let record = facts::describe(job, submit, &plan, &names);
            crate::blocks::defer(self, facts::job_edits(&self.catalog, &record, submit).await?).await?;
            self.jobs.begin(job);
            tokio::spawn(crate::options::after(Arc::downgrade(self), other, job, submit.clone()));
            return Ok(job);
        }
        if self.stale(job, &plan, &targets).await {
            return Box::pin(self.submit(Some(job), submit)).await;
        }
        let mut counts = BTreeMap::new();
        for t in &targets {
            let h = plan.heads.get(&t.table).and_then(|h| h.1);
            counts.extend(edges::known(&self.catalog, t, h, rerun).await);
        }
        let edited = self.editable(&plan, &targets).await?;
        let names: Vec<&Name> = targets.iter().flat_map(|t| &t.names).collect();
        let (mut record, edges) =
            (facts::describe(job, submit, &plan, &names), crate::edges::Edges::of(&plan, &targets));
        let mut grants = Box::pin(self.start(&mut record, &plan, targets, submit)).await;
        if grants.as_ref().is_ok_and(|g| !g.0.is_empty()) {
            grants = self.preflight(&plan.graph, &submit.workers).await.and(grants);
        }
        let (grants, later, deferred) = match grants {
            Ok(g) => g,
            Err(e) => {
                self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
                if let Err(lost) = self.record_failed(record, e.to_string()).await {
                    return Err(Error::Failed(format!("{e} (its failure was not recorded: {lost})")).into());
                }
                return Err(e.into());
            }
        };
        let skip = deferred && !grants.is_empty();
        let mut edits = if skip { vec![] } else { facts::job_edits(&self.catalog, &record, submit).await? };
        self.jobs.begin(job);
        if grants.is_empty() {
            self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
            edits.extend(edges.edits(job, &counts, std::iter::empty()));
            crate::blocks::hold(self, edits).await?;
            self.settle_job(job, JobState::Succeeded, None, Ok(()));
            return Ok(job);
        }
        let open = grants.iter().map(Vec::len).sum();
        let again =
            (!edited.is_empty() || !later.is_empty()).then(|| (Arc::new(submit.clone()), edited, later));
        self.runs.lock().unwrap().insert(job, Run::new(record, open, counts, ops, edges, again));
        let groups = {
            let mut intake = self.intake.lock().unwrap();
            grants
                .into_iter()
                .map(|g| g.into_iter().map(|(l, ids)| (intake.lease(l.generation, job, ids), l).1).collect())
                .collect()
        };
        if edits.is_empty() {
            self.grant_groups(groups).await;
        } else {
            let (res, ()) = futures::join!(crate::blocks::defer(self, edits), self.grant_groups(groups));
            res?;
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
            let reads = |n: &Node| match n {
                Node::Value { op, .. } if n.streams().is_empty() => Some(format!("_{}", op.op_key)),
                n => n.streams().first().map(|t| t.to_string()),
            };
            let table = fg_logic::loops::output_table(&plan.graph, name)
                .map(String::from)
                .or_else(|| reads(plan.graph.nodes.get(name)?))
                .ok_or_else(|| Error::Invalid(format!("{name:?} reads no table")))?;
            outputs.entry(table).or_default().push(name.clone());
        }
        let (mut targets, mut ops, valued) =
            (vec![], BTreeMap::new(), crate::values::with_values(self, &plan.graph).await?);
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

    /// Records changed recipes, then grants leases for unsettled targets (or settles immediately).
    pub(crate) async fn start(
        &self,
        record: &mut Job,
        plan: &facts::Plan,
        targets: Vec<Target>,
        submit: &Submit,
    ) -> Result<(Vec<Vec<(Lease, IdGrant)>>, BTreeSet<TargetKey>, bool)> {
        let job = record.id;
        let mut outputs: BTreeMap<String, TableId> = targets
            .iter()
            .flat_map(|t| std::iter::once(t).chain(&t.also))
            .map(|t| (t.table.clone(), t.t))
            .collect();
        let new =
            outputs.iter().filter(|o| !plan.heads.contains_key(o.0)).map(|(n, t)| (n.clone(), *t, None));
        let mut heads: Vec<_> = plan.heads.iter().map(|(n, &(t, v))| (n.clone(), t, v)).chain(new).collect();
        let waits = crate::edges::waiting(plan, &targets);
        let ready: Vec<_> = targets
            .iter()
            .zip(&waits)
            .filter(|w| !w.1)
            .flat_map(|(t, _)| std::iter::once(t).chain(&t.also))
            .map(|x| (x.t, &x.recipes))
            .collect();
        let (mut edits, mut floor, mut changed) = (vec![], 0, vec![]);
        for (t, recipes) in ready {
            let current = self.catalog.recipes(t).await?;
            for (col, op_key, recipe, args) in recipes {
                if current.iter().any(|r| &r.column_name == col && r.recipe == *recipe && &r.args == args) {
                    continue;
                }
                let op = facts::ops(submit, job).into_iter().find(|o| o.op_key == *op_key);
                edits.extend(self.define(t, (col, args), (*op_key, *recipe), (job, op), &mut floor).await?);
                changed.push(t);
            }
        }
        let (made, unlogged) = self.blocks.system_rows().await?;
        let deferred = !edits.is_empty() || !made.is_empty() || !unlogged.edits.is_empty();
        if deferred {
            edits.extend(made.into_iter().chain(facts::job_edits(&self.catalog, record, submit).await?));
            crate::blocks::defer_with(self, edits, unlogged).await?;
        }
        for t in changed {
            let head = self.catalog.head(t).await?;
            heads.iter_mut().filter(|h| h.1 == t && !h.0.contains('@')).for_each(|h| h.2 = h.2.and(head));
        }
        let (mut runs, mut settled) = (vec![], vec![]);
        for (t, w) in targets.iter().zip(waits) {
            settled.push(!w && self.settled(plan, (t.t, &t.names), &heads, &submit.options).await?);
        }
        crate::edges::unsettle(plan, &targets, &mut settled);
        outputs.clear();
        for (target, settled) in targets.into_iter().zip(settled) {
            if !settled && !target.names.iter().all(|n| matches!(n, Name::Value(_))) {
                outputs.insert(target.table.clone(), target.t);
                outputs.extend(target.also.iter().map(|a| (a.table.clone(), a.t)));
            }
            runs.extend((!settled).then_some(target));
        }
        let mut later = crate::edges::later(plan, &runs, &outputs, submit.options.follow);
        crate::edges::fit_wave(plan, &runs, &mut later, submit, &self.fleet.lock().unwrap().capacities());
        let ready_runs: Vec<_> = runs.into_iter().filter(|r| !later.contains(&r.key())).collect();
        outputs
            .retain(|k, _| ready_runs.iter().any(|r| r.table == *k || r.also.iter().any(|a| a.table == *k)));
        let (valued, shared_lance, shared_secrets) = if ready_runs.is_empty() {
            (plan.graph.clone(), vec![], vec![])
        } else {
            futures::try_join!(
                crate::values::with_values(self, &plan.graph),
                facts::lance(&self.catalog, &heads),
                self.lease_secrets(&plan.graph),
            )?
        };
        let mut grants = vec![];
        for Target { t, names, .. } in ready_runs {
            let columns: Vec<_> = names
                .iter()
                .filter_map(|n| facts::columns_of(&plan.graph, std::slice::from_ref(n)))
                .flatten()
                .collect();
            let head = heads.iter().find(|h| h.1 == t).and_then(|h| h.2);
            let (mut env, inputs) =
                (facts::env(&plan.graph, &names, submit), facts::live_inputs(plan, &names, &outputs, t));
            let n = crate::groups::size(&plan.graph, &names, &env.workers);
            let (op_keys, ticket) = (facts::op_keys(&plan.graph, &names), crate::chains::ticket(&names));
            let (bundle_at, options, mut state) = futures::try_join!(
                async { if let Some(h) = &env.bundle { self.blob_at(h).await } else { Ok(None) } },
                options::lease_options((&self.store, &self.catalog, t, &submit.options), &plan.graph, &names),
                facts::lease_state(&self.catalog, t, &heads, &columns, &op_keys),
            )?;
            if !plan.graph.edge_hashes.is_empty()
                && !submit.options.follow
                && submit.options.slices.is_empty()
                && !options::refreshes(&plan.graph, &names, &submit.options)
                && !columns.is_empty()
                && names.iter().all(|n| plan.graph.deps(n).is_empty())
            {
                let done =
                    crate::placement::ve_done_fragments(&self.catalog, &plan.graph, t, &names, &columns)
                        .await?;
                for (col, rec) in &columns {
                    let opk = names
                        .iter()
                        .find_map(|n| match (n, plan.graph.nodes.get(n)) {
                            (Name::Column { column, .. }, Some(Node::Column { op, .. })) if column == col => {
                                Some(op.op_key)
                            }
                            _ => None,
                        })
                        .unwrap_or(*rec);
                    for &fid in done.get(col).into_iter().flatten() {
                        let has_cell_file = state.files.iter().any(|f| {
                            f.table_id == t
                                && f.fragment == fid
                                && f.id != f.fragment
                                && f.retired.is_none()
                                && f.column_name.as_deref() == Some(col.as_str())
                                && f.op_key == Some(opk)
                        });
                        if has_cell_file
                            && !state.coverage.iter().any(|c| c.fragment == fid && c.column_name == *col)
                        {
                            let files_read = crate::gc::keep::reads(col, fid, &state.recipes, &state.files);
                            state.coverage.push(fg_model::record::Coverage {
                                table_id: t,
                                fragment: fid,
                                column_name: col.clone(),
                                op_key: opk,
                                files_read,
                                sample: None,
                                recipe: *rec,
                            });
                        }
                    }
                }
            }
            let per_row = n == 1
                && !submit.options.follow
                && head.is_some()
                && submit.options.limit.is_none()
                && facts::columns_of(&plan.graph, &names).is_some();
            let s = (&state.files[..], &state.coverage[..], &state.recipes[..]);
            let fragments = per_row.then(|| system::lacking_fragments(plan, (t, &names), &submit.options, s));
            if let Some(hash) = &env.bundle {
                env.bundle_at = bundle_at;
                if env.bundle_at.is_none() && !self.carried.lock().unwrap().iter().any(|c| c.0 == *hash) {
                    return Err(Error::Invalid(format!("bundle {hash} was not sent with the run")));
                }
            }
            let leases = if ticket.is_some() { n } else { 1 };
            let ir = LeaseIr { graph: valued.clone(), run: names, read: vec![] };
            let mut lease = Lease::new(job, GenId(0), t, Work::Graph(ir.encode()), 0..0);
            lease.blocks = 0..(n / leases) as i64;
            let ids = self.regen(&mut lease).await?;
            (lease.heads, lease.region.session) = (heads.clone(), ticket);
            (lease.lance, lease.state, lease.options) = (shared_lance.clone(), state, options);
            (lease.ttl_ms, lease.env, lease.inputs) = (self.config.lease_ttl.as_millis() as u64, env, inputs);
            crate::resume::fill(self, &mut lease, plan, &ir.run, &op_keys).await?;
            (lease.state.secrets, lease.region.fragments) = (shared_secrets.clone(), fragments);
            grants.push(self.ranks(lease, ids, leases).await?);
        }
        if grants.is_empty() {
            self.store_owed(record.bundle.as_deref()).await?;
            (record.status, record.finished) = (JobState::Succeeded, Some(now()));
            self.auto_tag(record).await?;
        }
        Ok((crate::edges::readers_first(grants), later, deferred))
    }
}

#[cfg(test)]
#[path = "tests/jobs.rs"]
mod tests;
