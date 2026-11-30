//! Jobs: planning a submitted graph IR, the job state machine, and the in-memory states that
//! `wait` reads.
//!
//! Planning decodes the IR, selects what runs and what is read, fetches the facts refusals need
//! (the recorded recipe or input of each column of the graph's tables, the tables each view
//! reads) in one pass over the catalog and head cache, and applies `fg_logic::refuse`. A refusal
//! is a typed `PlanError`, so callers raise it as a planning error; no job row exists for it.
//!
//! States: queued → running → succeeded, partial, failed or cancelled; terminal states never
//! change. An op whose every row failed fails the job; some failed rows make it partial. A job
//! record that cannot be stored fails the job, and `wait` reports why.

use crate::blocks::{Blocks, IdGrant};
use crate::{Out, Run, Shared};
use arrow_array::RecordBatch;
use datafusion::common::config::Dialect;
use datafusion::prelude::SessionContext;
use fg_logic::ir::{GraphSpec, LeaseIr, Name, Node, Selection};
use fg_logic::refuse::{self, Facts, PlanError, Recorded};
use fg_model::ids::{FileId, JobId, Key, Pos, TableId};
use fg_model::record::{Args, Job, JobState, TableKind, Time};
use fg_model::wire::{Lease, Work};
use fg_model::{Error, Result};
use fg_store::tables::{self, Change};
use fg_store::{catalog::Catalog, objstore::Store, sql, system};
use lance::deps::datafusion;
use lance::deps::datafusion::arrow::compute::concat_batches;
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
    Fail(String),
    Cancel,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Count {
    pub done: u64,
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

    /// Ends `job` in `state` once `stored` tells whether its record was stored.
    pub fn settle(&self, job: JobId, state: JobState, stored: Result<()>) {
        let status = match stored {
            Ok(()) => Status { state, reason: None },
            Err(e) => {
                let reason = Some(format!("the job record could not be stored: {e}"));
                Status { state: JobState::Failed, reason }
            }
        };
        let mut inner = self.0.lock().unwrap();
        let Some(tx) = inner.states.get(&job) else { return };
        tx.send_replace(status);
        inner.ended.push_back(job);
        while inner.ended.len() > KEPT {
            let old = inner.ended.pop_front().expect("over KEPT");
            inner.states.remove(&old);
        }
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
    }
}

/// The failure records of a round's parts, `(job, Part.errors)`, as one change of the `fg.errors`
/// dataset: one fragment, written here and committed in the round with the parts (core-model §2
/// "Call records"). `op` names the op of a job's column. `None` when no part failed a row.
pub async fn errors(
    store: &Store,
    catalog: &Catalog,
    blocks: &Blocks,
    parts: &[(JobId, &RecordBatch)],
    op: impl Fn(JobId, &str) -> Option<String>,
) -> Result<Option<Change>> {
    let failed: Vec<&(JobId, &RecordBatch)> = parts.iter().filter(|p| p.1.num_rows() > 0).collect();
    let Some(first) = failed.first() else { return Ok(None) };
    let t = system::errors_table(catalog).await?;
    let (block, time) = (blocks.block(t).await?, now());
    let rows: Vec<RecordBatch> = failed
        .iter()
        .map(|(job, r)| system::error_rows(r, *job, |c| op(*job, c), block, time))
        .collect::<Result<_>>()?;
    let rows = concat_batches(&rows[0].schema(), &rows)?;
    let pos: Vec<Pos> = (0..rows.num_rows() as i64).map(|i| Pos(vec![block, i])).collect();
    let mut columns = rows.columns().to_vec();
    columns[rows.schema().index_of("_pos")?] = Arc::new(Pos::to_arrow(&pos));
    let rows = RecordBatch::try_new(rows.schema(), columns)?;
    let id = FileId(blocks.files(1).await?.start);
    let file = tables::write_fragment(store, t, id, &rows).await?;
    Ok(Some(Change { table: t, files: vec![file], deletes: vec![], job: Some(first.0) }))
}

/// A planned job: what runs, what is read, and the fixed input versions.
#[derive(Debug)]
pub struct Plan {
    pub graph: GraphSpec,
    pub selection: Selection,
    /// Each existing table the graph names, with its head at planning.
    pub heads: BTreeMap<String, (TableId, Option<u64>)>,
}

pub async fn plan(store: &Store, catalog: &Catalog, ir: &[u8]) -> Result<Plan, ControlError> {
    let graph = GraphSpec::decode(ir)?;
    let selection = graph.select();
    let ctx = sql::context(store, catalog).await?;
    let mut facts = Facts::default();
    let mut names = BTreeSet::new();
    for (name, node) in &graph.nodes {
        names.extend(name.table().map(String::from));
        match (name, node) {
            (Name::Writer { source, .. }, _) => drop(names.insert(source.clone())),
            (_, n @ Node::Value { .. }) => names.extend(n.streams().into_iter().map(String::from)),
            (Name::View(v), Node::View { sql, .. }) => {
                let reads = view_reads(&ctx, sql)?;
                names.extend(reads.iter().cloned());
                facts.view_reads.insert(v.clone(), reads);
            }
            _ => {}
        }
    }
    let mut heads = BTreeMap::new();
    for name in names {
        let Some(t) = catalog.table_id(&name).await? else { continue };
        heads.insert(name.clone(), (t, catalog.head(t).await?));
        for r in catalog.recipes(t).await? {
            facts.columns.insert((name.clone(), r.column_name), Recorded::Computed(r.op_key));
        }
        let table = ctx.table_provider(name.as_str()).await;
        let table = table.map_err(|e| Error::Failed(format!("table {name}: {e}")))?;
        for f in table.schema().fields() {
            facts.columns.entry((name.clone(), f.name().clone())).or_insert(Recorded::Input);
        }
    }
    refuse::check(&graph, &selection, &facts)?;
    Ok(Plan { graph, selection, heads })
}

/// The user tables a view's SQL names.
fn view_reads(ctx: &SessionContext, sql: &str) -> Result<BTreeSet<String>> {
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("view {sql:?}: {e}"));
    let state = ctx.state();
    let statement = state.sql_to_statement(sql, &Dialect::Generic).map_err(|e| bad(&e))?;
    let tables = state.resolve_table_references(&statement).map_err(|e| bad(&e))?;
    let user = tables.iter().filter(|t| t.schema().is_none_or(|s| s != "fg"));
    Ok(user.map(|t| t.table().to_owned()).collect())
}

/// An output table of a job: the nodes writing it and the recipes they define.
struct Target {
    table: String,
    t: TableId,
    names: Vec<Name>,
    recipes: Vec<(String, Key, Args)>,
}

impl Shared {
    /// Plans `ir`, records the job and its recipes, and grants one lease per output table.
    pub(crate) async fn submit(&self, ir: &[u8]) -> Result<JobId, ControlError> {
        let plan = plan(&self.store, &self.catalog, ir).await?;
        let mut outputs: BTreeMap<String, Vec<Name>> = BTreeMap::new();
        for name in &plan.selection.run {
            let table = name.table().ok_or_else(|| Error::Invalid("values run from MVP 3 on".into()))?;
            outputs.entry(table.to_owned()).or_default().push(name.clone());
        }
        let mut targets = vec![];
        for (table, names) in outputs {
            let t = self.output(&table, &names).await?;
            let recipe = |n: &Name| match (n, plan.graph.nodes.get(n)) {
                (Name::Column { column, .. }, Some(node @ Node::Column { op, .. })) => {
                    let args = node.columns().into_iter().map(String::from).collect();
                    Some((column.clone(), op.op_key, Args(args)))
                }
                _ => None,
            };
            let recipes = names.iter().filter_map(recipe).collect();
            targets.push(Target { table, t, names, recipes });
        }
        let job = self.blocks.job().await?;
        self.claim(job, &targets)?;
        let submitted = now();
        let grants = match self.start(job, submitted, plan.graph, plan.heads, targets).await {
            Ok(grants) => grants,
            Err(e) => {
                self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
                let _ = self.catalog.put_job(&record(job, JobState::Failed, submitted)).await;
                return Err(e.into());
            }
        };
        self.jobs.begin(job);
        let run = Run { submitted, counts: BTreeMap::new(), open: grants.len() };
        self.runs.lock().unwrap().insert(job, run);
        if grants.is_empty() {
            self.finish(job, Event::End(vec![])).await;
        }
        for (lease, ids) in grants {
            self.intake.lock().unwrap().lease(lease.generation, job, ids);
            if self.out.send(Out::Lease(Box::new(lease))).await.is_err() {
                self.stop(job, Event::Fail("no node takes leases".into())).await;
                break;
            }
        }
        Ok(job)
    }

    /// Claims the columns `job` defines; a running job defining one with other code refuses it.
    fn claim(&self, job: JobId, targets: &[Target]) -> Result<(), ControlError> {
        let mut claims = self.claims.lock().unwrap();
        for t in targets {
            for (column, key, _) in &t.recipes {
                if let Some((other, k)) = claims.get(&(t.t, column.clone()))
                    && k != key
                {
                    let column = format!("{}.{column}", t.table);
                    return Err(ControlError::RecipeConflict { column, job: *other });
                }
            }
        }
        for t in targets {
            for (column, key, _) in &t.recipes {
                claims.insert((t.t, column.clone()), (job, *key));
            }
        }
        Ok(())
    }

    /// Records the job, its recipes and its grants: blocks and id blocks persisted first.
    async fn start(
        &self,
        job: JobId,
        submitted: Time,
        graph: GraphSpec,
        heads: BTreeMap<String, (TableId, Option<u64>)>,
        targets: Vec<Target>,
    ) -> Result<Vec<(Lease, IdGrant)>> {
        self.catalog.put_job(&record(job, JobState::Queued, submitted)).await?;
        let heads: Vec<(String, TableId, Option<u64>)> =
            heads.into_iter().map(|(n, (t, v))| (n, t, v)).collect();
        let mut grants = vec![];
        for Target { t, names, recipes, .. } in targets {
            for (column, op_key, args) in &recipes {
                self.catalog.set_recipe(t, column, *op_key, args).await?;
            }
            let (generation, mut ids) = (self.blocks.generation().await?, IdGrant::default());
            let first = self.blocks.ids(&mut ids).await?;
            let ir = LeaseIr { graph: graph.clone(), run: names, read: vec![] }.encode();
            let (mut lease, block) =
                (Lease::new(job, generation, t, Work::Graph(ir), first), self.blocks.block(t).await?);
            (lease.heads, lease.blocks) = (heads.clone(), block..block + 1);
            grants.push((lease, ids));
        }
        self.catalog.put_job(&record(job, JobState::Running, submitted)).await?;
        Ok(grants)
    }

    /// The output table of `names`: a view's or writers' table is created on first use; a
    /// column's table must exist.
    async fn output(&self, table: &str, names: &[Name]) -> Result<TableId> {
        match names.iter().find(|n| !matches!(n, Name::Column { .. })) {
            Some(Name::View(_)) => self.catalog.table(table, TableKind::View).await,
            Some(_) => self.catalog.table(table, TableKind::Op).await,
            None => self.table(table).await,
        }
    }
}

#[cfg(test)]
#[path = "tests/jobs.rs"]
mod tests;
