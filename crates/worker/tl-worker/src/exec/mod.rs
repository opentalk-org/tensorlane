//! One stage of a unit: read its inputs, run it through `tl-exec` or `tl-sql`, and send the output where it is
//! needed.
mod blobs;
mod budget;
mod call;
mod earlier;
mod files;
mod input;
mod lag;
mod lanes;
mod once;
mod pack;
mod relation;
mod replicas;
mod report;
mod shuffle;
mod sink;
mod source;
mod tee;
mod values;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use tl_core::{Error, Result, invalid};
use tl_exec::{Earlier, Output, Task, WorkerCall, execute, replay_groups, retry_rows};
use tl_graph::{ComputeShape, OpKind};
use tl_mesh::PeerMesh;
use tl_sql::RetryPredicate;
use tl_storage::Storage;
use tl_tables::TableStore;
use tl_types::{RowFilter, WorkKind, WorkUnit};

use self::call::{Caller, Runner};
use self::input::{Given, Inputs};
use self::pack::Shelf;
use self::replicas::Replicas;
use self::report::Rows;
use self::shuffle::Shuffler;
use self::sink::{Targets, UnitSink};
use self::tee::{Tee, TeeConfig};
use self::values::StoredValues;
use crate::WorkerConfig;
use crate::fusion::{Link, Upstream};
use crate::lease::Reserved;
use crate::metrics::MetricCollector;
use crate::process::{Sampler, Session, Supplies, Warm};
use crate::runs::Stop;
use crate::stage::{InputSource, Operator, StageSpec};

pub use self::pack::read_receipt;
pub use self::report::UnitReport;

pub(crate) use self::blobs::{Blobs, Descriptor, DiskSpace, PACKED};
pub(crate) use self::budget::{Budget, plan};
pub(crate) use self::once::invoke_once;
pub(crate) use self::pack::Limits;
pub(crate) use self::source::Prefetched;

/// What every stage of a worker shares.
#[derive(Clone)]
pub(crate) struct Host {
    pub config: WorkerConfig,
    pub tables: TableStore,
    /// Tells this store apart from those of other workers in this process.
    pub store: u64,
    pub mesh: Option<Arc<PeerMesh>>,
    pub scratch: PathBuf,
    pub metrics: MetricCollector,
    /// Watches the GPU memory of all processes.
    pub gpu: Sampler,
    pub limits: Limits,
}

impl Host {
    /// The same host, whose metrics also tell what one unit took.
    pub fn for_unit(&self) -> Arc<Self> {
        Arc::new(Self { metrics: self.metrics.of_unit(), ..self.clone() })
    }
}

/// Fetch the input chunks of a unit that waits for its turn. `None` if they are not listed in the unit.
pub(crate) async fn prefetch(
    host: Arc<Host>,
    inputs: Vec<tl_types::Extent>,
    picks: Vec<usize>,
) -> Result<Prefetched> {
    let extents: Vec<_> = picks.iter().map(|&index| inputs[index].clone()).collect();
    let data = host.tables.storage().read(&extents).await?;
    Ok(Arc::new(picks.into_iter().zip(data).collect()))
}

/// Positions in `unit.inputs` of the chunks that the stage reads.
pub(crate) fn prefetchable(unit: &WorkUnit, spec: &StageSpec) -> Vec<usize> {
    let Some((width, columns)) = input::extent_columns(spec) else { return Vec::new() };
    let blocks = (0..unit.inputs.len()).step_by(width.max(1));
    let picks = blocks.flat_map(|start| columns.iter().map(move |column| start + column));
    picks.filter(|index| *index < unit.inputs.len()).collect()
}

/// A stage that is ready to run.
pub(crate) struct StageRun {
    pub host: Arc<Host>,
    pub unit: WorkUnit,
    pub spec: StageSpec,
    /// What this stage may use of the reservation.
    pub budget: Budget,
    pub reserved: Arc<Reserved>,
    pub blobs: Option<Arc<Blobs>>,
    pub upstream: Option<Upstream>,
    pub next: Option<Link>,
    pub prefetched: Option<Prefetched>,
    pub stop: Stop,
    /// Microseconds that the unit waited, and when that ended.
    pub waited_us: u64,
    pub started: Instant,
}

/// How the driver ended.
struct Ran {
    scopes: u64,
    /// Rows failed, and the rest of the unit is good.
    failure: Option<Error>,
    journal: Option<Vec<u8>>,
}

impl StageRun {
    /// `warm` is an idle process that the unit took over.
    pub async fn run(mut self, warm: Option<Warm>) -> Result<UnitReport> {
        let selected = self.unit.selected_parents.take();
        let first_row = self.spec.first_row();
        if selected.is_some() && relation::joins(&self.spec.operation) {
            return Err(invalid("rows can only be selected from a query with one input"));
        }
        let filter = match &self.spec.work.row_filter {
            RowFilter::Map(filter) => Some(filter),
            _ => None,
        };
        let positions = match (&selected, filter) {
            (Some(rows), _) => Some(relative(rows, first_row)?),
            // The predicate chooses among the rows that failed before.
            (None, Some(filter)) => Some(filter.failures.keys().copied().collect()),
            (None, None) => None,
        };
        // Only a map can retry rows by itself, and only it can ask a predicate which ones.
        let retried = positions.is_some() && (filter.is_some() || self.retries_rows());
        let selection: Option<Arc<[u64]>> = positions.clone().filter(|_| !retried).map(Into::into);
        if let Some(selection) = &selection {
            self.spec.select(selection.len() as u64)?;
        }
        let sparse = self.next.is_none() && self.spec.shuffle.is_none();
        let targets = self.targets()?;
        // Results of temporary stages must not reach the store in any form.
        let reuses = targets.tee.as_ref().filter(|_| self.spec.work.value_policy.is_some());
        let values = reuses.map(|tee| {
            let (host, scope) = (&self.host, self.spec.scope.clone());
            let (op_hash, ram) = (self.spec.operation.op_hash.clone(), self.budget.tee.ram / 4);
            StoredValues::new(host.tables.clone(), host.store, scope, op_hash, tee.extras(), ram)
        });
        let given = Given {
            upstream: self.upstream.take(),
            prefetched: self.prefetched.take(),
            selection,
            values,
            waiting: self.budget.waiting,
        };
        let mut sink = UnitSink::new(&self.spec.operation, targets, sparse);
        // An overflow makes the comparison read its inputs again, which neither a shuffle nor the running stage
        // before this one can repeat.
        let repeatable = given.upstream.is_none() && !self.reads_shuffle();
        let earlier = match self.spec.earlier.take().filter(|_| repeatable) {
            // It only saves calls. Without it, all of them are made.
            Some(earlier) => {
                let loaded = earlier.load(&self.host, &self.unit, &self.spec, self.budget.waiting).await;
                loaded.unwrap_or_default()
            }
            None => None,
        };
        let inputs = Inputs::new(&self.host, &self.unit, &self.spec, given).await?;

        let mut kept = Vec::new();
        let ran = match positions.as_deref() {
            Some(positions) if retried => self.retry(&inputs, &mut sink, warm, positions, &mut kept).await?,
            _ if matches!(self.spec.operation.kind, OpKind::Compute { .. }) => {
                self.compute(&inputs, &mut sink, warm, earlier).await?
            }
            _ => self.relation(&inputs, &mut sink).await?,
        };
        let values = inputs.into_values();
        if let Some(values) = &values {
            values.flush().await?;
        }
        let selected = if retried { Some(kept.as_slice()) } else { positions.as_deref() };
        let rows =
            Rows { first: first_row, selected: selected.map(|rows| report::absolute(rows, first_row)) };
        self.report(sink, ran, rows, values).await
    }

    fn retries_rows(&self) -> bool {
        let op = &self.spec.operation;
        op.actors.is_empty()
            && op.projection_slot() == Some("row")
            && matches!(self.spec.work.work, WorkKind::Chunk { .. })
    }

    fn reads_shuffle(&self) -> bool {
        self.spec.inputs.values().any(|table| matches!(table.source, InputSource::Shuffle { .. }))
    }

    fn targets(&mut self) -> Result<Targets> {
        let (host, unit, spec) = (&self.host, &self.unit, &self.spec);
        let shelf = Shelf {
            storage: host.tables.storage().clone(),
            mesh: host.mesh.clone(),
            scope: spec.scope.clone(),
        };
        let tee = TeeConfig {
            shelf,
            ports: spec.operation.outputs.len(),
            share: self.budget.tee,
            dir: host.scratch.clone(),
            limits: host.limits,
            metrics: host.metrics.clone(),
        };
        let shuffle = spec.shuffle.as_ref();
        if (self.next.is_some() || shuffle.is_some()) && spec.operation.outputs.len() != 1 {
            return Err(invalid("rows of several ports can only go to the store"));
        }
        Ok(Targets {
            tee: unit.persist.durable().then(|| Tee::open(tee)).transpose()?,
            shuffle: shuffle.map(|output| Shuffler::new(host.mesh.as_ref(), unit, output)).transpose()?,
            next: self.next.take(),
            blobs: self.blobs.clone(),
        })
    }

    /// As many worker processes as the unit reserved.
    fn replicas<'a>(&'a self, task: Task<'a>, warm: Option<Warm>) -> Result<Replicas<'a>> {
        let first = self.caller(task, warm)?;
        let others = (1..self.budget.processes).map(|_| self.caller(task, None)).collect::<Result<_>>()?;
        Ok(Replicas { first, others })
    }

    fn caller<'a>(&'a self, task: Task<'a>, warm: Option<Warm>) -> Result<Caller<'a>> {
        let op = task.operation;
        let runner = match self.spec.operator.as_ref() {
            None => return Err(invalid(format!("no operator for {}", op.id))),
            Some(Operator::Local(_)) if !op.actors.is_empty() => {
                return Err(invalid("an actor needs a worker process"));
            }
            Some(Operator::Local(operator)) => Runner::Local(&**operator),
            Some(Operator::Process(process)) => {
                let known = process.operation();
                if (&known.id, &known.op_hash) != (&op.id, &op.op_hash) {
                    return Err(invalid("the worker process belongs to another operation"));
                }
                let supplies = Supplies {
                    state: self.spec.actor_state.clone(),
                    warm,
                    lease: Some(self.reserved.clone()),
                    blobs: self.blobs.clone(),
                    logs: self.spec.logs.clone(),
                    metrics: Some(self.host.metrics.clone()),
                    gpu: (self.budget.reserved.gpu_millis > 0).then(|| self.host.gpu.clone()),
                };
                Runner::Process(Session::new(process, supplies)?.into())
            }
        };
        Ok(Caller {
            task,
            unit: &self.unit,
            runner,
            stop: Some(self.stop.clone()),
            metrics: Some(self.host.metrics.clone()),
            timeout: None,
            sample: None,
            evidence: self.spec.evidence.clone(),
        })
    }

    fn task<'a>(&'a self, units: &'a [tl_exec::AssignedUnit]) -> Task<'a> {
        Task {
            execution: &self.unit.run_id,
            dependencies: &self.unit.unit_key.0,
            attempt: u64::from(self.unit.attempt).max(1),
            operation: &self.spec.operation,
            stage: &self.spec.work,
            units,
            checkpoints: &self.spec.checkpoints,
        }
    }

    async fn compute(
        &self,
        inputs: &Inputs<'_>,
        sink: &mut UnitSink,
        warm: Option<Warm>,
        earlier: Option<Earlier>,
    ) -> Result<Ran> {
        let units = [self.spec.assigned(&self.unit)?];
        let task = self.task(&units);
        let mut caller = self.replicas(task, warm)?;
        let result = match earlier {
            Some(earlier) => replay_groups(task, inputs, &mut caller, sink, earlier).await,
            None => execute(task, inputs, &mut caller, sink).await,
        };
        let (scopes, failure) = match result {
            Ok(scopes) => (scopes, None),
            Err(error @ Error::Call(_)) if self.may_be_partial(sink) => {
                let known = units[0].rows.ok_or_else(|| error.clone())?;
                (known, Some(error))
            }
            Err(error) => return Err(error),
        };
        let journal = caller.close().await?;
        Ok(Ran { scopes, failure, journal })
    }

    /// Whether a failed call leaves results that a retry of the other rows can complete.
    fn may_be_partial(&self, sink: &mut UnitSink) -> bool {
        let op = &self.spec.operation;
        let expands = matches!(op.kind, OpKind::Compute { shape: ComputeShape::Expand1ToN, .. });
        let gaps = sink.missing().is_some_and(|gaps| !gaps.is_empty());
        op.actors.is_empty() && (gaps || expands && sink.can_be_cut() && self.spec.shuffle.is_none())
    }

    async fn retry(
        &self,
        inputs: &Inputs<'_>,
        sink: &mut UnitSink,
        warm: Option<Warm>,
        positions: &[u64],
        kept: &mut Vec<u64>,
    ) -> Result<Ran> {
        if positions.is_empty() {
            return Ok(Ran { scopes: 0, failure: None, journal: None });
        }
        let units = [self.spec.assigned(&self.unit)?];
        let task = self.task(&units);
        let mut caller = self.replicas(task, warm)?;
        let result = if let RowFilter::Map(retry) = &task.stage.row_filter {
            let filter = RetryPredicate::bind(&retry.predicate, &retry.job, &retry.columns, &retry.failures)?;
            let op = &task.operation.id.0;
            // The driver does not tell which rows the predicate left over.
            let mut select = |rows: &[u64], names: &[String], pages: &[arrow_array::RecordBatch]| {
                let keep = filter.select(op, rows, names, pages)?;
                kept.extend(rows.iter().zip(&keep).filter(|(_, keep)| **keep).map(|(row, _)| *row));
                Ok(keep)
            };
            retry_rows(task, inputs, positions, &mut caller, sink, Some(&mut select)).await
        } else {
            kept.extend(positions);
            retry_rows(task, inputs, positions, &mut caller, sink, None).await
        };
        let failure = match result {
            Ok(()) => None,
            Err(error @ Error::Call(_)) if self.may_be_partial(sink) => Some(error),
            Err(error) => return Err(error),
        };
        let journal = caller.close().await?;
        Ok(Ran { scopes: kept.len() as u64, failure, journal })
    }
}

/// Positions within the unit of increasing table rows.
fn relative(rows: &[u64], first_row: u64) -> Result<Vec<u64>> {
    let ordered = !rows.is_empty() && rows.is_sorted_by(|a, b| a < b);
    let relative: Option<Vec<_>> = rows.iter().map(|row| row.checked_sub(first_row)).collect();
    relative
        .filter(|_| ordered)
        .ok_or_else(|| invalid("the selected rows are not increasing rows of this unit"))
}
