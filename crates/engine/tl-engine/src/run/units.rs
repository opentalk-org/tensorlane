//! One stage as units, and running them here.
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, runtime};
use tl_exec::UnitRef;
use tl_graph::{Arg, Delivery, InputOrder, InvocationScope, OpKind, OpNode, OutputDelivery, PersistMode};
use tl_run::RunId;
use tl_types::{
    CasToken, Emitted, LogLine, PackReceipt, RowFilter, StageWork, TargetKey, UnitKey, WorkKind, WorkUnit,
    WorkVolume,
};
use tokio::sync::{Semaphore, watch};

use super::follow::align::{side_by_side, within};
use super::follow::moves::Span;
use crate::engine::LocalEngine;
use crate::progress::Live;
use crate::seams::{EarlierResult, SecretGrants, UnitInput, UnitLogs, UnitRequest};

/// Rows below which splitting costs more than it gains, and the most units of a stage.
pub(crate) const UNIT_ROWS: u64 = 4096;
const MAX_UNITS: u64 = 1024;

/// Everything about a stage but the numbers of its units. A peer gets it as one stored value.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Assignment {
    pub operation: Arc<OpNode>,
    pub work: StageWork,
    pub scope: String,
    pub inputs: Map<TargetKey, UnitInput>,
    /// Rows of inputs that belong to the driving rows, where those are only some of them.
    pub picks: Map<TargetKey, Vec<Span>>,
    pub file_version: Option<CasToken>,
    pub actor_state: Option<Vec<u8>>,
    /// What earlier runs left of the only call of the stage. See `follows`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emitted: Option<Emitted>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier: Option<EarlierResult>,
    /// Driving rows of each unit. Without any, the only unit reads its inputs whole.
    pub splits: Vec<Range<u64>>,
}

/// A stage that is ready to run.
pub(crate) struct Job {
    pub engine: LocalEngine,
    pub run_id: RunId,
    pub stage: String,
    pub key: Hash,
    pub persist: PersistMode,
    /// The only rows to compute, in order. See `choose`.
    pub selected: Option<Vec<u64>>,
    pub assignment: Assignment,
    /// What the operation declares. It never becomes part of the assignment, which is stored.
    pub secrets: Arc<SecretGrants>,
    pub stop: watch::Receiver<bool>,
    pub live: Arc<Live>,
    /// Units of the run that may be at work at once, if it has a limit of its own.
    pub limit: Option<Arc<Semaphore>>,
}

/// What became of a unit.
pub(crate) struct UnitRun {
    pub partition: u32,
    pub attempt: u32,
    pub worker: String,
    pub rows: Option<Range<u64>>,
    pub call_key: Hash,
    pub outcome: Result<PackReceipt>,
    /// Receipts of earlier attempts that finished other calls, the newest first.
    pub earlier: Vec<PackReceipt>,
    /// Seconds that it ran and that it waited for its resources, as far as anybody measured them.
    pub worker_s: Option<f64>,
    pub wait_s: Option<f64>,
    /// What the calls wrote.
    pub logs: Vec<LogLine>,
    /// What a call left that failed.
    pub emitted: Option<Emitted>,
}

pub(crate) fn seconds(micros: u64) -> f64 {
    Duration::from_micros(micros).as_secs_f64()
}

/// Rows and failed calls of a unit, for whoever follows the run.
pub(crate) fn tally(outcome: &Result<PackReceipt>, rows: Option<&Range<u64>>) -> (u64, u64) {
    match outcome {
        Ok(receipt) => (receipt.rows, receipt.details.failures.len() as u64),
        Err(_) => (0, rows.map_or(1, |rows| rows.end - rows.start)),
    }
}

/// Seconds that a unit ran and waited. The worker knows best how much of its time was which.
pub(crate) fn times(outcome: &Result<PackReceipt>, (ran, waited): (f64, f64)) -> (Option<f64>, Option<f64>) {
    let usage = outcome.as_ref().ok().and_then(|receipt| receipt.details.usage.as_ref());
    let own = usage.and_then(|usage| usage.worker_us).map_or(ran, seconds);
    let queued = usage.and_then(|usage| usage.wait_us).map_or(0.0, seconds);
    (Some(own), Some(waited + queued))
}

pub(crate) fn take(logs: &UnitLogs) -> Vec<LogLine> {
    std::mem::take(&mut *logs.lock().unwrap_or_else(PoisonError::into_inner))
}

/// Whether an error is about more than the calls that it stopped. A refused call can be made by somebody else.
pub(crate) fn fatal(error: &Error) -> bool {
    !matches!(error, Error::Call(_) | Error::PermissionDenied(_))
}

/// Whether a stage is one call that takes or delivers rows one by one, so that a retry can be held to what the
/// failed call did. Nothing is written down of secrets.
pub(crate) fn follows(op: &OpNode) -> bool {
    let OpKind::Compute { call, .. } = &op.kind else { return false };
    let once = matches!(call.scope, InvocationScope::Once | InvocationScope::Global);
    let takes = |arg: &Arg| matches!(arg, Arg::Input { delivery: Delivery::Iterator, .. });
    once && op.actors.is_empty()
        && op.secret_names().is_empty()
        && (call.output == OutputDelivery::Iterator || call.args.values().any(takes))
}

/// The table whose rows are the calls of an operation, if each call has one.
pub(crate) fn driver(op: &OpNode) -> Option<TargetKey> {
    let slot = match &op.kind {
        OpKind::Compute { call, .. } if call.scope == InvocationScope::Row => "row",
        OpKind::Sql(spec) if spec.aligned => "$in0",
        _ => return None,
    };
    op.inputs.get(slot).map(|input| TargetKey::from(input.target()))
}

/// Cut the driving rows into units. Only maps can be cut, and only if nothing else reads the same tables whole.
pub(crate) fn split(op: &OpNode, work: &StageWork, rows: u64) -> Vec<Range<u64>> {
    let whole = || std::iter::once(0..rows).collect();
    let OpKind::Compute { call, .. } = &op.kind else { return Vec::new() };
    if driver(op).is_none() {
        return Vec::new();
    }
    let cut = side_by_side(op);
    let side = |(slot, input): (&String, &tl_graph::InputRef)| {
        op.side_slot(slot) && cut.contains(&TargetKey::from(input.target()))
    };
    let together = !op.actors.is_empty() || call.order != InputOrder::Input;
    if together || !matches!(work.row_filter, RowFilter::All) || op.inputs.iter().any(side) {
        return whole();
    }
    let size = UNIT_ROWS.max(rows.div_ceil(MAX_UNITS));
    match rows {
        0 => whole(),
        _ => (0..rows).step_by(size as usize).map(|start| start..rows.min(start + size)).collect(),
    }
}

impl Assignment {
    pub fn request(&self, unit: WorkUnit) -> Result<UnitRequest> {
        let rows = self.rows(unit.partition)?;
        let mut request = self.whole(unit);
        for (target, spans) in &self.picks {
            let input = request.inputs.get_mut(target).ok_or_else(|| invalid("a picked row has no table"))?;
            let picked = within(spans, &rows.clone().unwrap_or(0..u64::MAX));
            // An argument that all calls share still needs the whole table.
            let shared = self.operation.inputs.iter().any(|(slot, input)| {
                self.operation.side_slot(slot) && TargetKey::from(input.target()) == *target
            });
            if !shared {
                let ends = picked.first().zip(picked.last());
                input.rows = Some(ends.map_or(0..0, |(first, last)| first.start..last.end));
            }
            input.picked = Some(picked);
        }
        if let Some(rows) = rows {
            let target = driver(&self.operation).ok_or_else(|| invalid("this stage has no driving rows"))?;
            let len = rows.end - rows.start;
            let mut cut = side_by_side(&self.operation);
            cut.insert(target);
            for target in cut.iter().filter(|target| !self.picks.contains_key(*target)) {
                let input = request.inputs.get_mut(target);
                input.ok_or_else(|| invalid("the driving rows are missing"))?.rows = Some(rows.clone());
            }
            let key = digest("unit-part", [self.work.canonical_op_hash.as_str(), &request.unit.unit_key.0]);
            request.work.work = WorkKind::Chunk { key, rows: len };
            request.work.volume = WorkVolume::Exact { chunks: 1, rows_upper_bound: len };
        }
        Ok(request)
    }

    /// A unit with all rows of its inputs.
    pub fn whole(&self, unit: WorkUnit) -> UnitRequest {
        UnitRequest {
            unit,
            operation: self.operation.clone(),
            work: self.work.clone(),
            scope: self.scope.clone(),
            inputs: self.inputs.clone(),
            file_version: self.file_version.clone(),
            actor_state: self.actor_state.clone(),
            secrets: Arc::default(),
            logs: UnitLogs::default(),
            earlier: self.earlier.clone(),
            evidence: self.emitted.clone().map(|emitted| Arc::new(Mutex::new(emitted))),
        }
    }

    pub fn rows(&self, partition: u32) -> Result<Option<Range<u64>>> {
        if self.splits.is_empty() && partition == 0 {
            return Ok(None);
        }
        let rows = self.splits.get(partition as usize).cloned();
        rows.map(Some).ok_or_else(|| invalid(format!("the stage has no unit {partition}")))
    }
}

impl Job {
    /// Compute only `rows` of all `calls`. A query of several tables computes the others as well.
    pub fn choose(&mut self, rows: Vec<u64>, calls: u64) {
        let Assignment { operation, splits, .. } = &mut self.assignment;
        let tables: Set<_> = operation
            .inputs
            .keys()
            .map(|slot| slot.split_once('.').map_or(&**slot, |(table, _)| table))
            .collect();
        if splits.is_empty() && driver(operation).is_some() && tables.len() == 1 {
            // Only a unit with driving rows can leave some of them out.
            splits.push(0..calls);
        }
        self.selected = Some(rows);
    }

    /// The units of this stage. One without selected rows is left out.
    pub fn units(&self) -> Vec<WorkUnit> {
        let count = self.assignment.splits.len().max(1);
        let units = (0..count).filter_map(|i| {
            let selected = match (&self.selected, self.assignment.splits.get(i)) {
                (Some(rows), Some(split)) => {
                    let place = |end: u64| rows.partition_point(|row| *row < end);
                    let own = &rows[place(split.start)..place(split.end)];
                    if own.is_empty() {
                        return None;
                    }
                    Some(own.to_vec())
                }
                _ => None,
            };
            let partition = u32::try_from(i).ok()?;
            let key =
                if count == 1 { self.key.clone() } else { digest("unit-part", [&self.key, &i.to_string()]) };
            Some(WorkUnit {
                run_id: self.run_id.clone(),
                stage: self.stage.clone(),
                node: self.assignment.operation.id.clone(),
                partition,
                attempt: 1,
                unit_key: UnitKey(key),
                persist: self.persist,
                inputs: Vec::new(),
                selected_parents: selected,
                prefer_peers: Vec::new(),
            })
        });
        units.collect()
    }

    pub fn call_key(&self, unit: &WorkUnit) -> Hash {
        let part = UnitRef::Chunk(unit.unit_key.0.clone());
        digest("call-v1", [self.key.as_str(), part.key()])
    }

    /// What runs a unit in this process, with the values that the operation declares.
    pub fn request(&self, unit: WorkUnit) -> Result<UnitRequest> {
        Ok(UnitRequest { secrets: self.secrets.clone(), ..self.assignment.request(unit)? })
    }

    /// The same for a unit that gets its driving rows from the stage before it.
    pub fn streamed(&self, unit: WorkUnit) -> UnitRequest {
        UnitRequest { secrets: self.secrets.clone(), ..self.assignment.whole(unit) }
    }

    /// Run all units in this process. A unit that fails does not stop the others.
    pub async fn run_here(&self) -> Result<Vec<UnitRun>> {
        let services = self.engine.services();
        let tasks: Vec<_> = self.units().into_iter().map(|unit| self.run_unit(unit)).collect();
        let runs = stream::iter(tasks).buffered(services.slots.available_permits().max(1) * 2);
        let runs: Vec<Result<UnitRun>> = runs.collect().await;
        runs.into_iter().collect()
    }

    async fn run_unit(&self, unit: WorkUnit) -> Result<UnitRun> {
        self.execute(self.assignment.rows(unit.partition)?, self.request(unit)?).await
    }

    /// Run a unit of a query that this stage has to know about.
    pub async fn run_other(&self, assignment: &Assignment, unit: WorkUnit) -> Result<UnitRun> {
        self.execute(assignment.rows(unit.partition)?, assignment.request(unit)?).await
    }

    async fn execute(&self, rows: Option<Range<u64>>, request: UnitRequest) -> Result<UnitRun> {
        let WorkUnit { partition, attempt, .. } = request.unit;
        let call_key = self.call_key(&request.unit);
        let (logs, evidence) = (request.logs.clone(), request.evidence.clone());
        let (node, worker) = (request.unit.node.clone(), self.engine.peer_id());
        let work = async {
            let unit = self.live.assigned(&node, worker);
            (self.engine.services().executor.execute(request).await, unit)
        };
        let ((outcome, unit), ran, waited) = self.in_slot(work).await?;
        unit.sealed(&node, tally(&outcome, rows.as_ref()), Duration::from_secs_f64(ran));
        let (worker_s, wait_s) = times(&outcome, (ran, waited));
        Ok(UnitRun {
            partition,
            attempt,
            worker: worker.to_owned(),
            rows,
            call_key,
            outcome,
            earlier: Vec::new(),
            worker_s,
            wait_s,
            logs: take(&logs),
            emitted: evidence.map(|left| left.lock().unwrap_or_else(PoisonError::into_inner).clone()),
        })
    }

    /// Do some work as soon as this process has a slot for it. Also returns how many seconds it took and how
    /// many it waited.
    pub async fn in_slot<T>(&self, work: impl Future<Output = T>) -> Result<(T, f64, f64)> {
        let queued = Instant::now();
        let mut stop = self.stop.clone();
        let slot = async {
            // First the limit of the run, so that it never holds a slot that it cannot use.
            let own = match &self.limit {
                Some(limit) => Some(limit.acquire().await.map_err(runtime)?),
                None => None,
            };
            Ok::<_, Error>((own, self.engine.services().slots.acquire().await.map_err(runtime)?))
        };
        let _slot = tokio::select! {
            slot = slot => slot?,
            () = stopped(&mut stop) => return Err(cancelled()),
        };
        let started = Instant::now();
        let done = tokio::select! {
            done = work => done,
            () = stopped(&mut stop) => return Err(cancelled()),
        };
        Ok((done, started.elapsed().as_secs_f64(), (started - queued).as_secs_f64()))
    }
}

pub(crate) fn cancelled() -> Error {
    runtime("the run was cancelled")
}

/// Wait until the run has to stop. Never returns for one that ends by itself.
pub(crate) async fn stopped(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// Tables that an operation reads.
pub(crate) fn sources(op: &OpNode) -> Set<TargetKey> {
    let read = op.inputs.iter().filter(|(slot, _)| !tl_graph::is_actor_slot(slot));
    read.map(|(_, input)| TargetKey::from(input.target())).collect()
}
