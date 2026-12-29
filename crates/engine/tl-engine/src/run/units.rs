//! One stage as units, and running them here.
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, runtime};
use tl_exec::UnitRef;
use tl_graph::{InputOrder, InvocationScope, OpKind, OpNode, PersistMode};
use tl_run::RunId;
use tl_types::{
    CasToken, PackReceipt, RowFilter, StageWork, TargetKey, UnitKey, WorkKind, WorkUnit, WorkVolume,
};
use tokio::sync::watch;

use crate::engine::LocalEngine;
use crate::seams::{UnitInput, UnitRequest};

/// Rows below which splitting costs more than it gains, and the most units of a stage.
const UNIT_ROWS: u64 = 4096;
const MAX_UNITS: u64 = 1024;

/// Everything about a stage but the numbers of its units. A peer gets it as one stored value.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Assignment {
    pub operation: Arc<OpNode>,
    pub work: StageWork,
    pub scope: String,
    pub inputs: Map<TargetKey, UnitInput>,
    pub file_version: Option<CasToken>,
    pub actor_state: Option<Vec<u8>>,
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
    /// The only rows to compute, in order.
    pub selected: Option<Vec<u64>>,
    pub assignment: Assignment,
    pub stop: watch::Receiver<bool>,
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
    /// Seconds that it ran and that it waited for a slot, where this process measured them.
    pub worker_s: Option<f64>,
    pub wait_s: Option<f64>,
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

/// Cut the driving rows into units. Only maps can be cut, and only if nothing else reads the same table whole.
pub(crate) fn split(op: &OpNode, work: &StageWork, rows: u64) -> Vec<Range<u64>> {
    let whole = || std::iter::once(0..rows).collect();
    let OpKind::Compute { call, .. } = &op.kind else { return Vec::new() };
    let Some(target) = driver(op) else { return Vec::new() };
    let side = |(slot, input): (&String, &tl_graph::InputRef)| {
        op.side_slot(slot) && TargetKey::from(input.target()) == target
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
        if let Some(rows) = rows {
            let target = driver(&self.operation).ok_or_else(|| invalid("this stage has no driving rows"))?;
            let input =
                request.inputs.get_mut(&target).ok_or_else(|| invalid("the driving rows are missing"))?;
            let len = rows.end - rows.start;
            input.rows = Some(rows);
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
    /// The units of this stage. One without selected rows is left out.
    pub fn units(&self) -> Vec<WorkUnit> {
        let count = self.assignment.splits.len().max(1);
        let units = (0..count).filter_map(|i| {
            let selected = match (&self.selected, self.assignment.splits.get(i)) {
                (Some(rows), Some(split)) => {
                    let own = |row: &&u64| split.contains(row);
                    let own: Vec<_> = rows.iter().filter(own).copied().collect();
                    if own.is_empty() {
                        return None;
                    }
                    Some(own)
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

    /// Run all units in this process. A unit that fails does not stop the others.
    pub async fn run_here(&self) -> Result<Vec<UnitRun>> {
        let services = self.engine.services();
        let tasks: Vec<_> = self.units().into_iter().map(|unit| self.run_unit(unit)).collect();
        let runs = stream::iter(tasks).buffered(services.slots.available_permits().max(1) * 2);
        let runs: Vec<Result<UnitRun>> = runs.collect().await;
        runs.into_iter().collect()
    }

    async fn run_unit(&self, unit: WorkUnit) -> Result<UnitRun> {
        let (partition, attempt, call_key) = (unit.partition, unit.attempt, self.call_key(&unit));
        let rows = self.assignment.rows(partition)?;
        let request = self.assignment.request(unit)?;
        let (outcome, worker_s, wait_s) =
            self.in_slot(self.engine.services().executor.execute(request)).await?;
        Ok(UnitRun {
            partition,
            attempt,
            worker: self.engine.peer_id().to_owned(),
            rows,
            call_key,
            outcome,
            earlier: Vec::new(),
            worker_s: Some(worker_s),
            wait_s: Some(wait_s),
        })
    }

    /// Do some work as soon as this process has a slot for it. Also returns how many seconds it took and how
    /// many it waited.
    pub async fn in_slot<T>(&self, work: impl Future<Output = T>) -> Result<(T, f64, f64)> {
        let queued = Instant::now();
        let mut stop = self.stop.clone();
        let _slot = tokio::select! {
            slot = self.engine.services().slots.clone().acquire_owned() => slot.map_err(runtime)?,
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
