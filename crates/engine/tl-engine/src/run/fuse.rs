//! Stages that hand their rows to the next one in memory. A table that nobody keeps and one stage reads never
//! has to be written at all.
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Error, Result, digest, invalid};
use tl_graph::{InputOrder, NodeId, OpKind, OpNode, PersistMode, is_actor_slot};
use tl_types::{MaskSpec, PackReceipt, RowFilter, StageWork, UnitKey, WorkKind, WorkUnit, WorkVolume};

use super::Run;
use super::follow::align::side_by_side;
use super::stage::{StageEnd, StageTask};
use super::units::{Job, UnitRun, driver, sources, take, tally, times};

/// Stages from the first to the last, each of which reads what the one before it returns.
pub(crate) struct Chain {
    stages: Vec<usize>,
    jobs: Vec<Job>,
}

pub(crate) struct ChainEnd {
    pub stages: Vec<usize>,
    /// The units of each stage. After an error, the stages have to run one after another.
    pub runs: Result<Vec<Vec<UnitRun>>>,
}

/// What a running task leaves.
pub(crate) enum End {
    Stage(Box<StageEnd>),
    Chain(ChainEnd),
}

/// Whether the rows of an operation follow from those of its input alone, in the same order.
fn plain(op: &OpNode) -> bool {
    let ordered = match &op.kind {
        OpKind::Compute { call, .. } => call.order == InputOrder::Input,
        // A chain passes on values alone, and not where they come from.
        OpKind::Sql(spec) => spec.system_inputs.is_empty(),
        _ => false,
    };
    ordered && op.actors.is_empty() && !op.inputs.keys().any(|slot| is_actor_slot(slot))
}

/// Whether an operation can take its driving rows from `parent` while they are computed.
fn streams(op: &OpNode, parent: &NodeId) -> bool {
    let side = |(slot, input): (&String, &tl_graph::InputRef)| input.node == *parent && op.side_slot(slot);
    op.stream_driver().is_some() && op.pulls_from(std::slice::from_ref(parent)) && !op.inputs.iter().any(side)
}

impl Run {
    /// The stages that can run together, beginning with one that is ready. `here` means that no peer takes units.
    pub(super) fn chain(&self, first: usize, here: bool) -> Vec<usize> {
        let mut stages = vec![first];
        if !self.engine.services().executor.fuses() || !self.fusible(first, here) {
            return stages;
        }
        while let Some(next) = stages.last().and_then(|last| self.follower(*last, here)) {
            stages.push(next);
        }
        stages
    }

    /// Whether a stage computes all of its rows anew and nothing has to be known about them before.
    fn fusible(&self, index: usize, here: bool) -> bool {
        let (plan, op) = (&self.prepared.plan, self.operation(index));
        let stage = &plan.stages()[index];
        let services = self.engine.services();
        plain(op)
            // Units with secrets never leave this process.
            && (here || !op.secret_names().is_empty())
            && services.executor.accepts(op)
            && op.loop_stage().is_none()
            && !self.unfused.contains(&index)
            && !plan.hidden().contains(&op.id)
            && !plan.report().pending.contains(&op.id)
            && stage.mask == MaskSpec::None
            && matches!(stage.row_filter, RowFilter::All)
            && self.patch(index).is_none()
            && !self.pairs(op)
            && !self.request.retry.as_ref().is_some_and(|retry| retry.saved.contains_key(&op.id))
    }

    /// The only stage that reads the table of another one, if it can do so without the table.
    fn follower(&self, index: usize, here: bool) -> Option<usize> {
        let (plan, op) = (&self.prepared.plan, self.operation(index));
        if op.persist.durable() || op.outputs.len() != 1 {
            return None;
        }
        let reads = |other: &&OpNode| {
            !self.sealed(&other.id) && other.inputs.values().any(|input| input.node == op.id)
        };
        let mut readers = plan.graph().nodes.values().filter(reads);
        let next = readers.next().filter(|_| readers.next().is_none())?;
        let gated = plan.gate(&next.id).is_some_and(|gate| !self.sealed(gate));
        let known = |target: &tl_types::TargetKey| target.node == op.id || self.table(target).is_some();
        // Rows of another table cannot be cut like rows that nobody has counted yet.
        let alone = side_by_side(next).iter().all(|target| target.node == op.id);
        if gated || !alone || !streams(next, &op.id) || !sources(next).iter().all(known) {
            return None;
        }
        let stage = plan.stages().iter().position(|stage| stage.node_id == next.id)?;
        self.fusible(stage, here).then_some(stage)
    }

    pub(super) fn fuse(&self, stages: Vec<usize>) -> Result<Chain> {
        let mut jobs = Vec::<Job>::with_capacity(stages.len());
        for (place, &index) in stages.iter().enumerate() {
            let mut job = match jobs.last() {
                None => self.task(index, None)?.job,
                Some(previous) => {
                    let before = previous.assignment.operation.id.clone();
                    let work = StageWork {
                        work: WorkKind::Dynamic,
                        volume: WorkVolume::Dynamic { blocked_by: vec![before.clone()] },
                        ..self.prepared.plan.stages()[index].clone()
                    };
                    let key = digest("fused-v1", [previous.key.as_str(), &self.operation(index).id.0]);
                    self.job(index, work, key, Vec::new(), Some(&before), self.restores(index))?
                }
            };
            if place + 1 < stages.len() {
                job.persist = PersistMode::Ephemeral;
            }
            jobs.push(job);
        }
        Ok(Chain { stages, jobs })
    }

    /// Accept the stages of a chain. The last one still has to make its table, which its task does.
    pub(super) async fn finish_chain(
        &mut self,
        stages: &[usize],
        mut runs: Vec<Vec<UnitRun>>,
    ) -> Result<Option<StageTask>> {
        let last = runs.pop().ok_or(Error::PlanStale)?;
        let mut before = None;
        for (&index, runs) in stages.iter().zip(runs) {
            let end = self.task(index, before.as_ref())?.pass(runs).await;
            self.finish_stage(end).await?;
            before = Some(self.operation(index).id.clone());
        }
        let &index = stages.last().ok_or(Error::PlanStale)?;
        if self.sealed(&self.operation(index).id) {
            return Ok(None);
        }
        let mut task = self.task(index, before.as_ref())?;
        task.delivered = Some(last);
        Ok(Some(task))
    }
}

impl Chain {
    pub async fn run(self) -> ChainEnd {
        let runs = self.run_units().await;
        ChainEnd { stages: self.stages, runs }
    }

    async fn run_units(&self) -> Result<Vec<Vec<UnitRun>>> {
        let first = self.jobs.first().ok_or(Error::PlanStale)?;
        let slots = first.engine.services().slots.available_permits().max(1) * 2;
        let tasks: Vec<_> = first.units().into_iter().map(|unit| self.run_unit(first, unit)).collect();
        let done: Vec<Vec<UnitRun>> = stream::iter(tasks).buffered(slots).try_collect().await?;
        let mut stages: Vec<Vec<UnitRun>> = self.jobs.iter().map(|_| Vec::new()).collect();
        for (stage, run) in done.into_iter().flat_map(|unit| unit.into_iter().enumerate()) {
            stages[stage].push(run);
        }
        // From here on nothing repeats these units.
        for (job, runs) in self.jobs.iter().zip(&stages) {
            for run in runs {
                let took = Duration::from_secs_f64(run.worker_s.unwrap_or_default());
                job.live.delivered(&job.assignment.operation.id, tally(&run.outcome, None), took);
            }
        }
        for place in 1..stages.len() {
            let (known, next) = stages.split_at_mut(place);
            let rows = known[place - 1].iter().map(|run| run.outcome.as_ref().map_or(0, |unit| unit.rows));
            let by_call = driver(&self.jobs[place].assignment.operation).is_some();
            renumber(&mut next[0], rows, by_call);
        }
        Ok(stages)
    }

    async fn run_unit(&self, first: &Job, unit: WorkUnit) -> Result<Vec<UnitRun>> {
        let rows = first.assignment.rows(unit.partition)?;
        let mut chain = vec![first.request(unit)?];
        for (job, stage) in self.jobs.iter().zip(&self.stages).skip(1) {
            let before = &chain[chain.len() - 1].unit;
            let id = &job.assignment.operation.id;
            let unit = WorkUnit {
                stage: stage.to_string(),
                node: id.clone(),
                unit_key: UnitKey(digest("fused-v1", [&before.unit_key.0, &id.0])),
                persist: job.persist,
                ..before.clone()
            };
            chain.push(job.streamed(unit));
        }
        let units: Vec<_> =
            chain.iter().map(|request| (request.unit.clone(), request.logs.clone())).collect();
        let executor = first.engine.services().executor.clone();
        let (live, worker) = (&first.live, first.engine.peer_id());
        let work = async {
            // If any unit fails, all stages run again one by one, and count then.
            let _tried: Vec<_> = units.iter().map(|(unit, _)| live.tried(&unit.node, worker)).collect();
            executor.execute_fused(chain).await
        };
        let (receipts, ran, waited) = first.in_slot(work).await?;
        let receipts = receipts?;
        if receipts.len() != units.len() {
            return Err(invalid("a chain has to return a receipt for each of its units"));
        }
        if let Some((_, message)) = receipts.iter().find_map(|receipt| receipt.details.failures.first()) {
            return Err(Error::Call(message.clone()));
        }
        live.stirred();
        let runs = self.jobs.iter().zip(units).zip(receipts).enumerate();
        let runs = runs.map(|(place, ((job, (unit, logs)), receipt))| {
            let outcome = Ok(receipt);
            let (worker_s, wait_s) = times(&outcome, (ran, waited));
            UnitRun {
                partition: unit.partition,
                attempt: unit.attempt,
                worker: worker.to_owned(),
                rows: rows.clone().filter(|_| place == 0),
                call_key: job.call_key(&unit),
                outcome,
                earlier: Vec::new(),
                worker_s,
                wait_s,
                logs: take(&logs),
                emitted: None,
            }
        });
        Ok(runs.collect())
    }
}

/// Count the driving rows of all units together. In a chain, each unit counts its own from zero, since it
/// cannot know how many rows the units before it got.
fn renumber(runs: &mut [UnitRun], rows: impl Iterator<Item = u64>, by_call: bool) {
    let mut start = 0;
    for (run, rows) in runs.iter_mut().zip(rows) {
        if let Ok(receipt) = &mut run.outcome {
            shift(receipt, start);
        }
        run.rows = by_call.then_some(start..start + rows);
        start += rows;
    }
}

fn shift(receipt: &mut PackReceipt, start: u64) {
    let ports = receipt.union_routes.values_mut().flat_map(|port| &mut port.routes.parent_offsets);
    for parent in receipt.parent_offsets.iter_mut().chain(ports) {
        parent.parent_row += start;
    }
}
