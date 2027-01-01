//! State of one run in its owner's memory. No I/O.
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use tl_core::{Error, Map, Result, invalid};
use tl_run::CommitId;
use tl_types::{PackReceipt, PeerId, RunRecord, RunStatus, StageId, WorkUnit};
use tokio::sync::broadcast;
use tokio::time::Instant;

use super::StageNeeds;
use super::checkpoint::Checkpoint;
use super::fold::{Expected, Ports, check, is_complete, is_stored, merge, parents};
use super::permits::Permits;
use super::queue::Queue;
use crate::OwnerEvent;

/// Events that a slow subscriber may be behind before it skips some.
const EVENTS: usize = 1024;
/// When to try again to add units to a run that holds too many.
const RETRY_MS: u64 = 100;

#[derive(Default)]
pub(super) struct Stage {
    pub expected: Map<u32, Expected>,
    pub ports: Ports,
    pub needs: StageNeeds,
    /// Accepted receipts by partition and attempt.
    pub receipts: Map<(u32, u32), PackReceipt>,
    /// Its outputs are sealed. Late receipts are welcome and ignored.
    sealed: bool,
}

pub(super) struct Run {
    pub record: RunRecord,
    pub started: Instant,
    pub checkpoint: Arc<Checkpoint>,
    pub events: broadcast::Sender<OwnerEvent>,
    pub queue: Queue,
    pub permits: Permits,
    pub in_flight: HashMap<PeerId, Map<(StageId, u32), WorkUnit>>,
    pub stages: Map<StageId, Stage>,
    /// The latest failure that did not stop the run.
    pub last_error: Option<Error>,
    /// The unit that was tried again most often, unless it finished.
    exhausted: Option<WorkUnit>,
    finished: bool,
    progress_at: Instant,
    stalled: bool,
    completed_rows: u64,
    failed_rows: u64,
}

impl Run {
    pub fn new(record: RunRecord) -> Self {
        let now = Instant::now();
        Self {
            record,
            started: now,
            checkpoint: Arc::default(),
            events: broadcast::channel(EVENTS).0,
            queue: Queue::default(),
            permits: Permits::default(),
            in_flight: HashMap::new(),
            stages: Map::new(),
            last_error: None,
            exhausted: None,
            finished: false,
            progress_at: now,
            stalled: false,
            completed_rows: 0,
            failed_rows: 0,
        }
    }

    pub fn is_active(&self) -> bool {
        self.record.status == RunStatus::Active
    }

    pub fn emit(&self, event: OwnerEvent) {
        // Nobody has to listen.
        let _ = self.events.send(event);
    }

    /// Accept units whose inputs are ready, all or none. The run may hold up to `limit` units that wait or
    /// whose stage is not sealed.
    pub fn enqueue(&mut self, units: Vec<WorkUnit>, limit: usize) -> Result<()> {
        if !self.is_active() {
            return Err(invalid(format!("run {:?} has stopped", self.record.run_id)));
        }
        if units.iter().any(|unit| unit.run_id != self.record.run_id) {
            return Err(invalid("a unit belongs to another run"));
        }
        if units.iter().any(|unit| self.stages.get(&unit.stage).is_some_and(|stage| stage.sealed)) {
            return Err(invalid("the stage of a unit is sealed"));
        }
        let held =
            self.stages.values().map(|stage| stage.expected.len()).sum::<usize>().max(self.queue.len());
        if held + units.len() > limit {
            return Err(Error::RateLimited(RETRY_MS));
        }
        for unit in units {
            let expected = self.stages.entry(unit.stage.clone()).or_default().expected.entry(unit.partition);
            let expected = expected.or_insert_with(|| Expected {
                unit_key: unit.unit_key.clone(),
                durable: unit.persist.durable(),
                first_attempt: unit.attempt,
                ..Expected::default()
            });
            expected.parents.extend(unit.selected_parents.iter().flatten());
            self.queue.push_back(unit);
        }
        self.progressed();
        Ok(())
    }

    fn progressed(&mut self) {
        (self.progress_at, self.stalled) = (Instant::now(), false);
    }

    /// How long nothing happened, once per stall.
    pub fn stall(&mut self, after: Duration) -> Option<Duration> {
        let idle = self.progress_at.elapsed();
        let waiting = self.is_active() && !(self.queue.is_empty() && self.in_flight.is_empty());
        (waiting && idle >= after && !std::mem::replace(&mut self.stalled, true)).then_some(idle)
    }

    /// Say which ports every partition of `stage` reports. Must come before its units.
    pub fn declare_ports(&mut self, stage: &str, ports: Ports) -> Result<()> {
        let known = self.stages.entry(stage.to_owned()).or_default();
        if known.ports != ports && !known.expected.is_empty() {
            return Err(invalid(format!("stage {stage:?} has started with other ports")));
        }
        known.ports = ports;
        Ok(())
    }

    /// Say what `stage` asks of peers. Must come before its units.
    pub fn declare_needs(&mut self, stage: &str, needs: StageNeeds) -> Result<()> {
        let known = self.stages.entry(stage.to_owned()).or_default();
        if known.needs != needs && !known.expected.is_empty() {
            return Err(invalid(format!("stage {stage:?} has started with other needs")));
        }
        known.needs = needs;
        Ok(())
    }

    pub fn needs(&self, stage: &str) -> &StageNeeds {
        static NOTHING: LazyLock<StageNeeds> = LazyLock::new(StageNeeds::default);
        self.stages.get(stage).map_or(&NOTHING, |stage| &stage.needs)
    }

    /// Units that left their peer count towards the limit of the run no longer.
    fn release(&mut self) {
        self.permits.shrink(self.in_flight.values().map(Map::len).sum());
    }

    /// Forget the receipts of a stage whose outputs are sealed or that was given up, and hand out no more of it. Peers
    /// that still have units of it stay busy until they report.
    pub fn seal(&mut self, stage: &str) {
        if let Some(known) = self.stages.get_mut(stage) {
            *known = Stage { sealed: true, ..Stage::default() };
            self.queue.retain(stage, |_| false);
            self.exhausted.take_if(|unit| unit.stage == stage);
        }
    }

    fn is_sealed(&self, stage: &str) -> bool {
        self.stages.get(stage).is_some_and(|stage| stage.sealed)
    }

    /// Record a receipt, from `worker` if that is known. Repeated ones, and those of a partition that is
    /// already complete, count once.
    pub fn accept(&mut self, worker: Option<&str>, receipt: PackReceipt) -> Result<()> {
        let PackReceipt { partition, attempt, .. } = receipt;
        let unknown = || {
            let stage = &receipt.stage;
            invalid(format!("attempt {attempt} of unit {partition} of stage {stage:?} was not handed out"))
        };
        let Stage { expected, ports, receipts, sealed, .. } =
            self.stages.get_mut(&receipt.stage).ok_or_else(unknown)?;
        if *sealed {
            // Nobody needs it, but its peer has room again.
            let slot = (receipt.stage, partition);
            self.in_flight.retain(|peer, units| {
                let reported = worker.is_none_or(|worker| worker == peer);
                if reported && units.get(&slot).is_some_and(|unit| unit.attempt == attempt) {
                    units.remove(&slot);
                }
                !units.is_empty()
            });
            self.release();
            return Ok(());
        }
        let expected = expected.get_mut(&partition).ok_or_else(unknown)?;
        let holder = expected.workers.get(&attempt).ok_or_else(unknown)?;
        if worker.is_some_and(|worker| worker != holder) {
            return Err(Error::PermissionDenied(format!("peer {holder:?} has this unit, not the sender")));
        }
        if let Some(port) = receipt.union_routes.keys().find(|port| !ports.contains(*port)) {
            return Err(invalid(format!("stage {:?} does not declare port {port:?}", receipt.stage)));
        }
        check(&receipt)?;
        let complete = |expected: &Expected, receipts: &Map<(u32, u32), PackReceipt>| {
            let attempts = receipts.range((partition, 0)..=(partition, u32::MAX)).map(|(_, receipt)| receipt);
            merge(expected, ports, attempts).complete
        };
        let was_complete = complete(expected, receipts);
        let new = !was_complete && !receipts.contains_key(&(partition, attempt));
        if new {
            let alone = is_complete(expected, ports, &receipt);
            let stored = is_stored(expected, &receipt);
            let parents = parents(ports, &receipt);
            let rows = if parents.is_empty() { receipt.rows } else { 0 };
            self.completed_rows += if alone { rows } else { 0 };
            let lost = std::mem::replace(&mut expected.lost_rows, if alone { 0 } else { rows });
            self.failed_rows = self.failed_rows - lost + expected.lost_rows;
            for (&row, parent) in &parents {
                // Children of a failed parent are unknown, so it counts as one row until a retry finishes it.
                if parent.completed && stored {
                    if expected.finished.insert(row) {
                        self.completed_rows += parent.rows;
                        self.failed_rows -= u64::from(expected.failed.remove(&row));
                    }
                } else if !expected.finished.contains(&row) {
                    self.failed_rows += u64::from(expected.failed.insert(row));
                }
            }
            if alone {
                // It replaces all earlier attempts.
                receipts.retain(|&(other, _), _| other != partition);
            } else {
                expected.parents.extend(parents.keys());
            }
            receipts.insert((partition, attempt), receipt.clone());
        }
        // The result of a lost peer may still arrive, and several attempts may complete a partition together.
        // Then no other attempt is needed.
        let done = was_complete || complete(expected, receipts);
        let settled = |unit: &WorkUnit| done || unit.attempt == attempt;
        let slot = (receipt.stage.clone(), partition);
        self.in_flight.retain(|_, units| {
            if units.get(&slot).is_some_and(settled) {
                units.remove(&slot);
            }
            !units.is_empty()
        });
        let other = |unit: &WorkUnit| unit.stage != slot.0 || unit.partition != partition || !settled(unit);
        self.release();
        self.queue.retain(&slot.0, other);
        self.exhausted = self.exhausted.take().filter(other);
        if new {
            self.progressed();
            self.emit(OwnerEvent::Receipt(Box::new(receipt)));
            self.emit(OwnerEvent::Progress {
                completed_rows: self.completed_rows,
                failed_rows: self.failed_rows,
            });
        }
        Ok(())
    }

    /// Note that `peer` is about to get `unit`.
    pub fn assign(&mut self, peer: &str, unit: &WorkUnit) {
        let slot = (unit.stage.clone(), unit.partition);
        let expected =
            self.stages.get_mut(&unit.stage).and_then(|stage| stage.expected.get_mut(&unit.partition));
        if let Some(expected) = expected {
            expected.workers.insert(unit.attempt, peer.to_owned());
        }
        self.in_flight.entry(peer.to_owned()).or_default().insert(slot, unit.clone());
        self.permits.use_spare();
        self.emit(OwnerEvent::Dispatched { unit: unit.unit_key.clone(), peer: peer.to_owned() });
    }

    /// Put a unit that `peer` did not take back into the queue. `refused` means that it certainly does not
    /// run there. Returns false if the unit has moved on already.
    pub fn take_back(&mut self, peer: &str, unit: WorkUnit, refused: bool) -> bool {
        let slot = (unit.stage.clone(), unit.partition);
        let Some(units) = self.in_flight.get_mut(peer) else { return false };
        if units.get(&slot) != Some(&unit) {
            return false;
        }
        units.remove(&slot);
        if units.is_empty() {
            self.in_flight.remove(peer);
        }
        self.release();
        if self.is_sealed(&unit.stage) {
            return true;
        }
        if refused {
            let stage = self.stages.get_mut(&unit.stage);
            if let Some(expected) = stage.and_then(|stage| stage.expected.get_mut(&unit.partition)) {
                expected.workers.remove(&unit.attempt);
            }
            self.queue.push_front(unit);
        } else {
            self.retry(vec![unit]);
        }
        true
    }

    /// Queue everything that `peer` had, as new attempts.
    pub fn lose(&mut self, peer: &str) -> Vec<WorkUnit> {
        let Some(units) = self.in_flight.remove(peer) else { return Vec::new() };
        self.release();
        self.emit(OwnerEvent::PeerLost(peer.to_owned()));
        // The new attempts get the full time before the run counts as stalled again.
        self.progressed();
        self.retry(units.into_values().collect())
    }

    /// Retries go first: later stages may wait for them. Returns those of stages that still need them.
    fn retry(&mut self, mut units: Vec<WorkUnit>) -> Vec<WorkUnit> {
        units.retain(|unit| !self.is_sealed(&unit.stage));
        for unit in &mut units {
            unit.attempt += 1;
        }
        let most = units.iter().max_by_key(|unit| unit.attempt);
        let known = self.exhausted.as_ref().map_or(0, |unit| unit.attempt);
        if let Some(unit) = most.filter(|unit| unit.attempt >= known) {
            self.exhausted = Some(unit.clone());
        }
        units.iter().rev().for_each(|unit| self.queue.push_front(unit.clone()));
        units
    }

    /// A unit that was tried too often, and how often. It may be what makes its peers fail.
    pub fn exhausted(&self, max_attempts: u32) -> Option<(&WorkUnit, u32)> {
        let unit = self.exhausted.as_ref()?;
        let expected = self.stages.get(&unit.stage).and_then(|stage| stage.expected.get(&unit.partition));
        // `unit` is the next attempt, which has not run.
        let tried = unit.attempt - expected.map_or(0, |expected| expected.first_attempt).min(unit.attempt);
        (tried >= max_attempts).then_some((unit, tried))
    }

    /// Drop all work that has not finished. Returns the peers that still run some.
    pub fn stop(&mut self, status: RunStatus) -> Vec<PeerId> {
        self.record.status = status;
        self.queue.clear();
        let peers = self.in_flight.drain().map(|(peer, _)| peer).collect();
        self.release();
        peers
    }

    pub fn finish(&mut self, status: RunStatus, commit: Option<CommitId>) {
        self.record.status = status;
        if !std::mem::replace(&mut self.finished, true) {
            self.emit(OwnerEvent::Finished { commit, status });
        }
    }
}

#[cfg(test)]
#[path = "run_tests.rs"]
mod tests;
