//! State of one run in its owner's memory. No I/O.
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tl_core::{Error, Map, Result, invalid};
use tl_run::CommitId;
use tl_types::{PackReceipt, PeerId, RunRecord, RunStatus, StageId, WorkUnit};
use tokio::sync::broadcast;
use tokio::time::Instant;

use super::checkpoint::Checkpoint;
use super::fold::{Expected, Ports, check, is_complete, is_stored, merge, parents};
use crate::OwnerEvent;

/// Events that a slow subscriber may be behind before it skips some.
const EVENTS: usize = 1024;
/// When to try again to add units to a run that holds too many.
const RETRY_MS: u64 = 100;

#[derive(Default)]
pub(super) struct Stage {
    pub expected: Map<u32, Expected>,
    pub ports: Ports,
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
    pub queue: VecDeque<WorkUnit>,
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
            queue: VecDeque::new(),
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

    /// Forget the receipts of a stage whose outputs are sealed.
    pub fn seal(&mut self, stage: &str) {
        if let Some(stage) = self.stages.get_mut(stage) {
            *stage = Stage { sealed: true, ..Stage::default() };
        }
    }

    /// Record a receipt, from `worker` if that is known. Repeated ones, and those of a partition that is
    /// already complete, count once.
    pub fn accept(&mut self, worker: Option<&str>, receipt: PackReceipt) -> Result<()> {
        let PackReceipt { partition, attempt, .. } = receipt;
        let unknown = || {
            let stage = &receipt.stage;
            invalid(format!("attempt {attempt} of unit {partition} of stage {stage:?} was not handed out"))
        };
        let Stage { expected, ports, receipts, sealed } =
            self.stages.get_mut(&receipt.stage).ok_or_else(unknown)?;
        if *sealed {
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
        self.queue.retain(other);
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
        self.emit(OwnerEvent::PeerLost(peer.to_owned()));
        // The new attempts get the full time before the run counts as stalled again.
        self.progressed();
        self.retry(units.into_values().collect())
    }

    /// Retries go first: later stages may wait for them.
    fn retry(&mut self, mut units: Vec<WorkUnit>) -> Vec<WorkUnit> {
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
        self.in_flight.drain().map(|(peer, _)| peer).collect()
    }

    pub fn finish(&mut self, status: RunStatus, commit: Option<CommitId>) {
        self.record.status = status;
        if !std::mem::replace(&mut self.finished, true) {
            self.emit(OwnerEvent::Finished { commit, status });
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde::de::value::{Error as Invalid, StrDeserializer};

    use super::*;

    fn unit(partition: u32) -> WorkUnit {
        // The crate of `PersistMode` is not a dependency.
        let persist = Deserialize::deserialize(StrDeserializer::<Invalid>::new("Stored")).unwrap();
        WorkUnit {
            run_id: "run".into(),
            stage: "map".into(),
            node: Default::default(),
            partition,
            attempt: 0,
            unit_key: Default::default(),
            persist,
            inputs: Vec::new(),
            selected_parents: None,
            prefer_peers: Vec::new(),
        }
    }

    #[test]
    fn a_refused_unit_does_not_hide_an_exhausted_one() {
        let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
        run.enqueue(vec![unit(0), unit(1)], 10).unwrap();
        run.queue.clear();
        run.assign("a", &unit(0));
        run.assign("b", &unit(1));
        run.lose("a");
        assert!(run.exhausted(2).is_none());
        run.take_back("b", unit(1), true);
        assert_eq!(run.queue.iter().map(|unit| unit.attempt).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(run.exhausted(1).map(|(unit, _)| unit.partition), Some(0), "it is second in the queue");
    }

    #[test]
    fn a_unit_gets_all_its_attempts_whatever_number_the_first_has() {
        for first in [0, 1] {
            let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
            run.enqueue(vec![WorkUnit { attempt: first, ..unit(0) }], 10).unwrap();
            for tries in 1..=8 {
                let next = run.queue.pop_front().unwrap();
                assert!(run.exhausted(8).is_none(), "attempt {tries} still runs");
                run.assign("a", &next);
                run.lose("a");
            }
            assert_eq!(run.exhausted(8).map(|(_, tried)| tried), Some(8));
        }
    }

    #[test]
    fn a_stall_is_reported_again_after_work_moved() {
        let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
        run.enqueue(vec![unit(0)], 10).unwrap();
        assert!(run.stall(Duration::ZERO).is_some() && run.stall(Duration::ZERO).is_none());
        run.assign("a", &unit(0));
        run.lose("a");
        assert!(run.stall(Duration::ZERO).is_some());
        run.stop(RunStatus::Failed);
        assert!(run.stall(Duration::ZERO).is_none());
    }
}
