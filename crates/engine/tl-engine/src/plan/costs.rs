//! What earlier runs of a branch measured of the operations that a plan is about to run.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use futures_util::TryStreamExt;
use tl_core::{Hash, Map, Result, Set};
use tl_plan::{CostHistory, Plan, Pricing};
use tl_run::{CommitId, CostSample, RunId};
use tl_tables::{RunCost, RunHooks};
use tl_types::Commit;

use super::head::Head;
use crate::engine::LocalEngine;
use crate::sql::CostRecords;

/// Versions with measurements that a plan looks through, and all that it walks over to find them. Edits measure
/// nothing.
const RUNS: usize = 4;
const WALK: usize = 64;
/// Versions whose measurements stay in memory.
const KNOWN: usize = 32;

/// Measurements of recent versions, which never change.
#[derive(Default)]
pub(crate) struct Costs(Mutex<VecDeque<(CommitId, Arc<CostRecords>)>>);

/// What collection asks about runs: what the one behind a commit measured, and who has the source of one.
pub(crate) struct Recorded<'a>(pub &'a LocalEngine);

#[async_trait]
impl RunHooks for Recorded<'_> {
    async fn cost(&self, commit: &Commit) -> Result<Option<RunCost>> {
        let records = self.0.cost_records(commit).await?;
        if records.ops.is_empty() || !records.complete {
            return Ok(None);
        }
        let mut cost = RunCost::default();
        for op in records.ops.values() {
            let CostSample { rows, rows_cached, worker_s, bytes, .. } = op.sample;
            cost.sample.rows += rows;
            cost.sample.rows_cached += rows_cached;
            cost.sample.worker_s += worker_s;
            cost.sample.bytes += bytes;
            for (worker, (rows, seconds)) in &op.placements {
                let place = cost.placements.entry(worker.clone()).or_default();
                *place = (place.0 + rows, place.1 + seconds);
            }
        }
        Ok(Some(cost))
    }

    async fn release(&self, run: &RunId) -> Result<()> {
        match &self.0.services().archive {
            Some(archive) => archive.release(run).await,
            None => Ok(()),
        }
    }
}

impl LocalEngine {
    pub(crate) async fn known_costs(&self, id: &CommitId, commit: &Commit) -> Result<Arc<CostRecords>> {
        let known = || self.services().costs.0.lock().unwrap_or_else(PoisonError::into_inner);
        let found = known().iter().find(|(other, _)| other == id).map(|(_, records)| records.clone());
        if let Some(found) = found {
            return Ok(found);
        }
        let records = Arc::new(self.cost_records(commit).await?);
        let mut known = known();
        // Somebody else may have read the same in the meantime.
        if !known.iter().any(|(other, _)| other == id) {
            known.push_back((id.clone(), records.clone()));
            if known.len() > KNOWN {
                known.pop_front();
            }
        }
        Ok(records)
    }

    /// The newest measurements of the operations that `plan` runs. A plan without work, or with new code alone, reads
    /// nothing for this.
    pub(super) async fn costs(
        &self,
        head: &Head,
        plan: &Plan,
        pricing: &Pricing,
    ) -> Result<Map<Hash, CostHistory>> {
        self.measured(head, wanted(head, plan, pricing), pricing).await
    }

    /// The newest measurements of these operations. What is found of one does not depend on the others.
    pub(super) async fn measured(
        &self,
        head: &Head,
        mut wanted: Set<&Hash>,
        pricing: &Pricing,
    ) -> Result<Map<Hash, CostHistory>> {
        let mut found = Map::new();
        let Some(id) = head.id.clone().filter(|_| !wanted.is_empty()) else { return Ok(found) };
        let mut history = std::pin::pin!(self.history(Some((id, head.commit.clone()))));
        let (mut walked, mut runs) = (0, 0);
        while walked < WALK
            && runs < RUNS
            && !wanted.is_empty()
            && let Some((id, commit)) = history.try_next().await?
        {
            walked += 1;
            let records = self.known_costs(&id, &commit).await?;
            runs += usize::from(!records.ops.is_empty());
            learn(&records, &mut wanted, &mut found, pricing);
        }
        Ok(found)
    }
}

/// Operations that `plan` runs and an earlier run may have measured.
pub(super) fn wanted<'a>(head: &'a Head, plan: &Plan, pricing: &Pricing) -> Set<&'a Hash> {
    let stages = plan.stages().iter().filter_map(|stage| plan.graph().nodes.get(&stage.node_id));
    let runs: Set<&Hash> = stages.map(|op| &op.op_hash).collect();
    let ran = head.meta.nodes.values().map(|node| &node.op_hash);
    ran.filter(|op| runs.contains(op) && !pricing.history.contains_key(*op)).collect()
}

/// Take what these records say about the operations that are still `wanted`. A part of the calls says nothing about the
/// price of them all.
fn learn(
    records: &CostRecords,
    wanted: &mut Set<&Hash>,
    found: &mut Map<Hash, CostHistory>,
    pricing: &Pricing,
) {
    if !records.complete {
        return;
    }
    wanted.retain(|op| match records.ops.get(*op) {
        Some(cost) => {
            found.insert((*op).clone(), priced(cost.clone(), pricing));
            false
        }
        None => true,
    });
}

/// Without a price of the store, nobody knows what the time of a worker costs, and the money stays 0.
fn priced(mut cost: CostHistory, pricing: &Pricing) -> CostHistory {
    let price = pricing.store_pricing.as_ref().map(|price| price.resolve(None, &cost.placements));
    cost.sample.usd = price.map_or(0., |price| price.worker_usd_per_s * cost.sample.worker_s);
    cost
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_of_the_calls_teaches_nothing() {
        let sample = CostSample { rows: 1, worker_s: 2.0, ..CostSample::default() };
        let ops = Map::from([("op".to_owned(), CostHistory { sample, ..CostHistory::default() })]);
        let mut records = CostRecords { ops, complete: false };
        let op = "op".to_owned();
        let (mut wanted, mut found, pricing) = (Set::from([&op]), Map::new(), Pricing::default());
        learn(&records, &mut wanted, &mut found, &pricing);
        assert!(found.is_empty() && wanted.contains(&op));
        records.complete = true;
        learn(&records, &mut wanted, &mut found, &pricing);
        assert!(wanted.is_empty());
        // Nobody named a price, and the money is still a number.
        assert_eq!((found["op"].sample.worker_s, found["op"].sample.usd), (2.0, 0.0));
    }
}
