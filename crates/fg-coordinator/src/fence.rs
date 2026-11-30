//! Fences, once per generation (core-model §3 step 5). A fence refuses the gen's later parts and
//! sends one `Fence` on its lease stream and in the next notice; a second fence of the same gen
//! (a job failed by two parallel rounds, a cancel racing a node loss) is a no-op.
//!
//! - A cancel or a failed job is a fence with no frontier: the gen's pending parts never commit.
//! - A lost node's gens keep what they published up to their frontier (the parts received):
//!   the next round commits what can close. Once a round that started after the fence has ended,
//!   what is still pending cannot close and is dropped, and the gen is relet: a new gen with the
//!   same work rebuilds from the committed state at a new lease version, so coverage and the cache
//!   skip what the lost gen committed.

use crate::Shared;
use crate::facts;
use crate::round::Trigger;
use fg_logic::ir::LeaseIr;
use fg_model::Result;
use fg_model::ids::{GenId, JobId};
use fg_model::wire::{Fence, Lease, Msg, Notice, Work};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Why {
    /// Cancelled, or its job failed: no frontier, no relet.
    Cancel,
    /// Its node is gone: keep the frontier, relet.
    Lost,
}

/// The fence message: a cancel has no frontier.
pub(crate) fn message(g: GenId, why: Why, received: Vec<(fg_model::ids::TableId, u64)>) -> Fence {
    Fence { generation: g, frontier: (why == Why::Lost).then_some(received) }
}

/// Whether a gen fenced while round `fenced_at` was the latest started may be relet now that
/// round `ended` has ended: that round took every part that could close.
pub(crate) fn relet_due(fenced_at: u64, ended: u64) -> bool {
    ended > fenced_at
}

impl Shared {
    /// Fences `g` once; later calls do nothing.
    pub(crate) async fn fence(&self, g: GenId, why: Why) {
        let Some(received) = self.intake.lock().unwrap().fence(g) else { return };
        let fence = message(g, why, received);
        if why == Why::Lost {
            let at = self.started.load(std::sync::atomic::Ordering::Relaxed);
            self.fleet.lock().unwrap().relets.push((g, at));
        }
        if let Some(stream) = self.lease_stream(g) {
            let _ = stream.send(Msg::Fence(fence.clone())).await;
        }
        self.notify(Notice { fences: vec![fence], ..Notice::default() });
    }

    /// A node's link is gone: its gens are fenced with their frontiers and wait for relets.
    pub(crate) async fn node_lost(self: &Arc<Self>, node: u64) {
        let gens: Vec<GenId> = {
            let mut fleet = self.fleet.lock().unwrap();
            let gone = fleet.nodes.remove(&node);
            gone.map(|n| n.leases.into_iter().collect()).unwrap_or_default()
        };
        for g in gens {
            self.fence(g, Why::Lost).await;
        }
        self.kick(Trigger::Now);
    }

    /// Relets every lost gen whose closable parts have had a round: its other parts are dropped,
    /// it drains, and a new gen takes its work.
    pub(crate) async fn relet_ready(self: &Arc<Self>, ended: u64) {
        let due: Vec<(GenId, Option<Lease>)> = {
            let mut fleet = self.fleet.lock().unwrap();
            let (due, wait) = fleet.relets.drain(..).partition(|(_, at)| relet_due(*at, ended));
            fleet.relets = wait;
            due.into_iter().map(|(g, _)| (g, fleet.leases.get(&g).map(|h| h.lease.clone()))).collect()
        };
        for (g, lease) in due {
            let job = {
                let mut intake = self.intake.lock().unwrap();
                let job = intake.job(g);
                intake.drop_pending(g);
                intake.end(g, BTreeMap::new());
                job
            };
            let open = |j: &JobId| self.runs.lock().unwrap().get_mut(j).map(|r| r.open += 1).is_some();
            let Some(job) = job.filter(open) else { continue };
            if let Some(lease) = lease
                && let Err(e) = self.relet(lease).await
            {
                self.fail(job, format!("relet of gen {}: {e}", g.0)).await;
            }
        }
        if ended > 0 {
            self.end_drained().await;
        }
    }

    /// Grants `old`'s work again under a new gen, at the current heads.
    async fn relet(self: &Arc<Self>, old: Lease) -> Result<()> {
        let (generation, mut ids) = (self.blocks.generation().await?, crate::blocks::IdGrant::default());
        let first = self.blocks.ids(&mut ids).await?;
        let mut lease = Lease { generation, ids: first, ..old };
        for (_, t, v) in &mut lease.heads {
            *v = self.catalog.head(*t).await?;
        }
        let block = self.blocks.block(lease.table).await?;
        lease.blocks = block..block + 1;
        let Work::Graph(ir) = &lease.work else { return Ok(()) };
        let ir = LeaseIr::decode(ir)?;
        let columns = facts::columns_of(&ir.graph, &ir.run).unwrap_or_default();
        lease.state = facts::lease_state(&self.catalog, lease.table, &lease.heads, &columns).await?;
        self.intake.lock().unwrap().lease(generation, lease.job, ids);
        self.grant(lease).await;
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/fence.rs"]
mod tests;
