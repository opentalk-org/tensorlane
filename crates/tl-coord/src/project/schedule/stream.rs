//! One subscription: producers that run now and the readers attached to them.
use super::*;
use tl_graph::PersistMode::Ephemeral;

pub(in crate::project) struct Delay {
    /// Remaining waits include any sample, which must be durable first.
    pub(super) waiting: usize,
    /// Only these live predecessors can release a wait before closure.
    pub(super) live: Set<usize>,
}

pub(in crate::project) struct Stream {
    pub temporary: bool,
    /// Readers known to need execution before any producer closes.
    pub eager: Set<usize>,
    /// Queue the live inputs without taking a worker slot.
    pub delayed: Map<usize, Delay>,
    pub consumers: Map<usize, StageWork>,
    pub siblings: Vec<usize>,
    /// Stages already selected by the same admission. Each has a slot.
    pub parents: Vec<usize>,
}

impl Stream {
    // A held writer can feed successive readers as slots become free.
    // Keep multi-writer reservations atomic.
    pub fn can_queue(&self, capacity: usize) -> bool {
        capacity > 1 && self.siblings.is_empty() && !self.eager.is_empty()
    }

    pub fn needed(&self) -> usize {
        self.eager.len() + self.siblings.len()
    }

    /// Keep only the parents that got a slot. Rows of a temporary one reach
    /// its readers now or never, so attach them and let them wait for the
    /// other parents. False if every reader can use stored rows instead.
    pub(in crate::project) fn narrow(&mut self, plan: &ExecutionPlan, runs: impl Fn(&usize) -> bool) -> bool {
        let node = |i: &usize| &plan.graph.nodes[&plan.stages[*i].node_id];
        let (kept, lost): (Vec<_>, Vec<_>) = self.parents.iter().copied().partition(runs);
        if !kept.iter().any(|i| node(i).persist == Ephemeral) {
            return false;
        }
        self.parents = kept;
        let mut used = Set::new();
        for (i, mut work) in std::mem::take(&mut self.consumers) {
            let WorkVolume::Dynamic { blocked_by } = &mut work.volume else { return false };
            let open = blocked_by.len();
            blocked_by.retain(|id| lost.iter().all(|i| node(i).id != *id));
            let live = |p: &usize| blocked_by.contains(&node(p).id);
            if blocked_by.len() != open {
                let delay = if self.eager.remove(&i) {
                    let live: Set<_> =
                        self.parents.iter().chain(&self.siblings).copied().filter(live).collect();
                    Some(Delay { waiting: open - live.len(), live })
                } else {
                    self.delayed.remove(&i).map(|mut d| {
                        let known = d.waiting + d.live.len();
                        d.live.retain(live);
                        Delay { waiting: known - d.live.len(), live: d.live }
                    })
                };
                self.delayed.extend(delay.filter(|d| !d.live.is_empty()).map(|d| (i, d)));
            }
            if !blocked_by.is_empty() {
                used.extend(blocked_by.iter().cloned());
                self.consumers.insert(i, work);
            }
        }
        self.siblings.retain(|i| used.contains(&node(i).id));
        !self.consumers.is_empty()
    }
}
