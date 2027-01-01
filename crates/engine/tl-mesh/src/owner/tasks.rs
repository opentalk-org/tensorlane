//! What an owner does by itself while it has runs.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use tl_core::{Error, Result, Set, runtime};
use tl_types::{PeerId, PeerInfo, WorkUnit};
use tokio::time::{Instant, sleep, timeout};

use super::checkpoint::INTERVAL;
use super::{Avoid, Inner};
use crate::OwnerEvent;

const TICK: Duration = Duration::from_millis(100);
/// Workers that cannot be told to stop within this time stop by themselves, as their owner falls silent.
const HALT: Duration = Duration::from_millis(1800);

/// How long to leave a peer alone that takes no work now. That is no failure of the unit.
fn refused(error: &Error) -> Option<Duration> {
    match error {
        Error::RateLimited(ms) => Some(Duration::from_millis(*ms)),
        _ => None,
    }
}

/// Whether the same peers offer the same, whenever they said so.
fn offers_same(before: &HashMap<PeerId, PeerInfo>, now: &HashMap<PeerId, PeerInfo>) -> bool {
    let same = |new: &PeerInfo| {
        let old = before.get(&new.peer_id);
        old.is_some_and(|old| PeerInfo { heartbeat_ms: old.heartbeat_ms, ..new.clone() } == *old)
    };
    before.len() == now.len() && now.values().all(same)
}

impl Inner {
    /// Returns once there is a run.
    async fn wait_for_run(&self) {
        // The sender is in `self`, so the wait cannot fail.
        let _ = self.count.subscribe().wait_for(|&runs| runs > 0).await;
    }

    pub(super) async fn hand_out(self: Arc<Self>) {
        loop {
            self.ready.notified().await;
            while self.hand_out_some().await {}
        }
    }

    /// Give queued units to the peers with room. Returns false when none went out, so that the caller sleeps until
    /// something changes. Units stay in their queue until they have a peer, which keeps their order.
    async fn hand_out_some(self: &Arc<Self>) -> bool {
        let prefetch = self.config.prefetch;
        let packs = self.state().packs_of_next(prefetch);
        let mut holders = HashMap::new();
        for pack in packs {
            // Only a hint. Without it the input comes from the store.
            holders.insert(pack, self.mesh.locate_pack(pack).await.unwrap_or_default());
        }
        let (dealt, held_back) = {
            let mut state = self.state();
            (state.deal(prefetch, &holders), state.held_back())
        };
        for (run_id, limit) in held_back {
            let owner = self.clone();
            tokio::spawn(async move {
                let permit = limit.acquire_owned().await.ok();
                let _ended = owner.run(&run_id, |run| run.permits.arrived(permit));
                owner.ready.notify_one();
            });
        }
        let any = !dealt.is_empty();
        for (peer, unit) in dealt {
            // On its own, so that a slow peer does not hold up the others.
            tokio::spawn(self.clone().dispatch(peer, unit));
        }
        any
    }

    async fn dispatch(self: Arc<Self>, peer: PeerId, unit: WorkUnit) {
        let run_id = unit.run_id.clone();
        let Err(error) = self.mesh.dispatch(&peer, unit.clone()).await else {
            if !self.run(&run_id, |run| run.is_active()).unwrap_or(false) {
                // The request to stop may have overtaken the unit.
                self.halt(&run_id, vec![peer]).await;
            }
            return;
        };
        let wait = refused(&error);
        {
            let mut state = self.state();
            let heartbeat = state.peers.get(&peer).map_or(0, |info| info.heartbeat_ms);
            let avoid = wait.map_or(Avoid::Heartbeat(heartbeat), |wait| Avoid::Until(Instant::now() + wait));
            state.avoid.insert(peer.clone(), avoid);
            if let Some(run) = state.runs.get_mut(&run_id) {
                run.last_error = Some(error.context(&format!("peer {peer:?}")));
                run.take_back(&peer, unit, wait.is_some());
            }
        }
        self.stop_exhausted().await;
        self.ready.notify_one();
    }

    /// Tell `peers` to stop working for a run.
    pub(super) async fn halt(&self, run_id: &str, peers: Vec<PeerId>) {
        // What they had left room for other runs.
        self.ready.notify_one();
        let addrs: Set<String> = {
            let state = self.state();
            peers.iter().filter_map(|peer| Some(state.peers.get(peer)?.addr.clone())).collect()
        };
        let _ = timeout(HALT, join_all(addrs.iter().map(|addr| self.mesh.cancel_remote(addr, run_id)))).await;
    }

    pub(super) async fn lose(&self, peer: &str) -> Vec<WorkUnit> {
        let units = {
            let mut state = self.state();
            if let Some(info) = state.peers.remove(peer) {
                state.avoid.insert(peer.to_owned(), Avoid::Heartbeat(info.heartbeat_ms));
            }
            state.runs.values_mut().flat_map(|run| run.lose(peer)).collect()
        };
        self.stop_exhausted().await;
        self.ready.notify_one();
        units
    }

    pub(super) async fn unit_failed(&self, from: &str, unit: WorkUnit, error: Error) -> Result<()> {
        let run_id = unit.run_id.clone();
        let wait = refused(&error);
        if let Some(wait) = wait {
            self.state().avoid.insert(from.to_owned(), Avoid::Until(Instant::now() + wait));
        }
        self.run(&run_id, |run| {
            if run.take_back(from, unit, wait.is_some()) {
                run.last_error = Some(error.context(&format!("peer {from:?}")));
            }
        })?;
        self.stop_exhausted().await;
        self.ready.notify_one();
        Ok(())
    }

    async fn stop_exhausted(&self) {
        let exhausted: Vec<_> = {
            let state = self.state();
            let runs = state.runs.iter().filter(|(_, run)| run.is_active());
            let found = runs.filter_map(|(run_id, run)| {
                let (unit, tried) = run.exhausted(self.config.max_attempts)?;
                let error = format!(
                    "unit {} of stage {:?} failed {} times: {}",
                    unit.partition,
                    unit.stage,
                    tried,
                    run.last_error.as_ref().map_or("they were lost".into(), ToString::to_string)
                );
                Some((run_id.clone(), runtime(error)))
            });
            found.collect()
        };
        for (run_id, error) in exhausted {
            self.fail(&run_id, error).await;
        }
    }

    pub(super) async fn watch_peers(self: Arc<Self>) {
        loop {
            self.wait_for_run().await;
            let epoch = self.state().peer_epoch;
            // Without the store, work goes on with the peers that are known.
            if let Ok(live) = self.mesh.peers().await {
                let live: HashMap<_, _> = live.into_iter().map(|info| (info.peer_id.clone(), info)).collect();
                for peer in self.lost(&live) {
                    self.lose(&peer).await;
                }
                let mut state = self.state();
                // A new run started after an idle gap while this refresh was in flight; re-fetch immediately.
                if state.peer_epoch != epoch {
                    continue;
                }
                let avoided = state.avoid.len();
                state.avoid.retain(|peer, avoid| match avoid {
                    Avoid::Until(at) => *at > Instant::now(),
                    Avoid::Heartbeat(old) => live.get(peer).is_some_and(|info| info.heartbeat_ms <= *old),
                });
                // Everything else that makes room tells so itself.
                if avoided != state.avoid.len() || !offers_same(&state.peers, &live) {
                    self.ready.notify_one();
                }
                state.peers = live;
            }
            sleep(TICK).await;
        }
    }

    /// Peers with work that are gone, or that started again and know nothing of it.
    fn lost(&self, live: &HashMap<PeerId, PeerInfo>) -> Set<PeerId> {
        let state = self.state();
        let busy = state.runs.values().flat_map(|run| run.in_flight.keys());
        let gone = |peer: &&PeerId| {
            let start = |peers: &HashMap<PeerId, PeerInfo>| {
                peers.get(*peer).map(|info| (info.incarnation, info.addr.clone()))
            };
            *peer != self.mesh.peer_id() && start(live) != start(&state.peers)
        };
        busy.filter(gone).cloned().collect()
    }

    pub(super) async fn watch_runs(self: Arc<Self>) {
        loop {
            self.wait_for_run().await;
            let mut due = Vec::new();
            for (run_id, run) in &mut self.state().runs {
                if let Some(idle) = run.stall(self.config.stall_timeout) {
                    run.emit(OwnerEvent::StallDetected { idle_ms: idle.as_millis() as u64 });
                }
                // A short run ends before anybody else could look for it.
                let visible = run.checkpoint.is_registered() || run.started.elapsed() >= INTERVAL;
                // A stopped run waits for `finish` or `salvage_failed`, which write its last word.
                if visible && run.is_active() && run.checkpoint.take_due() {
                    due.push(run_id.clone());
                }
            }
            for run_id in due {
                let owner = self.clone();
                tokio::spawn(async move {
                    if let Err(error) = owner.save(&run_id).await {
                        // Tried again at the next interval. `checkpoint_age` tells how long it has failed.
                        let _ = owner.run(&run_id, |run| run.last_error = Some(error));
                    }
                });
            }
            sleep(TICK).await;
        }
    }
}
