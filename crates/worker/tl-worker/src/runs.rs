//! Active units by run, so that all work of a cancelled run or a vanished owner stops at once.
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tl_core::{Error, Map, runtime};
use tl_mesh::PeerMesh;
use tl_run::RunId;
use tl_types::PeerId;
use tokio::sync::watch;

/// A run, and which sign of life of its owner was the last one.
pub(crate) type Expired = (RunId, u64);

/// When a peer last sent anything. The mesh knows it for every connected peer.
pub trait OwnerPulse: Send + Sync {
    fn silent_for(&self, peer: &str) -> Option<Duration>;
}

impl OwnerPulse for PeerMesh {
    fn silent_for(&self, peer: &str) -> Option<Duration> {
        PeerMesh::silent_for(self, peer)
    }
}

struct Run {
    stop: watch::Sender<bool>,
    /// Number of active units. Its receivers wait for the last one to end.
    units: watch::Sender<u64>,
}

struct Owner {
    peer: PeerId,
    /// Last explicit sign of life. The dispatch of a unit is one too.
    heard: Instant,
    /// Changes with every owner and every sign of life, so that a decision about an older one is void.
    generation: u64,
}

#[derive(Default)]
struct State {
    runs: Map<RunId, Run>,
    owners: Map<RunId, Owner>,
    generations: u64,
}

impl State {
    fn hear(&mut self, run_id: &str) {
        if let Some(owner) = self.owners.get_mut(run_id) {
            self.generations += 1;
            (owner.heard, owner.generation) = (Instant::now(), self.generations);
        }
    }

    /// Take the units of a run out of the books. Units that arrive later are new work.
    fn detach(&mut self, run_id: &str) -> Option<Detached> {
        self.owners.remove(run_id);
        self.runs.remove(run_id).map(Detached)
    }
}

/// The units of a run that has to stop.
pub(crate) struct Detached(Run);

impl Detached {
    /// Stop them, wait until each has released what it held, and return how many there were.
    pub async fn stop(self) -> u64 {
        let Run { stop, units } = self.0;
        let count = *units.borrow();
        stop.send_replace(true);
        // `units` lives here, so the wait only ends with the last unit.
        let mut active = units.subscribe();
        let _ended = active.wait_for(|units| *units == 0).await;
        count
    }
}

/// How long an owner has been silent on every channel.
fn silence(peer: &str, heard: Instant, pulse: Option<&dyn OwnerPulse>) -> Duration {
    let explicit = heard.elapsed();
    pulse.and_then(|pulse| pulse.silent_for(peer)).map_or(explicit, |mesh| mesh.min(explicit))
}

#[derive(Clone, Default)]
pub(crate) struct Runs(Arc<Mutex<State>>);

impl Runs {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Register a unit of `run_id` until the guard drops.
    pub fn enter(&self, run_id: &str) -> ActiveUnit {
        let mut state = self.state();
        state.hear(run_id);
        let new = || Run { stop: watch::Sender::new(false), units: watch::Sender::new(0) };
        let run = state.runs.entry(run_id.to_owned()).or_insert_with(new);
        run.units.send_modify(|units| *units += 1);
        let (stop, units) = (Stop(run.stop.subscribe()), run.units.clone());
        drop(state);
        ActiveUnit { runs: self.clone(), run_id: run_id.to_owned(), units, stop }
    }

    /// Stop every active unit of `run_id`, wait until each has released what it held, and return how many
    /// there were.
    pub async fn abort(&self, run_id: &str) -> u64 {
        let detached = self.state().detach(run_id);
        match detached {
            Some(units) => units.stop().await,
            None => 0,
        }
    }

    /// `abort` for every run.
    pub async fn abort_all(&self) {
        let runs: Vec<_> = self.state().runs.keys().cloned().collect();
        for run_id in runs {
            self.abort(&run_id).await;
        }
    }

    pub fn own(&self, run_id: &str, peer: PeerId) {
        let mut state = self.state();
        state.generations += 1;
        let owner = Owner { peer, heard: Instant::now(), generation: state.generations };
        state.owners.insert(run_id.to_owned(), owner);
    }

    /// Forget the owner of a finished run.
    pub fn disown(&self, run_id: &str) {
        self.state().owners.remove(run_id);
    }

    pub fn hear(&self, run_id: &str) {
        self.state().hear(run_id);
    }

    /// Runs whose owner, other than `local`, has been silent for `limit`, and how long the next one could still
    /// be silent. A pulse may take locks of its own, so it is asked without the lock of this.
    pub fn silent(&self, local: &str, pulse: &dyn OwnerPulse, limit: Duration) -> (Vec<Expired>, Duration) {
        let owners: Vec<_> = {
            let state = self.state();
            let others = state.owners.iter().filter(|(_, owner)| owner.peer != local);
            others
                .map(|(run, owner)| (run.clone(), owner.generation, owner.peer.clone(), owner.heard))
                .collect()
        };
        let (mut silent, mut next) = (Vec::new(), limit);
        for (run_id, generation, peer, heard) in owners {
            match limit.checked_sub(silence(&peer, heard, Some(pulse))) {
                Some(left) if !left.is_zero() => next = next.min(left),
                _ => silent.push((run_id, generation)),
            }
        }
        (silent, next)
    }

    /// Give up on an owner, unless it gave a sign of life or was replaced since `silent` looked.
    pub fn expire(&self, (run_id, generation): &Expired) -> Option<Detached> {
        let mut state = self.state();
        let current = state.owners.get(run_id).is_some_and(|owner| owner.generation == *generation);
        if current { state.detach(run_id) } else { None }
    }

    /// Somebody else reports that the owner of `run_id` is gone. That may be late: an owner that was heard
    /// within `limit` keeps its run. Without a known owner, the report decides.
    pub fn lost(&self, run_id: &str, pulse: Option<&dyn OwnerPulse>, limit: Duration) -> Option<Detached> {
        let known = {
            let mut state = self.state();
            match state.owners.get(run_id) {
                Some(owner) => (owner.generation, owner.peer.clone(), owner.heard),
                None => return state.detach(run_id),
            }
        };
        let (generation, peer, heard) = known;
        let silent = silence(&peer, heard, pulse) >= limit;
        if silent { self.expire(&(run_id.to_owned(), generation)) } else { None }
    }
}

/// Tells a unit to stop. Clones see the same signal.
#[derive(Clone)]
pub(crate) struct Stop(watch::Receiver<bool>);

impl Stop {
    pub fn is_set(&self) -> bool {
        *self.0.borrow()
    }

    /// Wait for the signal.
    pub async fn wait(&mut self) {
        if self.0.wait_for(|stop| *stop).await.is_err() {
            // The run ended without a stop, and then nobody can ask for one any more.
            std::future::pending::<()>().await;
        }
    }

    pub fn error() -> Error {
        runtime("the run was cancelled or lost its owner")
    }
}

pub(crate) struct ActiveUnit {
    runs: Runs,
    run_id: RunId,
    units: watch::Sender<u64>,
    pub stop: Stop,
}

impl Drop for ActiveUnit {
    fn drop(&mut self) {
        let mut state = self.runs.state();
        self.units.send_modify(|units| *units -= 1);
        // An aborted run left the map, where a new one may have taken its name.
        let ended = |run: &Run| run.units.same_channel(&self.units) && *run.units.borrow() == 0;
        if state.runs.get(&self.run_id).is_some_and(ended) {
            state.runs.remove(&self.run_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Silent;
    impl OwnerPulse for Silent {
        fn silent_for(&self, _: &str) -> Option<Duration> {
            None
        }
    }

    #[test]
    fn a_decision_about_an_earlier_sign_of_life_is_void() {
        let runs = Runs::default();
        let _unit = runs.enter("run");
        let expired = || runs.silent("local", &Silent, Duration::ZERO).0.pop().unwrap();
        runs.own("run", "owner".into());
        for renew in [Runs::hear, |runs: &Runs, run: &str| runs.own(run, "next".into())] {
            let old = expired();
            renew(&runs, "run");
            assert!(runs.expire(&old).is_none(), "the owner came back");
        }
        assert!(runs.expire(&expired()).is_some());
        assert!(runs.silent("local", &Silent, Duration::ZERO).0.is_empty());
    }

    #[test]
    fn the_next_deadline_is_that_of_the_owner_silent_for_longest() {
        let runs = Runs::default();
        let limit = Duration::from_secs(3600);
        runs.own("first", "a".into());
        std::thread::sleep(Duration::from_millis(5));
        runs.own("second", "b".into());
        let (silent, next) = runs.silent("local", &Silent, limit);
        assert!(silent.is_empty() && next <= limit - Duration::from_millis(5));
    }
}
