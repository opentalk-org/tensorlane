//! Which peer gets which unit. No I/O.
use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::Arc;

use tl_core::Set;
use tl_run::RunId;
use tl_types::{PackId, PeerId, PeerInfo, WorkUnit};
use tokio::sync::Semaphore;

use super::run::Run;
use super::{Avoid, StageNeeds, State};
use crate::mesh::pack_of;

/// Peers that hold each pack.
type Holders = HashMap<PackId, Vec<PeerId>>;

/// Peers that can take work, with the number of units each still has room for.
struct Room<'a> {
    free: HashMap<&'a str, (&'a PeerInfo, usize)>,
}

impl<'a> Room<'a> {
    fn of(
        runs: &HashMap<RunId, Run>,
        peers: &'a HashMap<PeerId, PeerInfo>,
        avoid: &HashMap<PeerId, Avoid>,
        prefetch: usize,
    ) -> Self {
        let load = |peer: &str| {
            let units = runs.values().filter_map(|run| run.in_flight.get(peer));
            units.map(|units| units.len()).sum::<usize>()
        };
        let usable = peers.values().filter(|info| !avoid.contains_key(&info.peer_id));
        let free = usable.map(|info| (info, prefetch.saturating_sub(load(&info.peer_id))));
        let free = free.filter(|(_, free)| *free > 0);
        Self { free: free.map(|(info, free)| (info.peer_id.as_str(), (info, free))).collect() }
    }

    /// How many units of a stage find a peer.
    fn fitting(&self, needs: &StageNeeds) -> usize {
        self.free.values().filter(|(info, _)| needs.fits(info)).map(|(_, free)| free).sum()
    }

    /// Of the peers that have what the unit needs: the preferred one, then one of the wanted profile, then one without
    /// a GPU if the unit needs none, then the one that holds most of the input, then the one with the most room. A
    /// full peer is passed over: waiting for it costs more than moving the input.
    ///
    /// Locality comes after what the peers are for, because every unit reads at least the description of its stage, and
    /// whoever has those few bytes must not attract work that keeps its GPU from units that run nowhere else. Such work
    /// still goes there once all other peers are full.
    fn pick(&mut self, unit: &WorkUnit, needs: &StageNeeds, holders: &Holders) -> Option<PeerId> {
        let mut local: HashMap<&str, u64> = HashMap::new();
        for extent in &unit.inputs {
            let peers = pack_of(extent).and_then(|pack| holders.get(&pack));
            for peer in peers.into_iter().flatten().collect::<Set<_>>() {
                *local.entry(peer).or_default() += extent.len;
            }
        }
        let preferred = |peer: &str| unit.prefer_peers.iter().position(|preferred| preferred == peer);
        let rank = |info: &'a PeerInfo, free: usize| {
            let peer = info.peer_id.as_str();
            let preferred = Reverse(preferred(peer).unwrap_or(usize::MAX));
            let spares_gpu = needs.wants_gpu() || info.gpu_millis == 0;
            let local = local.get(peer).copied().unwrap_or(0);
            (preferred, needs.suits(info), spares_gpu, local, free, Reverse(peer))
        };
        let fitting = self.free.values_mut().filter(|(info, _)| needs.fits(info));
        let (info, free) = fitting.max_by_key(|(info, free)| rank(info, *free))?;
        let peer = info.peer_id.as_str();
        *free -= 1;
        if *free == 0 {
            self.free.remove(peer);
        }
        Some(peer.to_owned())
    }
}

/// Where a run is when units are dealt.
struct Turn<'a> {
    run: &'a mut Run,
    /// No peer with room fits the lanes before this one. Room only shrinks, so that holds for the rest of the deal.
    lane: usize,
}

impl Turn<'_> {
    /// Assign the first unit of the run that a peer can take now.
    fn deal(&mut self, room: &mut Room<'_>, holders: &Holders) -> Option<(PeerId, WorkUnit)> {
        while let Some(unit) = self.run.queue.first(self.lane) {
            if room.fitting(self.run.needs(&unit.stage)) == 0 {
                self.lane += 1;
                continue;
            }
            // Only for a unit that has a peer, so that one without never holds up the rest of the run.
            if !self.run.permits.obtain() {
                return None;
            }
            let unit = self.run.queue.first(self.lane)?;
            let peer = room.pick(unit, self.run.needs(&unit.stage), holders)?;
            let unit = self.run.queue.take(self.lane)?;
            self.run.assign(&peer, &unit);
            return Some((peer, unit));
        }
        None
    }
}

impl State {
    /// Packs that the units read which may go out next: of no stage more units than find a peer.
    pub(super) fn packs_of_next(&self, prefetch: usize) -> Set<PackId> {
        let room = Room::of(&self.runs, &self.peers, &self.avoid, prefetch);
        let lanes = self.runs.values().flat_map(|run| run.queue.lanes().map(move |lane| (run, lane)));
        let units = lanes.flat_map(|(run, (stage, units))| units.iter().take(room.fitting(run.needs(stage))));
        units.flat_map(|unit| &unit.inputs).filter_map(pack_of).collect()
    }

    /// Assign queued units to peers. Runs take turns, so that a large one does not hold up a small one, and a stage
    /// that no peer can take now stays where it is and lets those behind it pass.
    pub(super) fn deal(&mut self, prefetch: usize, holders: &Holders) -> Vec<(PeerId, WorkUnit)> {
        let mut room = Room::of(&self.runs, &self.peers, &self.avoid, prefetch);
        let mut turns: Vec<_> = self.runs.values_mut().map(|run| Turn { run, lane: 0 }).collect();
        let mut dealt = Vec::new();
        loop {
            let before = dealt.len();
            dealt.extend(turns.iter_mut().filter_map(|turn| turn.deal(&mut room, holders)));
            if dealt.len() == before {
                break;
            }
        }
        turns.into_iter().for_each(|turn| turn.run.permits.put_back());
        dealt
    }

    /// Runs with a unit for a peer that their own limit held back, unless somebody waits for that already.
    pub(super) fn held_back(&mut self) -> Vec<(RunId, Arc<Semaphore>)> {
        let held = |(id, run): (&RunId, &mut Run)| Some((id.clone(), run.permits.wait()?));
        self.runs.iter_mut().filter_map(held).collect()
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;
    use serde::de::value::{Error as Invalid, StrDeserializer};
    use tl_types::{Extent, RunRecord};

    use super::*;

    fn unit(stage: &str, partition: u32) -> WorkUnit {
        // The crate of `PersistMode` is not a dependency.
        let persist = Deserialize::deserialize(StrDeserializer::<Invalid>::new("Stored")).unwrap();
        WorkUnit {
            run_id: "run".into(),
            stage: stage.into(),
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

    fn state(units: Vec<WorkUnit>, peers: &[(&str, u32)]) -> State {
        let mut run = Run::new(RunRecord { run_id: "run".into(), ..RunRecord::default() });
        run.declare_needs("train", StageNeeds { gpu_millis: 1000, ..StageNeeds::default() }).unwrap();
        run.enqueue(units, 100).unwrap();
        let peer = |&(id, gpu_millis): &(&str, u32)| {
            let peer_id: PeerId = id.into();
            (peer_id.clone(), PeerInfo { peer_id, cpu_millis: 1000, gpu_millis, ..PeerInfo::default() })
        };
        State {
            runs: [("run".into(), run)].into(),
            peers: peers.iter().map(peer).collect(),
            ..State::default()
        }
    }

    fn queue(state: &State) -> Vec<(&str, u32)> {
        let units = state.runs["run"].queue.lanes().flat_map(|(_, units)| units);
        units.map(|unit| (unit.stage.as_str(), unit.partition)).collect()
    }

    #[test]
    fn a_deal_without_a_fitting_peer_ends_the_round_and_keeps_the_queue() {
        let units = vec![unit("train", 0), unit("map", 0), unit("train", 1), unit("map", 1)];
        let mut state = state(units, &[("cpu", 0)]);
        // Only `hand_out` deals, and it sleeps after an empty deal.
        assert_eq!(state.deal(8, &Holders::new()).len(), 2);
        assert_eq!(queue(&state), [("train", 0), ("train", 1)]);
        assert!(state.deal(8, &Holders::new()).is_empty());
        assert_eq!(queue(&state), [("train", 0), ("train", 1)]);
    }

    #[test]
    fn a_first_run_waits_for_news_of_the_peers_and_a_second_one_does_not() {
        let mut state = state(vec![unit("train", 0)], &[("gpu", 1000)]);
        let run = state.runs.remove("run").unwrap();
        state.start("run".into(), run).unwrap();
        assert!(state.deal(8, &Holders::new()).is_empty(), "the peer may have changed since the last run");
        let peer_id: PeerId = "gpu".into();
        let gpu =
            PeerInfo { peer_id: peer_id.clone(), cpu_millis: 1000, gpu_millis: 1000, ..PeerInfo::default() };
        state.peers.insert(peer_id, gpu);
        state.start("other".into(), Run::new(RunRecord::default())).unwrap();
        assert_eq!(state.deal(8, &Holders::new()).len(), 1);
    }

    fn reading(partition: u32, pack: PackId) -> WorkUnit {
        let key = format!("packs/main/{pack:032x}.pk");
        let inputs = vec![Extent { origin: 0, key, offset: 0, len: 10, hash: Default::default() }];
        WorkUnit { inputs, ..unit("map", partition) }
    }

    fn peers(dealt: &[(PeerId, WorkUnit)]) -> Vec<&str> {
        dealt.iter().map(|(peer, _)| peer.as_str()).collect()
    }

    #[test]
    fn work_without_a_gpu_leaves_the_peer_that_has_one_even_if_that_holds_the_input() {
        let at = |peers: &[&str]| Holders::from([(7, peers.iter().map(ToString::to_string).collect())]);
        let units = || vec![reading(0, 7), reading(1, 7)];
        let mut state_of_two = state(units(), &[("cpu", 0), ("gpu", 1000)]);
        assert_eq!(peers(&state_of_two.deal(1, &at(&["gpu"]))), ["cpu", "gpu"]);
        // Among equals, whoever holds the input comes first.
        let mut equal = state(units(), &[("a", 0), ("b", 0)]);
        assert_eq!(peers(&equal.deal(8, &at(&["b"]))), ["b", "b"]);
    }

    #[test]
    fn packs_are_looked_up_for_all_that_may_go_out_whatever_waits_before_it() {
        let mut units: Vec<_> =
            (0..20).map(|i| WorkUnit { stage: "train".into(), ..reading(i, 9) }).collect();
        units.extend([reading(0, 7), reading(1, 8), reading(2, 6)]);
        let mut state = state(units, &[("cpu", 0)]);
        assert_eq!(state.packs_of_next(2), Set::from([7, 8]));
        // One that nobody looked up goes out all the same.
        assert_eq!(state.deal(2, &Holders::new()).len(), 2);
        assert!(state.packs_of_next(2).is_empty());
    }

    #[test]
    fn the_limit_of_a_run_is_used_only_by_units_that_have_a_peer() {
        let mut state = state(vec![unit("train", 0), unit("map", 0), unit("map", 1)], &[("cpu", 0)]);
        let limit = Arc::new(Semaphore::new(1));
        state.runs.get_mut("run").unwrap().permits.limit(limit.clone());
        let dealt = state.deal(8, &Holders::new());
        assert_eq!(dealt.iter().map(|(_, unit)| unit.stage.as_str()).collect::<Vec<_>>(), ["map"]);
        assert_eq!((limit.available_permits(), state.held_back().len(), state.held_back().len()), (0, 1, 0));
        state.runs.get_mut("run").unwrap().lose("cpu");
        assert_eq!(limit.available_permits(), 1, "nothing runs any more");
        state.peers.clear();
        assert!(state.deal(8, &Holders::new()).is_empty());
        assert_eq!(limit.available_permits(), 1, "nobody could run it");
    }
}
