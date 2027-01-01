//! Who works on a stage.
use std::time::{Duration, Instant};

use tl_core::{Map, Set};
use tl_mesh::StageNeeds;
use tl_types::{PeerId, PeerInfo, UnitKey, WorkUnit};

use crate::progress::Assigned;

/// The units of one stage while peers have them.
pub(super) struct Crew {
    pub keys: Map<u32, UnitKey>,
    pub since: Instant,
    /// How long each unit waited until some peer got it.
    pub waits: Map<UnitKey, Duration>,
    /// Whoever got a unit last.
    pub workers: Map<UnitKey, String>,
    pub at_work: Map<UnitKey, Assigned>,
    /// Units without a receipt.
    pub open: Set<UnitKey>,
    pub done: Set<u32>,
    /// Peers that had room for a unit of the stage at some time, and which start of them that was. What they offer
    /// shrinks while they are busy, but after another start it may be less for good.
    able: Map<PeerId, u64>,
    /// Nothing happened in the run for long, and nothing in this stage since.
    pub stalled: bool,
}

impl Crew {
    pub fn new(units: &[WorkUnit]) -> Self {
        Self {
            keys: units.iter().map(|unit| (unit.partition, unit.unit_key.clone())).collect(),
            since: Instant::now(),
            waits: Map::new(),
            workers: Map::new(),
            at_work: Map::new(),
            open: units.iter().map(|unit| unit.unit_key.clone()).collect(),
            done: Set::new(),
            able: Map::new(),
            stalled: false,
        }
    }

    /// Whether any of the peers can do what is left, now or once it has finished something else.
    pub fn has_staff(&mut self, peers: Vec<PeerInfo>, needs: &StageNeeds) -> bool {
        self.note_able(peers.iter().filter(|peer| needs.fits(peer)));
        // One that is about to leave still finishes what it has.
        let works = |id: &PeerId| self.open.iter().any(|unit| self.workers.get(unit) == Some(id));
        let able = |peer: &&PeerInfo| self.able.get(&peer.peer_id) == Some(&peer.incarnation);
        peers.iter().filter(able).any(|peer| peer.cpu_millis > 0 || works(&peer.peer_id))
    }

    pub fn note_able<'a>(&mut self, peers: impl Iterator<Item = &'a PeerInfo>) {
        self.able.extend(peers.map(|peer| (peer.peer_id.clone(), peer.incarnation)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_busy_peer_still_counts_and_one_that_started_again_with_less_does_not() {
        let needs = StageNeeds { gpu_millis: 1000, vram_bytes: 8, ..StageNeeds::default() };
        let free = PeerInfo {
            peer_id: "a".into(),
            cpu_millis: 1000,
            gpu_millis: 1000,
            vram_bytes: Some(8),
            incarnation: 1,
            ..PeerInfo::default()
        };
        let busy = PeerInfo { vram_bytes: Some(1), ..free.clone() };
        let again = PeerInfo { gpu_millis: 0, vram_bytes: None, incarnation: 2, ..free.clone() };
        let mut crew = Crew::new(&[]);
        assert!(!crew.has_staff(vec![busy.clone()], &needs), "nobody saw it free");
        assert!(crew.has_staff(vec![free], &needs) && crew.has_staff(vec![busy], &needs));
        let unit = UnitKey("unit".into());
        crew.open.insert(unit.clone());
        crew.workers.insert(unit, "a".into());
        assert!(!crew.has_staff(vec![again], &needs), "what it had is lost");
    }
}
