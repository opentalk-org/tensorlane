//! Which peer gets which unit.
use std::cmp::Reverse;
use std::collections::HashMap;

use tl_core::Set;
use tl_types::{PackId, PeerId, WorkUnit};

/// Peers that can take work, with the number of units each still has room for.
pub(super) struct Room {
    free: HashMap<PeerId, usize>,
}

impl Room {
    pub fn new(peers: impl IntoIterator<Item = (PeerId, usize)>) -> Self {
        Self { free: peers.into_iter().filter(|(_, free)| *free > 0).collect() }
    }

    pub fn total(&self) -> usize {
        self.free.values().sum()
    }

    /// The preferred peer, then the one that holds most of the input, then the one with the most room. A
    /// full peer is passed over: waiting for it costs more than moving the input.
    pub fn pick(&mut self, unit: &WorkUnit, holders: &HashMap<PackId, Vec<PeerId>>) -> Option<PeerId> {
        let mut local: HashMap<&str, u64> = HashMap::new();
        for extent in &unit.inputs {
            let peers = crate::mesh::pack_of(extent).and_then(|pack| holders.get(&pack));
            for peer in peers.into_iter().flatten().collect::<Set<_>>() {
                *local.entry(peer).or_default() += extent.len;
            }
        }
        let preferred = |peer: &str| unit.prefer_peers.iter().position(|preferred| preferred == peer);
        let rank = |(peer, free): &(&PeerId, &mut usize)| {
            let preferred = Reverse(preferred(peer).unwrap_or(usize::MAX));
            (preferred, local.get(peer.as_str()).copied().unwrap_or(0), **free, Reverse((*peer).clone()))
        };
        let (peer, free) = self.free.iter_mut().max_by_key(rank)?;
        let peer = peer.clone();
        *free -= 1;
        if *free == 0 {
            self.free.remove(&peer);
        }
        Some(peer)
    }
}
