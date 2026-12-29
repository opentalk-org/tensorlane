//! Which peers can serve which packs. Only a hint: a wrong one costs a round trip, never a wrong result.
use std::collections::{HashMap, VecDeque};

use tl_core::{Map, Result, Set, invalid};
use tl_types::{Extent, PackId, PeerId};

/// Packs remembered per table. Pack IDs grow with time, so the oldest ones go first.
const MAX_PACKS: usize = 1 << 18;
const MAX_ANNOUNCED: usize = 1 << 14;

/// Packs of one peer, numbered from `start`. It no longer knows any before `oldest`.
pub(super) struct Announcement {
    pub oldest: u64,
    pub start: u64,
    pub packs: Vec<PackId>,
}

#[derive(Default)]
pub(super) struct Locality {
    holders: Map<PackId, Set<PeerId>>,
    /// Scopes of the packs that this peer serves, where they are known.
    scopes: HashMap<PackId, Option<String>>,
    /// Packs of this peer in the order of their announcement, without the first `dropped`.
    own: VecDeque<PackId>,
    dropped: u64,
    /// How many of `own` each peer knows.
    told: HashMap<PeerId, u64>,
    /// How many packs each peer told this one.
    known: HashMap<PeerId, u64>,
}

impl Locality {
    /// Returns whether the pack is new.
    pub fn add_own(&mut self, own: &str, pack: PackId, scope: Option<&str>) -> bool {
        let new = !self.scopes.contains_key(&pack);
        let known = self.scopes.entry(pack).or_default();
        if known.is_none() {
            *known = scope.map(str::to_owned);
        }
        if new {
            self.add(own, pack);
            self.own.push_back(pack);
            if self.own.len() > MAX_PACKS {
                if let Some(oldest) = self.own.pop_front() {
                    self.scopes.remove(&oldest);
                }
                self.dropped += 1;
            }
        }
        new
    }

    /// Whether `extent` lies in a pack that this peer announced. Its key and origin come from another peer,
    /// so the pack ID alone proves nothing.
    pub fn serves(&self, extent: &Extent) -> bool {
        let Some((scope, pack)) = pack_key(extent).filter(|_| extent.origin == 0) else { return false };
        self.scopes.get(&pack).is_some_and(|own| own.as_deref().is_none_or(|own| own == scope))
    }

    fn add(&mut self, peer: &str, pack: PackId) -> bool {
        let new = self.holders.entry(pack).or_default().insert(peer.to_owned());
        if self.holders.len() > MAX_PACKS {
            self.holders.pop_first();
        }
        new
    }

    pub fn holders(&self, pack: PackId) -> Vec<PeerId> {
        self.holders.get(&pack).into_iter().flatten().cloned().collect()
    }

    #[cfg(test)]
    fn holds(&self, peer: &str, pack: PackId) -> bool {
        self.holders.get(&pack).is_some_and(|peers| peers.contains(peer))
    }

    /// What to announce to `peer` next.
    pub fn untold(&self, peer: &str) -> Option<Announcement> {
        let start = self.told.get(peer).copied().unwrap_or(0).max(self.dropped);
        let packs: Vec<_> =
            self.own.iter().skip((start - self.dropped) as usize).take(MAX_ANNOUNCED).copied().collect();
        (!packs.is_empty()).then_some(Announcement { oldest: self.dropped, start, packs })
    }

    pub fn told(&mut self, peer: &str, count: u64) {
        self.told.insert(peer.to_owned(), count);
    }

    /// Record an announcement. Returns how many packs of `peer` are known, which tells a peer whose
    /// earlier announcements were lost in a restart to repeat them.
    pub fn learn(&mut self, peer: &str, news: Announcement) -> Result<u64> {
        let Announcement { oldest, start, packs } = news;
        let end = start.checked_add(packs.len() as u64).filter(|_| packs.len() <= MAX_ANNOUNCED);
        let end = end.ok_or_else(|| invalid("an announcement of too many packs"))?;
        let known = self.known.get(peer).copied().unwrap_or(0);
        if start > known && start > oldest {
            return Ok(known);
        }
        packs.into_iter().for_each(|pack| {
            self.add(peer, pack);
        });
        self.known.insert(peer.to_owned(), end);
        Ok(end)
    }

    pub fn forget_unless(&mut self, live: impl Fn(&str) -> bool) {
        let gone: Set<_> = self.known.keys().filter(|peer| !live(peer)).cloned().collect();
        self.told.retain(|peer, _| live(peer));
        if gone.is_empty() {
            return;
        }
        self.known.retain(|peer, _| !gone.contains(peer));
        self.holders.retain(|_, peers| {
            peers.retain(|peer| !gone.contains(peer));
            !peers.is_empty()
        });
    }
}

/// The pack that `extent` lies in, from its key `packs/<scope>/<pack_id>.pk`.
pub(crate) fn pack_of(extent: &Extent) -> Option<PackId> {
    pack_key(extent).map(|(_, pack)| pack)
}

/// Scope and ID of a pack. Only the exact form that `Storage` writes counts.
fn pack_key(extent: &Extent) -> Option<(&str, PackId)> {
    let (scope, name) = extent.key.strip_prefix("packs/")?.rsplit_once('/')?;
    let pack = PackId::from_str_radix(name.strip_suffix(".pk")?, 16).ok()?;
    (name == format!("{pack:032x}.pk")).then_some((scope, pack))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn announcements_resume_and_recover_from_restarts() {
        let (mut a, mut b) = (Locality::default(), Locality::default());
        let tell = |a: &mut Locality, b: &mut Locality| {
            while let Some(news) = a.untold("b") {
                a.told("b", b.learn("a", news).unwrap());
            }
        };
        assert!(a.add_own("a", 1, None) && a.add_own("a", 2, None) && !a.add_own("a", 1, None));
        tell(&mut a, &mut b);
        assert!(b.holds("a", 1) && b.holds("a", 2) && a.untold("b").is_none());

        // B restarts and has forgotten everything. The next announcement repeats all of it.
        let mut b = Locality::default();
        a.add_own("a", 3, None);
        tell(&mut a, &mut b);
        assert_eq!([1, 2, 3].map(|pack| b.holders(pack)), [["a"]; 3]);

        // A restarts, and its count starts over.
        let mut a = Locality::default();
        a.add_own("a", 9, None);
        tell(&mut a, &mut b);
        assert!(b.holds("a", 9));
        b.forget_unless(|peer| peer != "a");
        assert!(b.holders(9).is_empty());
    }

    #[test]
    fn old_packs_are_dropped_first() {
        let (mut a, mut b) = (Locality::default(), Locality::default());
        let count = MAX_PACKS as u128 + 10;
        (0..count).for_each(|pack| {
            a.add_own("a", pack, None);
        });
        while let Some(news) = a.untold("b") {
            a.told("b", b.learn("a", news).unwrap());
        }
        assert!(!a.holds("a", 9) && a.holds("a", 10) && b.holds("a", 10) && b.holds("a", count - 1));
    }

    #[test]
    fn packs_are_named_by_their_key() {
        let extent = |key: &str| Extent { key: key.into(), ..Extent::default() };
        assert_eq!(pack_of(&extent(&format!("packs/scope/{:032x}.pk", 77))), Some(77));
        assert_eq!(pack_of(&extent("blobs/scope/ab-1.blob")), None);
        assert_eq!(pack_of(&extent("packs/scope/zz.pk")), None);
        assert_eq!(pack_of(&extent("packs/scope/4d.pk")), None, "not how packs are named");
    }

    #[test]
    fn only_the_announced_pack_is_served() {
        let mut own = Locality::default();
        own.add_own("a", 77, Some("team"));
        own.add_own("a", 78, None);
        let extent = |scope: &str, pack: u128, origin| Extent {
            origin,
            key: format!("packs/{scope}/{pack:032x}.pk"),
            ..Extent::default()
        };
        assert!(own.serves(&extent("team", 77, 0)) && own.serves(&extent("any", 78, 0)));
        assert!(!own.serves(&extent("other", 77, 0)), "the same ID in another scope");
        assert!(!own.serves(&extent("team", 77, 5)), "the same key in another store");
        assert!(!own.serves(&extent("team", 79, 0)), "never announced");
        // A peer that claims to hold the pack too changes nothing.
        own.learn("b", Announcement { oldest: 0, start: 0, packs: vec![79] }).unwrap();
        assert!(!own.serves(&extent("team", 79, 0)));
        // Naming the scope later narrows what is served.
        assert!(!own.add_own("a", 78, Some("team")) && !own.serves(&extent("any", 78, 0)));
    }

    #[test]
    fn absurd_announcements_are_refused() {
        let mut own = Locality::default();
        let news = |start, count| Announcement { oldest: start, start, packs: vec![1; count] };
        assert!(own.learn("a", news(u64::MAX, 1)).is_err(), "the count overflows");
        assert!(own.learn("a", news(0, MAX_ANNOUNCED + 1)).is_err());
        assert_eq!(own.learn("a", news(0, MAX_ANNOUNCED)), Ok(MAX_ANNOUNCED as u64));
    }
}
