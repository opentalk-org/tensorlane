//! Old history that costs more to keep than to compute again. Without a measured cost a revision stays.
use std::collections::HashMap;

use tl_core::{Map, Result};
use tl_run::{CommitId, CostPricing, CostSample, Eviction};
use tl_types::Commit;

use super::Run;
use super::pages::Pages;
use crate::walk::Reach;

/// How many histories need an object, and its size.
type Held = HashMap<String, (usize, u64)>;

/// Prefixes of the objects with the data of tables.
const DATA: [&str; 3] = ["packs/", "blobs/", "manifests/"];

/// What the run behind a commit took to compute.
#[derive(Clone, Debug, Default)]
pub struct RunCost {
    pub sample: CostSample,
    /// Rows and seconds of each worker.
    pub placements: Map<String, (u64, f64)>,
}

/// A replaced revision that is old enough to go.
struct Candidate {
    id: CommitId,
    /// A newer commit has the same tables in better places.
    compacted: bool,
    /// Data that no newer revision has.
    own_bytes: u64,
    /// Objects that no newer revision of its history needs, nor anything that stays.
    objects: Vec<String>,
    /// Days of storage that cost as much as computing it again. Infinite if unknown.
    days: f64,
}

impl Run<'_> {
    /// The prices of a policy that evicts by them, with the size that it allows.
    pub(super) fn prices(&self) -> Option<(&CostPricing, f64, u64)> {
        let (days, max_bytes) = match self.policy.eviction {
            Eviction::BreakEven { min_days } => (min_days, 0),
            Eviction::Budget { max_bytes, min_break_even_days } => (min_break_even_days, max_bytes),
            Eviction::Manual | Eviction::Ttl { .. } => return None,
        };
        let prices = self.policy.gc_pricing.as_ref().filter(|_| self.evict)?;
        Some((prices, days, max_bytes))
    }

    /// Mark the rest of the histories whose recent part is marked, but for what is cheaper to compute again.
    /// Follows the other roots, because dropping what one of them has would free nothing.
    pub(super) async fn price_history(&mut self) -> Result<()> {
        let Some((_, min_days, max_bytes)) = self.prices() else { return Ok(()) };
        let mut chains = Vec::new();
        for child in std::mem::take(&mut self.marks.expiring) {
            chains.push(self.candidates(child).await?);
        }
        let mut ahead = Reach { chunks: Some(Map::new()), ..Reach::default() };
        let mut held = Held::new();
        // A later chain ends where it meets an earlier one, so it has the newer owners of what they share.
        for chain in chains.iter_mut().rev() {
            // Each history is walked for itself, because an object stays for as long as any of them needs it.
            (ahead.pages, ahead.objects) = Default::default();
            for reach in [&self.marks.pinned, &self.marks.tips] {
                for (file, pages) in &reach.pages {
                    ahead.pages.entry(*file).or_default().extend(pages);
                }
            }
            for candidate in chain.iter_mut().filter(|candidate| !candidate.compacted) {
                self.price(candidate, &mut ahead).await?;
                for object in &candidate.objects {
                    held.entry(object.clone()).or_default().0 += 1;
                }
            }
        }
        let live = self.live_bytes(&mut held).await?;
        let mut stored = if max_bytes == 0 { u64::MAX } else { live };
        // History stays without gaps, so only its oldest part can go.
        let mut droppable: Vec<usize> = chains.iter().map(|chain| cheap(chain, min_days)).collect();
        let mut dropped = Vec::new();
        while stored > max_bytes {
            let oldest = chains.iter().zip(&droppable).enumerate().filter(|(_, (_, left))| **left > 0);
            let days = |chain: &[Candidate]| chain.last().map_or(f64::INFINITY, |oldest| oldest.days);
            let next = oldest.min_by(|(_, (a, _)), (_, (b, _))| days(a).total_cmp(&days(b)));
            let Some((index, _)) = next else { break };
            droppable[index] -= 1;
            if let Some(gone) = chains[index].pop() {
                let freed = freed(&gone, &mut held);
                stored = stored.saturating_sub(freed);
                dropped.push((gone, freed));
            }
        }
        for candidate in chains.into_iter().flatten() {
            let commit = self.commit(&candidate.id).await?;
            if candidate.compacted {
                self.superseded(&candidate.id, &commit, 0).await?;
            } else {
                self.pin(&candidate.id, &commit).await?;
            }
        }
        for (gone, freed) in &dropped {
            if !gone.compacted && !self.marks.walked.contains(&gone.id) {
                self.report.evicted_commits += 1;
                self.report.evicted_bytes += freed;
            }
        }
        Ok(())
    }

    /// The revisions before `child`, newest first, up to where history ends or another chain has it.
    async fn candidates(&mut self, mut child: Commit) -> Result<Vec<Candidate>> {
        let mut found = Vec::new();
        while let Some(parent) = child.parent.clone() {
            let Some(commit) = self.store.stored_commit(0, &parent).await? else { break };
            // A protected history is kept whole, whatever it costs.
            let kept = self.marks.history.contains(&(parent.clone(), true));
            if kept || !self.marks.history.insert((parent.clone(), false)) {
                break;
            }
            let compacted = child.compacted_from.as_ref() == Some(&parent);
            found.push(Candidate { id: parent, compacted, own_bytes: 0, objects: Vec::new(), days: 0.0 });
            child = commit;
        }
        Ok(found)
    }

    /// Find what a revision has for itself. `ahead` is what the newer ones have, and takes that in.
    async fn price(&self, candidate: &mut Candidate, ahead: &mut Reach) -> Result<()> {
        let Some((prices, ..)) = self.prices() else { return Ok(()) };
        let commit = self.commit(&candidate.id).await?;
        let mut chunks = ahead.chunks.replace(Map::new()).unwrap_or_default();
        let mut blobs = std::mem::take(&mut ahead.blobs);
        let newer = std::mem::take(&mut ahead.objects);
        self.store.reach_commit(&candidate.id, &commit, ahead).await?;
        for object in std::mem::replace(&mut ahead.objects, newer) {
            if ahead.objects.insert(object.clone()) && is_data(&object) && !self.marks.holds(&object) {
                candidate.objects.push(object);
            }
        }
        let marks = [&self.marks.pinned, &self.marks.tips];
        for (pack, found) in ahead.chunks.take().into_iter().flatten() {
            let kept = marks.map(|reach| reach.chunks.as_ref().and_then(|chunks| chunks.get(&pack)));
            let newer = chunks.entry(pack).or_default();
            for (offset, chunk) in found {
                let kept = kept.iter().flatten().any(|chunks| chunks.contains_key(&offset));
                if newer.insert(offset, chunk).is_none() && !kept {
                    candidate.own_bytes += chunk.0;
                }
            }
        }
        for (key, blob) in std::mem::take(&mut ahead.blobs) {
            let (len, kept) = (blob.len, self.marks.holds(&key));
            if blobs.insert(key, blob).is_none() && !kept {
                candidate.own_bytes += len;
            }
        }
        (ahead.chunks, ahead.blobs) = (Some(chunks), blobs);
        if candidate.own_bytes == 0 {
            return Ok(());
        }
        let cost = match self.hooks {
            Some(hooks) => hooks.cost(&commit).await?,
            None => None,
        };
        candidate.days = match cost {
            Some(cost) if cost.sample.worker_s > 0.0 || cost.sample.usd > 0.0 => {
                let sample = CostSample { bytes: candidate.own_bytes, ..cost.sample };
                prices.resolve(None, &cost.placements).break_even_days(&sample)
            }
            _ => f64::INFINITY,
        };
        Ok(())
    }

    /// Size of the objects that the marks or these histories need, without what only the unit cache has. Looks up the
    /// sizes in `held`.
    async fn live_bytes(&self, held: &mut Held) -> Result<u64> {
        let mut total = 0;
        for prefix in DATA {
            let mut pages = Pages::new(prefix);
            while let Some(page) = pages.next(&**self.store.local()).await? {
                for entry in page {
                    if let Some((_, len)) = held.get_mut(&entry.key) {
                        *len = entry.len;
                    } else if !self.marks.holds(&entry.key) {
                        continue;
                    }
                    total += entry.len;
                }
            }
        }
        Ok(total)
    }
}

fn is_data(key: &str) -> bool {
    DATA.iter().any(|prefix| key.starts_with(prefix))
}

/// What the store gets back without this revision: the objects that no history needs any more.
fn freed(gone: &Candidate, held: &mut Held) -> u64 {
    let mut freed = 0;
    for object in &gone.objects {
        if let Some((histories, len)) = held.get_mut(object) {
            *histories -= 1;
            freed += if *histories == 0 { *len } else { 0 };
        }
    }
    freed
}

/// How many revisions at the old end of a history may go. One that frees nothing goes only with a newer one that
/// does.
fn cheap(chain: &[Candidate], min_days: f64) -> usize {
    let old =
        chain.iter().rev().take_while(|candidate| candidate.days < min_days || candidate.own_bytes == 0);
    let freeing = old.enumerate().filter(|(_, candidate)| candidate.own_bytes > 0);
    freeing.last().map_or(0, |(index, _)| index + 1)
}
