//! Chains (core-model §2 "Chains"): link keys, state digests, input digests, which links a
//! change misses, and early cutoff. Layouts are docs/contracts.md §6:
//!
//! - link key: `Key::derive(Link, [op_key, state digest of link k−1, input digest])`; link 0 takes
//!   the call key as its state digest.
//! - state digest: the first 16 bytes of the checkpoint blob hash (64 hex); a link without a
//!   checkpoint has `Key::derive(Link, ["none"])`.
//! - input digest (K20): BLAKE3 over the framed `fg-input` tag (u32 LE length, then the tag, as in
//!   `Key::derive`), then in read order: per row, producer u32 LE ‖ `__fg_h` ‖ the read cell keys;
//!   per end, `0xFFFFFFFF` ‖ producer u32 LE ‖ each `_pos` element i64 LE. A link that read an end
//!   then hashes `limit` as u64 LE (`u64::MAX` for no limit), so a sample's `End(limit)` differs
//!   from a full run's `End` while its earlier links stay equal. First 16 bytes.
//!
//! What a change misses: link k reads producer p over `(h, hi_k]`, where `h` is the last position
//! of p that the link before it read in the same pass (a pass starts again when a link reads
//! from at or below `h`), and over `(h, ∞)` once it read p's end. A changed, inserted or deleted
//! position x misses link k when it falls in that interval.

use fg_model::ids::{Domain, Key, Pos};
use fg_model::part::LinkRecord;

pub fn link_key(op_key: &Key, prev_state: &Key, input_digest: &Key) -> Key {
    Key::derive(Domain::Link, &[&op_key.0, &prev_state.0, &input_digest.0])
}

/// The state digest of a link whose checkpoint blob hash is `checkpoint`.
pub fn state_digest(checkpoint: Option<&str>) -> Key {
    match checkpoint {
        Some(hash) => hash[..32].parse().expect("a checkpoint hash is 64 hex digits"),
        None => Key::derive(Domain::Link, &[b"none"]),
    }
}

/// The running input digest of one link.
#[derive(Clone)]
pub struct InputDigest {
    hasher: blake3::Hasher,
    ended: bool,
}

impl Default for InputDigest {
    fn default() -> InputDigest {
        let tag = Domain::Input.tag();
        let mut hasher = blake3::Hasher::new();
        hasher.update(&(tag.len() as u32).to_le_bytes()).update(tag);
        InputDigest { hasher, ended: false }
    }
}

impl InputDigest {
    /// A row of `producer` with its stamp and the cell keys read from it.
    pub fn row(&mut self, producer: u32, stamp: &Key, cells: &[Key]) {
        self.hasher.update(&producer.to_le_bytes()).update(&stamp.0);
        cells.iter().for_each(|c| _ = self.hasher.update(&c.0));
    }
    /// `producer`'s end, at its last position.
    pub fn end(&mut self, producer: u32, pos: &Pos) {
        self.hasher.update(&u32::MAX.to_le_bytes()).update(&producer.to_le_bytes());
        pos.0.iter().for_each(|x| _ = self.hasher.update(&x.to_le_bytes()));
        self.ended = true;
    }
    /// The digest so far, for yield stamps (`keys::yield_stamp`).
    pub fn running(&self) -> [u8; 16] {
        self.hasher.finalize().as_bytes()[..16].try_into().unwrap()
    }
    pub fn finish(mut self, limit: Option<u64>) -> Key {
        if self.ended {
            self.hasher.update(&limit.unwrap_or(u64::MAX).to_le_bytes());
        }
        Key(self.running())
    }
}

/// The earliest position of `producer` that changed or was inserted since a link's read version
/// (F4), or a deleted one: a deleted row misses only the link that read it (a `by=` bucket skips
/// the rows of other buckets), an inserted one the link that reads past it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Change {
    pub producer: u32,
    pub at: Pos,
    pub deleted: bool,
}

/// The links whose input `changes` miss, in order. With `limit_changed` every link that read an
/// end misses too.
pub fn missed(links: &[LinkRecord], changes: &[Change], limit_changed: bool) -> Vec<bool> {
    let mut last: Vec<Option<&Pos>> = vec![];
    let mut out = vec![];
    for link in links {
        let mut miss = limit_changed && link.reads.iter().any(|r| r.end);
        for r in &link.reads {
            let p = r.producer as usize;
            last.resize(last.len().max(p + 1), None);
            let after = match (last[p], &r.lo) {
                (Some(h), Some(lo)) if lo > h => Some(h),
                (Some(h), None) => Some(h),
                _ => None,
            };
            let read = |c: &Change| {
                let from = if c.deleted {
                    r.lo.as_ref().is_some_and(|lo| c.at >= *lo)
                } else {
                    after.is_none_or(|h| c.at > *h)
                };
                from && (r.end || r.hi.as_ref().is_some_and(|hi| c.at <= *hi))
            };
            miss |= changes.iter().any(|c| c.producer == r.producer && read(c));
            last[p] = r.hi.as_ref().or(last[p]);
        }
        out.push(miss);
    }
    out
}

/// The first link a change misses.
pub fn first_missing(links: &[LinkRecord], changes: &[Change], limit_changed: bool) -> Option<usize> {
    missed(links, changes, limit_changed).iter().position(|m| *m)
}

/// Early cutoff: after link `j` was recomputed to state digest `state`, the next link to compute.
/// Each later stored link hits while its input did not change and its key, recomputed from the
/// new state, equals the stored key; a hit carries its own stored state on. `links.len()` means
/// every stored link hit. Without `cutoff` (`by=` buckets) it is always `j + 1`.
pub fn resume(
    op_key: &Key,
    links: &[LinkRecord],
    j: usize,
    state: Key,
    missed: &[bool],
    cutoff: bool,
) -> usize {
    let mut state = state;
    for (k, link) in links.iter().enumerate().skip(j + 1) {
        if !cutoff || missed[k] || link_key(op_key, &state, &link.input_digest) != link.key {
            return k;
        }
        state = state_digest(link.state.as_deref());
    }
    links.len().max(j + 1)
}

#[cfg(test)]
#[path = "tests/chain.rs"]
mod tests;
