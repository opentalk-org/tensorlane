//! `_pos` values and ranges. A position encodes as its elements, each a big-endian i64 with the
//! sign bit flipped, so byte order equals `Vec<i64>` order and a prefix sorts first. −∞ is
//! `i64::MIN`.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};

pub const NEG_INF: i64 = i64::MIN;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Pos(pub Vec<i64>);

impl Pos {
    pub fn encode(&self) -> Vec<u8> {
        self.0
            .iter()
            .flat_map(|&x| (x as u64 ^ 1 << 63).to_be_bytes())
            .collect()
    }
    pub fn decode(bytes: &[u8]) -> Result<Pos> {
        if !bytes.len().is_multiple_of(8) {
            return Err(Error::Corrupt(format!("_pos of {} bytes", bytes.len())));
        }
        let x = |c: &[u8]| (u64::from_be_bytes(c.try_into().unwrap()) ^ 1 << 63) as i64;
        Ok(Pos(bytes.chunks(8).map(x).collect()))
    }

    pub fn child(&self, i: i64) -> Pos {
        Pos([&self.0[..], &[i]].concat())
    }

    /// The first position after every position below `self`; `None` past the last.
    fn successor(&self) -> Option<Pos> {
        let mut p = self.0.clone();
        while p.pop_if(|x| *x == i64::MAX).is_some() {}
        *p.last_mut()? += 1;
        Some(Pos(p))
    }
}

/// The positions `lo <= q < hi`; no `hi` means no upper bound.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct PosRange {
    pub lo: Pos,
    pub hi: Option<Pos>,
}

impl PosRange {
    /// `P++*`: every position below `p`, not `p` itself.
    pub fn children(p: Pos) -> PosRange {
        PosRange::tail(p, NEG_INF)
    }
    /// `P++[n..)`.
    pub fn tail(p: Pos, n: i64) -> PosRange {
        PosRange {
            lo: p.child(n),
            hi: p.successor(),
        }
    }
    /// `[block, >k]`: `prefix ++ [i]` for every `i > k`, and the positions below them.
    pub fn after(prefix: Pos, k: i64) -> PosRange {
        PosRange::tail(prefix, k.checked_add(1).expect("k below i64::MAX"))
    }
    pub fn contains(&self, q: &Pos) -> bool {
        self.lo <= *q && self.hi.as_ref().is_none_or(|hi| q < hi)
    }
    /// The positions below `at` and the rest.
    pub fn split(self, at: &Pos) -> (PosRange, PosRange) {
        let below_hi = match &self.hi {
            Some(hi) if hi < at => hi.clone(),
            _ => at.clone(),
        };
        let below = PosRange {
            lo: self.lo.clone(),
            hi: Some(below_hi),
        };
        let above = PosRange {
            lo: self.lo.max(at.clone()),
            hi: self.hi,
        };
        (below, above)
    }
}

#[cfg(test)]
mod tests;
