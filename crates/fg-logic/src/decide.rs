//! The Decision pass (core-model §5): a pure function over facts the coordinator fetched in four
//! batched phases. Per call, loop or stored view it returns `Hit`, `From(j)` (the first link to
//! compute; `From(0)` is a fresh start) or `Covered`. Per-row cells decide row by row
//! (`commit::per_row`); `op` folds those per fragment.

use crate::chain::{self, Change};
use crate::commit;
use fg_model::part::LinkRecord;
use fg_model::record::ChainStatus;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Decision {
    /// Every fragment is covered: nothing to read or run.
    Covered,
    /// Every link hits and the call returned.
    Hit,
    /// Restart from link `j − 1`'s state (init when 0) and compute link `j` on.
    From(u64),
}

/// A stored chain (F3): its status and links in `k` order.
#[derive(Clone, Copy, Debug)]
pub struct Stored<'a> {
    pub status: ChainStatus,
    pub links: &'a [LinkRecord],
}

/// The decision for one stateful call: `stored` is the chain under its call key or a kept one,
/// `changes` the earliest change per producer since its links' read versions (F4).
pub fn chain(stored: Option<Stored>, changes: &[Change], limit_changed: bool, refresh: bool) -> Decision {
    let Some(Stored { status, links }) = stored.filter(|_| !refresh) else {
        return Decision::From(0);
    };
    match chain::first_missing(links, changes, limit_changed) {
        Some(j) => Decision::From(j as u64),
        None if status == ChainStatus::Returned && !links.is_empty() => Decision::Hit,
        None => Decision::From(links.len() as u64),
    }
}

/// The decision for a per-row op from its rows' decisions (`commit::per_row`): `Covered` when all
/// are, `Hit` when none is new, otherwise `From(0)`.
pub fn op(rows: impl IntoIterator<Item = commit::Decision>) -> Decision {
    let (mut covered, mut hit) = (true, true);
    for d in rows {
        covered &= d == commit::Decision::Covered;
        hit &= d != commit::Decision::New;
    }
    match (covered, hit) {
        (true, _) => Decision::Covered,
        (_, true) => Decision::Hit,
        _ => Decision::From(0),
    }
}
