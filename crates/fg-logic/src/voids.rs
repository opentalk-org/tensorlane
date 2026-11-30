//! Voids (core-model §2, §4 #9): what a restart, a short return, a shrunk parent or a changed
//! parent retracts, as position ranges, and their resolution to row addresses on the node.
//!
//! A chain's rows are `[block, k, i]` (link k, row i), so restarting at link j voids `[block, j..)`;
//! a call that returns at link n voids the old links above n; a 1→N parent with n children now
//! voids `P++[n..)`; a deleted parent or one whose call key changed voids `P++*`. A `by=` bucket's
//! rows are `[input pos] ++ [bucket, i]`, so its restart voids bucket b's rows whose input
//! position is above the restart link's last input position: not one range, but one scan.

use fg_model::ids::{FileId, Key, Pos, PosRange, RowAddr};

/// A retraction.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Void {
    Range(PosRange),
    /// Rows of `bucket` read after input position `after` (all of them when `None`).
    Bucket {
        bucket: i64,
        after: Option<Pos>,
    },
}

impl Void {
    pub fn contains(&self, pos: &Pos) -> bool {
        match self {
            Void::Range(r) => r.contains(pos),
            Void::Bucket { bucket, after } => match pos.0.len().checked_sub(2) {
                Some(n) if pos.0[n] == *bucket => after.as_ref().is_none_or(|a| pos.0[..n] > a.0[..]),
                _ => false,
            },
        }
    }
}

/// Restarting a chain at link `j` (`From(j)`): links `j` and above.
pub fn from_link(block: i64, j: u64) -> PosRange {
    PosRange::tail(Pos(vec![block]), j as i64)
}

/// A chain that returned at link `n`: the old links above `n`.
pub fn returned(block: i64, n: u64) -> PosRange {
    from_link(block, n + 1)
}

/// A 1→N parent at `parent` whose call now has `n` children: `P++[n..)`.
pub fn children(parent: &Pos, n: u64) -> PosRange {
    PosRange::tail(parent.clone(), n as i64)
}

/// F4 over 1→N parents `(position, old call key, new call key; None when deleted)`: `P++*` for
/// each deleted parent or changed call key. A relabelled parent keeps its call key and children.
pub fn parents<'a>(parents: impl IntoIterator<Item = (&'a Pos, &'a Key, Option<&'a Key>)>) -> Vec<PosRange> {
    let gone = parents.into_iter().filter(|(_, old, new)| *new != Some(*old));
    gone.map(|(p, ..)| PosRange::children(p.clone())).collect()
}

/// The addresses of `rows` that `voids` retract, by fragment, offsets sorted.
pub fn resolve(voids: &[Void], rows: impl IntoIterator<Item = (Pos, RowAddr)>) -> Vec<(FileId, Vec<u32>)> {
    let mut hit: Vec<RowAddr> =
        rows.into_iter().filter(|(p, _)| voids.iter().any(|v| v.contains(p))).map(|r| r.1).collect();
    hit.sort();
    let mut out: Vec<(FileId, Vec<u32>)> = vec![];
    for a in hit {
        match out.last_mut() {
            Some((f, offsets)) if *f == a.file() => offsets.push(a.offset()),
            _ => out.push((a.file(), vec![a.offset()])),
        }
    }
    out
}

#[cfg(test)]
#[path = "tests/voids.rs"]
mod tests;
