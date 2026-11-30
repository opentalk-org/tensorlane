//! `_pos` rules by writer kind (core-model §2). A 1→1 cell has no position of its own: it sits on
//! its row's address. A row-local view arm `k` is `row.child(k)`. These rules keep input order only
//! over prefix-free input positions (`[1]` and `[1, 0]` would give `[1, 2]` > `[1, 0, 0]`), which
//! every writer of a table emits.

use fg_model::pos::{NEG_INF, Pos, PosRange};

/// The positions of one call's yields: `prefix ++ [i]`, `i` counting from 0 across batches. The
/// prefix is the parent for 1→N children, `[block]` for a `[block, i]` call, `[block, k]` for
/// link `k` of a chain, and `bucket(..)` for a `by=` bucket.
pub struct Yields {
    prefix: Pos,
    next: i64,
}

impl Yields {
    pub fn new(prefix: Pos) -> Yields {
        Yields { prefix, next: 0 }
    }
    pub fn take(&mut self, n: usize) -> Vec<Pos> {
        let start = self.next;
        self.next += n as i64;
        (start..self.next).map(|i| self.prefix.child(i)).collect()
    }
}

/// `[rank] ++ source`: a row of a copy or of one writer of a multi-writer table.
pub fn copy(rank: i64, source: &Pos) -> Pos {
    Pos([&[rank], &source.0[..]].concat())
}

/// The prefix of a `by=` bucket's yields: the input position of the last row read (`[−∞]` before
/// the first read), then the bucket.
pub fn bucket(last_read: Option<&Pos>, bucket: i64) -> Pos {
    last_read
        .map_or(Pos(vec![NEG_INF]), Pos::clone)
        .child(bucket)
}

/// What dropping or redefining the writer of `rank` voids: the prefix `[rank]`.
pub fn writer_void(rank: i64) -> PosRange {
    PosRange::children(Pos(vec![rank]))
}

#[cfg(test)]
mod tests;
