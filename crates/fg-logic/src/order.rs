//! Order rules: `_pos` by writer kind, and merges.
//!
//! `_pos` rules by writer kind (core-model §2). A 1→1 cell has no position of its own: it sits on
//! its row's address. A row-local view arm `k` is `row.child(k)`. These rules keep input order only
//! over prefix-free input positions (`[1]` and `[1, 0]` would give `[1, 2]` > `[1, 0, 0]`), which
//! every writer of a table emits.
//!
//! Merges: a k-way merge of sorted sources (shared by probe, `_id` join and overlay), the live
//! ordered merge by `_pos` with `Advanced` marks and a spilling reorder buffer, and the overlay of
//! cell runs.

use fg_model::ids::{Key, NEG_INF, Pos, PosRange};
use fg_model::{formats::CellRun, wire::Mark};
use std::{cmp::Reverse, collections::BinaryHeap, collections::VecDeque, mem};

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

/// Merges sources sorted by key into `(key, source, item)`; equal keys come out in source order.
pub fn kway<K: Ord, T, I: Iterator<Item = (K, T)>>(
    mut sources: Vec<I>,
) -> impl Iterator<Item = (K, usize, T)> {
    let mut heads: Vec<Option<T>> = sources.iter().map(|_| None).collect();
    let mut heap = BinaryHeap::new();
    let mut advance = move |s: usize, heads: &mut Vec<Option<T>>, heap: &mut BinaryHeap<_>| {
        let next = sources[s]
            .next()
            .map(|(k, t)| (heads[s] = Some(t), heap.push(Reverse((k, s)))));
        next.is_some()
    };
    (0..heads.len()).for_each(|s| _ = advance(s, &mut heads, &mut heap));
    std::iter::from_fn(move || {
        let Reverse((k, s)) = heap.pop()?;
        let t = heads[s].take().unwrap();
        advance(s, &mut heads, &mut heap);
        Some((k, s, t))
    })
}

/// Where the reorder buffer puts rows past its budget.
pub trait Spill<T> {
    type Run;
    fn spill(&mut self, rows: Vec<(Pos, T)>) -> Self::Run;
    fn load(&mut self, run: Self::Run) -> Vec<(Pos, T)>;
}

/// What a producer can still emit.
enum Frontier {
    Any,
    Above(Pos),
    Nothing,
}

enum Seg<T, R> {
    Mem(VecDeque<(Pos, T)>),
    /// Spilled rows and the first one's position.
    Spilled(Pos, R),
}

struct Input<T, R> {
    segs: VecDeque<Seg<T, R>>,
    frontier: Frontier,
}

impl<T, R> Input<T, R> {
    fn head(&self) -> Option<&Pos> {
        match self.segs.front()? {
            Seg::Mem(rows) => rows.front().map(|r| &r.0),
            Seg::Spilled(first, _) => Some(first),
        }
    }
    fn in_memory(&self) -> usize {
        let rows = |s: &Seg<T, R>| {
            if let Seg::Mem(rows) = s {
                rows.len()
            } else {
                0
            }
        };
        self.segs.iter().map(rows).sum()
    }
}

/// The live ordered merge: rows from producers that each emit in increasing `_pos`, released in
/// `_pos` order once no producer can still emit a lower position.
pub struct Merge<T, S: Spill<T>> {
    inputs: Vec<Input<T, S::Run>>,
    held: usize,
    budget: usize,
    spill: S,
}

impl<T, S: Spill<T>> Merge<T, S> {
    /// `budget` is the number of rows held in memory before spilling.
    pub fn new(producers: usize, budget: usize, spill: S) -> Self {
        let input = || Input {
            segs: VecDeque::new(),
            frontier: Frontier::Any,
        };
        Merge {
            inputs: (0..producers).map(|_| input()).collect(),
            held: 0,
            budget,
            spill,
        }
    }

    pub fn push(&mut self, producer: usize, pos: Pos, item: T) {
        let input = &mut self.inputs[producer];
        input.frontier = Frontier::Above(pos.clone());
        match input.segs.back_mut() {
            Some(Seg::Mem(rows)) => rows.push_back((pos, item)),
            _ => input
                .segs
                .push_back(Seg::Mem(VecDeque::from([(pos, item)]))),
        }
        self.held += 1;
        while self.held > self.budget {
            self.spill_one();
        }
    }

    /// Spills the newest in-memory rows of the producer holding the most.
    fn spill_one(&mut self) {
        let input = self
            .inputs
            .iter_mut()
            .max_by_key(|i| i.in_memory())
            .unwrap();
        let mut segs = input.segs.iter_mut().rev();
        let seg = segs
            .find(|s| matches!(s, Seg::Mem(r) if !r.is_empty()))
            .expect("held rows");
        let Seg::Mem(rows) = mem::replace(seg, Seg::Mem(VecDeque::new())) else {
            unreachable!()
        };
        self.held -= rows.len();
        *seg = Seg::Spilled(rows[0].0.clone(), self.spill.spill(rows.into()));
    }

    pub fn mark(&mut self, producer: usize, mark: &Mark) {
        let frontier = &mut self.inputs[producer].frontier;
        match (mark, &*frontier) {
            (Mark::Advanced(p), Frontier::Above(q)) if p <= q => {}
            (Mark::Advanced(p), _) => *frontier = Frontier::Above(p.clone()),
            (Mark::End, _) => *frontier = Frontier::Nothing,
            (Mark::Settled(_), _) => {}
        }
    }

    pub fn pop(&mut self) -> Option<(Pos, T)> {
        let (i, head) = (self.inputs.iter().enumerate())
            .filter_map(|(i, input)| Some((i, input.head()?)))
            .min_by(|a, b| a.1.cmp(b.1))?;
        let blocked = |input: &Input<T, S::Run>| match &input.frontier {
            _ if input.head().is_some() => false,
            Frontier::Any => true,
            Frontier::Above(p) => p < head,
            Frontier::Nothing => false,
        };
        if self.inputs.iter().any(blocked) {
            return None;
        }
        let segs = &mut self.inputs[i].segs;
        if let Some(Seg::Spilled(..)) = segs.front() {
            let Some(Seg::Spilled(_, run)) = segs.pop_front() else {
                unreachable!()
            };
            let rows: VecDeque<_> = self.spill.load(run).into();
            self.held += rows.len();
            segs.push_front(Seg::Mem(rows));
        }
        let Some(Seg::Mem(rows)) = segs.front_mut() else {
            unreachable!()
        };
        let row = rows.pop_front();
        if rows.is_empty() {
            segs.pop_front();
        }
        self.held -= 1;
        row
    }

    /// Rows held in memory.
    pub fn held(&self) -> usize {
        self.held
    }

    #[cfg(test)]
    fn spill(&self) -> &S {
        &self.spill
    }
}

/// The newest entry per offset among `runs` (oldest first) whose op key is in `keys`, as
/// `(offset, run, entry)` by offset. A failed entry wins like any other.
pub fn overlay(runs: &[&CellRun], keys: &[Key]) -> Vec<(u32, usize, usize)> {
    let newest_first = runs
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, r)| keys.contains(&r.op_key));
    let entries =
        newest_first.map(|(i, r)| r.offsets.iter().enumerate().map(move |(e, &o)| (o, (i, e))));
    let mut out: Vec<(u32, usize, usize)> = vec![];
    for (o, _, (i, e)) in kway(entries.collect()) {
        if out.last().is_none_or(|last| last.0 != o) {
            out.push((o, i, e));
        }
    }
    out
}

#[cfg(test)]
#[path = "tests/order.rs"]
mod tests;
