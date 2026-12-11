//! Commit rules: the dep-graph closure, `_id` validation, cache-probe search and the per-row
//! Decision.
//!
//! The dep graph of pending publish parts: the commit closure (a greatest fixed point). A dep names
//! what a part read live. A `[block, i]` file is named by its file id, so only that file meets it;
//! a re-addressable output (a cell run, 1→N children `P++[i]`) is named by its addresses, with no
//! generation, so any gen's recompute of the region meets it.
//!
//! Commit validation: the streaming `_id` merge-join over sorted hashes, shared by the node's emit
//! dedupe and the coordinator's round, and the schema check.
//!
//! Cache-probe search over key-map runs, without I/O: the caller fetches byte ranges. A probe
//! reads a run's Bloom block and, only on a Bloom hit, the one page its fence keys pick.
//!
//! The Decision pass for per-row calls: a covered fragment is not read; otherwise each row's cell
//! key is probed in the key map.

use crate::order::kway;
use arrow_schema::{DataType, Schema};
use fg_model::Result;
use fg_model::formats::{CellRun, Footer, Loc, Payload, bloom_has, find_in_page};
use fg_model::ids::{FileId, JobId, Key, Pos};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

/// One publish part: what it read live and what it provides.
pub struct Part<D> {
    pub deps: Vec<D>,
    pub provides: Vec<D>,
}

/// The number of parts taken from each stream (pending parts in seq order): each stream's longest
/// prefix whose deps are committed or provided by taken parts. Cycles commit together.
pub fn closure<D: Ord>(streams: &[&[Part<D>]], committed: impl Fn(&D) -> bool) -> Vec<usize> {
    let mut take: Vec<usize> = streams.iter().map(|s| s.len()).collect();
    loop {
        let taken = || streams.iter().zip(&take).flat_map(|(s, &n)| &s[..n]);
        let provided: BTreeSet<&D> = taken().flat_map(|p| &p.provides).collect();
        let met = |d: &D| committed(d) || provided.contains(d);
        let cut =
            |(s, &n): (&&[Part<D>], &usize)| s[..n].iter().position(|p| !p.deps.iter().all(met)).unwrap_or(n);
        let next: Vec<usize> = streams.iter().zip(&take).map(cut).collect();
        if next == take {
            return take;
        }
        take = next;
    }
}

/// One side of the join, oldest first: a committed `_id` run newer than the head the node probed,
/// or a part. `ids` are sorted by hash; `T` says where each row is (its position, or more).
pub struct Side<'a, T = Pos> {
    pub job: JobId,
    pub ids: &'a [(Key, T)],
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Verdict<T = Pos> {
    /// The id again within one side: emit dedupe drops this row.
    Drop(T),
    /// Another job wrote the id before: its old row is deleted in the same round.
    Upsert {
        old: T,
        new: T,
    },
    Fail(Fail<T>),
}

/// Fails the job, with both sides as evidence.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Fail<T = Pos> {
    /// One job wrote the id in two parts.
    Duplicate {
        id: Key,
        first: T,
        second: T,
    },
    Type {
        column: String,
        first: (DataType, Pos),
        second: (DataType, Pos),
    },
}

pub fn join<T: Clone>(sides: &[Side<T>]) -> Vec<Verdict<T>> {
    let ids = sides.iter().map(|s| s.ids.iter().map(|(k, p)| (k, p))).collect();
    let mut out = vec![];
    let mut prev: Option<(&Key, usize, &T)> = None;
    for (id, s, pos) in kway(ids) {
        match prev {
            Some((k, side, _)) if k == id && side == s => {
                out.push(Verdict::Drop(pos.clone()));
                continue;
            }
            Some((k, side, first)) if k == id && sides[side].job == sides[s].job => {
                let (first, second) = (first.clone(), pos.clone());
                out.push(Verdict::Fail(Fail::Duplicate { id: *id, first, second }));
            }
            Some((k, _, old)) if k == id => out.push(Verdict::Upsert { old: old.clone(), new: pos.clone() }),
            _ => {}
        }
        prev = Some((id, s, pos));
    }
    out
}

/// Emit dedupe on the node: drops the rows `join` drops within one part.
pub fn dedupe(ids: &mut Vec<(Key, Pos)>) {
    let side = Side { job: JobId(0), ids };
    let dropped = join(&[side]).into_iter().map(|v| match v {
        Verdict::Drop(pos) => pos,
        v => unreachable!("one side gives only drops: {v:?}"),
    });
    let dropped: BTreeSet<Pos> = dropped.collect();
    ids.retain(|(_, pos)| !dropped.contains(pos));
}

/// The first column that two parts type differently; `Null` widens to any type, also inside a
/// list, struct or map (a list of only `[]`). Each part comes with its schema and its first
/// row's position.
pub fn types(parts: &[(&Schema, Pos)]) -> Option<Fail> {
    let mut seen: BTreeMap<&str, (DataType, &Pos)> = BTreeMap::new();
    let fields = parts.iter().flat_map(|(s, pos)| s.fields().iter().map(move |f| (f, pos)));
    for (f, pos) in fields {
        let (t, first) = seen.entry(f.name()).or_insert((DataType::Null, pos));
        match filled(t, f.data_type()) {
            Some(both) => {
                if *t == DataType::Null {
                    *first = pos; // the first part that types it
                }
                *t = both
            }
            None => {
                let (first, second) = ((t.clone(), first.clone()), (f.data_type().clone(), pos.clone()));
                return Some(Fail::Type { column: f.name().clone(), first, second });
            }
        }
    }
    None
}

/// The type `a` and `b` both are once each `Null` in one takes the other's type there.
pub fn filled(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    let field = |x: &arrow_schema::Field, y: &arrow_schema::Field| {
        let t = filled(x.data_type(), y.data_type())?;
        (x.name() == y.name())
            .then(|| x.clone().with_data_type(t).with_nullable(x.is_nullable() || y.is_nullable()))
    };
    Some(match (a, b) {
        (a, b) if a == b => a.clone(),
        (Null, t) | (t, Null) => t.clone(),
        (Binary | LargeBinary, Struct(s)) | (Struct(s), Binary | LargeBinary)
            if fg_model::formats::is_bytes_blob(s) =>
        {
            Struct(s.clone())
        }
        (List(x), List(y)) => List(field(x, y)?.into()),
        (LargeList(x), LargeList(y)) => LargeList(field(x, y)?.into()),
        (Map(x, s), Map(y, _)) => Map(field(x, y)?.into(), *s),
        (Struct(x), Struct(y)) if x.len() == y.len() => {
            Struct(x.iter().zip(y.iter()).map(|(x, y)| field(x, y)).collect::<Option<Vec<_>>>()?.into())
        }
        _ => return None,
    })
}

/// Target keys per hash bucket (~320 KiB Bloom, ~12 KiB fences < 64 KiB `WHOLE`).
pub const BUCKET_ROWS: u64 = 1 << 18;

/// Adaptive prefix bits for a run of `rows` keys: `0` when small, up to `12` (4,096 buckets) at 1B+.
pub fn bucket_bits(rows: u64) -> u8 {
    if rows <= BUCKET_ROWS {
        0
    } else {
        rows.div_ceil(BUCKET_ROWS).next_power_of_two().trailing_zeros().min(12) as u8
    }
}

/// Top `bits` of a uniform BLAKE3 `Key` (already contiguous in sorted order).
pub fn bucket(key: &Key, bits: u8) -> u16 {
    if bits == 0 { 0 } else { u16::from_be_bytes([key.0[0], key.0[1]]) >> (16 - bits) }
}

/// True when `key` belongs to a run with `(bits, b)` (always true for unbucketed `bits == 0`).
pub fn bucket_matches(key: &Key, bits: u8, b: u16) -> bool {
    bits == 0 || bucket(key, bits) == b
}

/// The page of a run that can hold `key`: the last whose fence key is at most `key`.
pub fn page(footer: &Footer, key: &Key) -> Option<usize> {
    footer.fences.partition_point(|f| f <= key).checked_sub(1)
}

/// Looks `key` up in `runs`, newest first: the newest run holding it wins. `fetch(run, range)`
/// returns those bytes of that run; a page is binary-searched in place, never decoded whole.
pub fn probe<P: Payload, B: AsRef<[u8]>>(
    runs: &[impl std::borrow::Borrow<Footer>],
    key: &Key,
    mut fetch: impl FnMut(usize, Range<u64>) -> B,
) -> Result<Option<P>> {
    for (r, footer) in runs.iter().map(|f| f.borrow()).enumerate() {
        let Some(i) = page(footer, key) else { continue };
        if !bloom_has(fetch(r, footer.bloom_block(key)).as_ref(), key) {
            continue;
        }
        if let Some(p) = find_in_page::<P>(fetch(r, footer.page(i)).as_ref(), key)? {
            return Ok(Some(p));
        }
    }
    Ok(None)
}

/// Merges sorted runs, newest first, into one sorted run where the newest entry per key wins.
pub fn merge<P, I: Iterator<Item = (Key, P)>>(runs: Vec<I>) -> impl Iterator<Item = (Key, P)> {
    let mut last = None;
    kway(runs).filter_map(move |(k, _, p)| (last.replace(k) != Some(k)).then_some((k, p)))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Decision {
    /// The fragment has a cell for every row under the key set: nothing to read.
    Covered,
    Hit(Loc),
    New,
}

/// `coverage` is the fragment's coverage row for the column: the op key it was computed under and
/// the files it read. `read` is the files a read now uses; `keys` is `{op_key} ∪ keeps(op_key)`;
/// `hit` is the key-map probe of the row's cell key.
pub fn per_row(
    coverage: Option<(Key, &[FileId])>,
    read: &[FileId],
    keys: &[Key],
    hit: Option<Loc>,
) -> Decision {
    match (coverage, hit) {
        (Some((key, files)), _) if keys.contains(&key) && files == read => Decision::Covered,
        (_, Some(loc)) => Decision::Hit(loc),
        _ => Decision::New,
    }
}

/// A cell-cache entry: where the cell's value is, and the value's key (`keys::value_keys`), so a
/// stage reading the cell keys its rows without reading the value.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct CellLoc {
    pub at: Loc,
    pub value: Key,
}

impl Payload for CellLoc {
    const WIDTH: usize = Loc::WIDTH + 16;
    fn put(self, out: &mut Vec<u8>) {
        self.at.put(out);
        out.extend(self.value.0);
    }
    fn get(b: &[u8]) -> CellLoc {
        CellLoc { at: Loc::get(b), value: Key(b[Loc::WIDTH..Self::WIDTH].try_into().expect("16 bytes")) }
    }
}

/// The cache entries of a cell run stored as `file`, sorted: each successful cell's key, row and
/// value key. Failures are never cached; of equal keys the first row is kept.
pub fn entries(run: &CellRun, file: FileId) -> Result<Vec<(Key, CellLoc)>> {
    let values = crate::keys::value_keys(run.values.as_ref())?;
    let cells = run.offsets.iter().zip(&run.keys).enumerate();
    let ok = cells.filter(|(_, (o, _))| run.failed.binary_search(o).is_err());
    let loc = |row: usize| CellLoc { at: Loc { file, row: row as u32, n: 1 }, value: values[row] };
    let mut out: Vec<(Key, CellLoc)> = ok.map(|(row, (_, k))| (*k, loc(row))).collect();
    rayon::slice::ParallelSliceMut::par_sort_unstable_by_key(&mut out[..], |e| (e.0, e.1.at.row)); // the first row stays
    out.dedup_by_key(|e| e.0);
    Ok(out)
}

#[cfg(test)]
#[path = "tests/commit.rs"]
mod tests;
