//! A 1→N op's parents: which run again and which keep their children.
//!
//! `Reuse` keeps what earlier runs expanded (core-model §5 "Children"). An input fragment whose
//! every parent was expanded under an accepted recipe (this op's or a kept one, as read) is skipped, but
//! for `refresh=` parents; it is recorded by `coverage(input, fragment, <Rows name>)` with
//! `files_read = v<Lance version>` (`Part::expanded`). Before the feed opens (`diffed`), the
//! children of parents deleted since are found (`version_diff`) and a fragment whose read columns
//! moved since (an edit that kept its id) is uncovered; the feed then never opens a skipped fragment
//! (`skips`), so a 1-row edit reads O(change). A parent that runs again first voids the children
//! committed before it, found by one forward scan of the output.

use crate::cell::{ADDR, Computed};
use crate::engine::Sink;
use crate::expand::Spec;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{RecordBatch, UInt32Array};
use fg_logic::keys;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::lease::Lease;
use fg_model::part::Expanded;
use fg_model::{Error, Result};
use fg_store::cellrun_io::{CellWriter, Ref};
use fg_store::objstore::Store;
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Which parents a refresh calls again.
enum Refresh {
    None,
    All,
    Ids(BTreeSet<String>),
}

/// What a 1→N lease reuses of earlier runs, and what it expanded whole.
pub(crate) struct Reuse {
    /// Input fragments expanded before: the Lance version then, and whether under an accepted recipe.
    covered: BTreeMap<FileId, (u64, bool)>,
    /// The input columns its calls read.
    reads: BTreeSet<String>,
    refresh: Refresh,
    /// The input's Lance version at the lease, and the recipe this lease expands under.
    version: Option<u64>,
    recipe: Key,
    seen: BTreeSet<FileId>,
    pub(crate) failed: bool,
    /// The child ranges of parents deleted since their fragment was expanded, until voided.
    voids: Vec<PosRange>,
    /// Committed output rows this lease voided.
    pub(crate) gone: BTreeSet<u64>,
    stale: Option<Stale>,
}

impl Reuse {
    pub(crate) fn of(lease: &Lease, spec: &Spec) -> Reuse {
        let op = spec.op.op_key;
        let kept = lease.state.keeps.iter().filter(|k| k.0 == op).flat_map(|k| k.1.iter().copied());
        let binding = fg_logic::keys::binding(spec.params.iter().map(|p| &p.1));
        let read = keys::read_recipes(spec.params.iter().map(|p| &p.1), spec.over, &lease.state.recipes);
        let streams = [&spec.streams[..], &read[..]].concat();
        let recipe = |k: Key| keys::recipe_at(keys::recipe_key(&k, &spec.constants, &binding), &streams);
        let accepted: BTreeSet<Key> = std::iter::once(op).chain(kept).map(recipe).collect();
        let mine =
            lease.state.coverage.iter().filter(|c| c.table_id == spec.over && c.column_name == spec.name);
        let at = |c: &fg_model::record::Coverage| c.files_read.strip_prefix('v').and_then(|v| v.parse().ok());
        let covered =
            mine.filter_map(|c| Some((c.fragment, (at(c)?, accepted.contains(&c.recipe))))).collect();
        let slice: BTreeSet<String> =
            lease.options.slice.iter().filter(|s| s.0 == op).flat_map(|s| s.1.iter().cloned()).collect();
        let refresh = match (slice.is_empty(), lease.options.refresh.contains(&op)) {
            (false, _) => Refresh::Ids(slice),
            (true, true) => Refresh::All,
            (true, false) => Refresh::None,
        };
        let version = lease.lance.iter().find(|l| l.0 == spec.over).map(|l| l.1);
        let (seen, gone, recipe) = (BTreeSet::new(), BTreeSet::new(), recipe(op));
        let mut leaves = vec![];
        crate::stamp::leaves(&spec.params, &mut leaves);
        let reads = leaves.into_iter().map(|l| l.0.to_owned()).collect();
        let (failed, voids, stale) = (false, vec![], None);
        Reuse { covered, reads, refresh, version, recipe, seen, failed, voids, gone, stale }
    }

    /// Reads the input's diff since each expansion, before the feed opens: the children of parents
    /// deleted since go to `deleted`, a fragment whose read columns moved is uncovered, and the
    /// live fragments still covered count as expanded by this lease without being read.
    pub(crate) async fn diffed(mut self, store: &Store, lease: &Lease, spec: &Spec) -> Result<Reuse> {
        let Some(now) = self.version else { return Ok(self) };
        let live = |f: &FileId| {
            let files = lease.state.files.iter().filter(|l| l.table_id == spec.over && l.retired.is_none());
            files.filter(|l| l.id == l.fragment).any(|l| l.id == *f)
        };
        let olds: BTreeSet<u64> = self.covered.values().map(|c| c.0).filter(|v| *v < now).collect();
        for old in olds {
            let diff = fg_store::tables::version_diff(store, spec.over, old, now).await?;
            let then = |f: FileId| self.covered.get(&f).is_some_and(|c| c.0 == old);
            let gone = diff.deleted.into_iter().filter(|d| then(d.0.file()));
            self.voids.extend(gone.map(|d| PosRange::children(under(spec.rank, d.1))));
            self.moved(old, &diff.moved);
        }
        self.covered.retain(|f, _| live(f)); // after the diffs: a retired fragment's parents are deleted
        self.seen = self.skips();
        Ok(self)
    }

    /// The input fragments it keeps whole without a row read: covered under an accepted recipe and
    /// not refreshed.
    pub(crate) fn skips(&self) -> BTreeSet<FileId> {
        let none = matches!(self.refresh, Refresh::None);
        self.covered.iter().filter(|c| none && c.1.1).map(|c| *c.0).collect()
    }

    /// Whether parent `id` of input fragment `file` keeps its children without a call.
    pub(crate) fn skip(&mut self, file: FileId, id: &str) -> bool {
        self.seen.insert(file);
        let again = match &self.refresh {
            Refresh::None => false,
            Refresh::All => true,
            Refresh::Ids(ids) => ids.contains(id),
        };
        !again && self.covered.get(&file).is_some_and(|c| c.1)
    }

    /// Once (`Expand::sweep`): the child ranges of parents deleted since their fragment was expanded.
    pub(crate) fn deleted(&mut self) -> Vec<PosRange> {
        std::mem::take(&mut self.voids)
    }

    /// Uncovers the fragments expanded at `old` whose read columns are among `moved`.
    pub(crate) fn moved(&mut self, old: u64, moved: &[(FileId, String)]) {
        for (f, _) in moved.iter().filter(|m| self.reads.contains(&m.1)) {
            if self.covered.get(f).is_some_and(|c| c.0 == old) {
                self.covered.remove(f);
            }
        }
    }

    /// Voids the children that `output` (the lease's table at its start) holds under `parent`,
    /// which runs again; returns whether there were any. Parents come in `_pos` order, so one
    /// forward scan serves the lease.
    pub(crate) async fn stale(
        &mut self,
        sink: &mut Sink,
        output: Option<(TableId, u64)>,
        parent: &Pos,
    ) -> Result<bool> {
        let Some((t, v)) = output else { return Ok(false) };
        let range = PosRange::children(parent.clone());
        if self.stale.is_none() {
            let rows =
                fg_store::tables::scan_after(&sink.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
            self.stale = Some(Stale { rows, held: VecDeque::new() });
        }
        let stale = self.stale.as_mut().expect("opened");
        let mut gone: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        loop {
            while let Some((a, q)) = stale.held.front() {
                if q >= &range.lo && !range.contains(q) {
                    break;
                }
                if range.contains(q) && self.gone.insert(*a) {
                    gone.entry(FileId(a >> 32)).or_default().push(*a as u32);
                }
                stale.held.pop_front();
            }
            if !stale.held.is_empty() {
                break;
            }
            let Some(batch) = stale.rows.next().await else { break };
            let batch = batch?;
            let bad = || Error::Invalid("a scan without _rowaddr or _pos".into());
            let (addrs, pos) =
                batch.column_by_name(ADDR).zip(batch.column_by_name("_pos")).ok_or_else(bad)?;
            let pos = Pos::from_arrow(pos.as_list::<i32>())?;
            stale.held.extend(addrs.as_primitive::<UInt64Type>().values().iter().copied().zip(pos));
        }
        let any = !gone.is_empty();
        gone.into_iter().for_each(|(f, offsets)| sink.void(f, offsets));
        Ok(any)
    }

    /// What the lease expanded whole, unless a parent failed; at version 0 when its input had none
    /// at the lease (made in the same job: the coordinator takes the job's last).
    pub(crate) fn expanded(&self, spec: &Spec) -> Option<Expanded> {
        let (table, name, op_key, recipe) = (spec.over, spec.name.clone(), spec.op.op_key, self.recipe);
        let fragments = self.seen.iter().copied().collect();
        let version = (!self.failed).then_some(self.version.unwrap_or(0))?;
        Some(Expanded { table, version, name, op_key, recipe, fragments })
    }
}

/// `p` under `[rank]`, for a writer's rows.
pub(crate) fn under(rank: Option<i64>, p: Pos) -> Pos {
    rank.map_or(p.clone(), |k| Pos([&[k][..], &p.0].concat()))
}

/// A forward scan of the output's committed `(row address, _pos)`.
struct Stale {
    rows: BoxStream<'static, Result<RecordBatch>>,
    held: VecDeque<(u64, Pos)>,
}

/// A `Writer`'s run, its hits as references by entry, and whether it completes its fragment.
pub(crate) type Flushed = (CellRun, Vec<(usize, Ref)>, bool);

/// A column's cell writer that also tracks which entries are hits.
pub(crate) struct Writer {
    cells: CellWriter,
    /// Per fragment: entries pending, and the hits among them by entry.
    refs: BTreeMap<FileId, (usize, Vec<(usize, Ref)>)>,
    /// Per committed fragment of the lease's table: its rows without a successful cell yet.
    left: BTreeMap<FileId, u64>,
}

impl Writer {
    pub(crate) fn new(column: &str, op_key: Key, left: BTreeMap<FileId, u64>) -> Writer {
        Writer { cells: CellWriter::new(column, op_key), refs: BTreeMap::new(), left }
    }

    /// The runs of the round: one per fragment with buffered cells.
    pub(crate) fn round(&mut self) -> Result<Vec<Flushed>> {
        Ok(self.cells.round()?.into_iter().map(|r| self.flushed(r)).collect())
    }

    /// `run` with its hits; whole once every row of its fragment has a successful cell.
    fn flushed(&mut self, run: CellRun) -> Flushed {
        let (refs, whole) =
            (self.refs.remove(&run.fragment).unwrap_or_default().1, self.left.get(&run.fragment));
        (run, refs, whole == Some(&0))
    }

    /// Pushes the cells of `c`, one run per fragment: each at its row's address. Returns the runs
    /// that reached 32 MiB.
    pub(crate) fn push(&mut self, c: &Computed) -> Result<Vec<Flushed>> {
        let w = self;
        let addrs = c.batch.column_by_name(ADDR).expect("computed rows have addresses");
        let addrs = addrs.as_primitive::<UInt64Type>();
        let values = c.batch.column_by_name(&c.column).expect("the stage's column is set");
        let field = c.batch.schema().field_with_name(&c.column).map(|f| f.metadata().clone());
        w.cells.value_meta = field.expect("the stage's column is set");
        let mut flushed = vec![];
        for cells in c.cells.chunk_by(|a, b| addrs.value(a.0) >> 32 == addrs.value(b.0) >> 32) {
            let fragment = FileId(addrs.value(cells[0].0) >> 32);
            let offsets: Vec<u32> = cells.iter().map(|c| addrs.value(c.0) as u32).collect();
            let keys: Vec<Key> = cells.iter().map(|c| c.1).collect();
            let failed: Vec<u32> = cells.iter().filter(|c| c.2).map(|c| addrs.value(c.0) as u32).collect();
            let picked = crate::cell::rows(&cells.iter().map(|c| c.0).collect::<Vec<_>>());
            w.left.entry(fragment).and_modify(|n| *n = n.saturating_sub((cells.len() - failed.len()) as u64));
            let (pending, refs) = w.refs.entry(fragment).or_default();
            refs.extend(cells.iter().enumerate().filter_map(|(e, c)| Some((*pending + e, c.3?))));
            *pending += cells.len();
            let run = w.cells.push(fragment, &offsets, &keys, &failed, take(values, &picked, None)?)?;
            flushed.extend(run.map(|r| w.flushed(r)));
        }
        Ok(flushed)
    }
}

/// A cell run with its entries in offset order (slices of a fragment release in any order), and
/// its hits (`(entry, ref)`) renumbered to match.
pub(crate) fn sorted((mut run, mut refs, whole): Flushed) -> Result<Flushed> {
    if run.offsets.is_sorted() {
        return Ok((run, refs, whole));
    }
    let mut order: Vec<usize> = (0..run.offsets.len()).collect();
    order.sort_by_key(|i| run.offsets[*i]);
    let mut at = vec![0; order.len()];
    order.iter().enumerate().for_each(|(new, old)| at[*old] = new);
    let picked = UInt32Array::from_iter_values(order.iter().map(|i| *i as u32));
    run.values = lance::deps::datafusion::arrow::compute::take(&run.values, &picked, None)?;
    run.offsets = order.iter().map(|i| run.offsets[*i]).collect();
    run.keys = order.iter().map(|i| run.keys[*i]).collect();
    run.failed.sort();
    refs.iter_mut().for_each(|r| r.0 = at[r.0]);
    refs.sort_by_key(|r| r.0);
    Ok((run, refs, whole))
}

#[cfg(test)]
#[path = "tests/reuse.rs"]
mod tests;
