//! A 1→N op's parents: which run again and which keep their children.
//!
//! `Reuse` keeps what earlier runs expanded (core-model §5 "Children"). An input fragment whose
//! every parent was expanded under an accepted recipe (this op's, or one it keeps) is skipped, but
//! for `refresh=` parents; it is recorded by `coverage(input, fragment, <Rows name>)` with
//! `files_read = v<Lance version>` (`Part::expanded`). The children of parents deleted since are
//! voided first (`version_diff`), and a fragment whose read columns moved since (an edit that kept
//! its id) is not skipped. A parent that runs again first voids the children committed before it,
//! found by one forward scan of the output.

use crate::cell::ADDR;
use crate::engine::Sink;
use crate::expand::Spec;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::lease::Lease;
use fg_model::part::Expanded;
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::stream::BoxStream;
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
    started: bool,
    /// Committed output rows this lease voided.
    pub(crate) gone: BTreeSet<u64>,
    stale: Option<Stale>,
}

impl Reuse {
    pub(crate) fn of(lease: &Lease, spec: &Spec) -> Reuse {
        let op = spec.op.op_key;
        let kept = lease.state.keeps.iter().filter(|k| k.0 == op).flat_map(|k| k.1.iter().copied());
        let binding = fg_logic::keys::binding(spec.params.iter().map(|p| &p.1));
        let recipe = |k: Key| fg_logic::keys::recipe_key(&k, &spec.constants, &binding);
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
        let (failed, started, stale) = (false, false, None);
        Reuse { covered, reads, refresh, version, recipe, seen, failed, started, gone, stale }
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

    /// Once, at the first input: the child ranges of parents deleted since their fragment was
    /// expanded, under `rank`; a fragment whose read columns moved since is expanded again.
    pub(crate) async fn deleted(
        &mut self,
        sink: &Sink,
        over: TableId,
        rank: Option<i64>,
    ) -> Result<Vec<PosRange>> {
        let Some(now) = self.version.filter(|_| !std::mem::replace(&mut self.started, true)) else {
            return Ok(vec![]);
        };
        let olds: BTreeSet<u64> = self.covered.values().map(|c| c.0).filter(|v| *v < now).collect();
        let mut ranges = vec![];
        for old in olds {
            let diff = fg_store::tables::version_diff(&sink.store, over, old, now).await?;
            let then = |f: FileId| self.covered.get(&f).is_some_and(|c| c.0 == old);
            let gone = diff.deleted.into_iter().filter(|d| then(d.0.file()));
            ranges.extend(gone.map(|d| PosRange::children(under(rank, d.1))));
            self.moved(old, &diff.moved);
        }
        Ok(ranges)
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

    /// What the lease expanded whole, unless a parent failed.
    pub(crate) fn expanded(&self, spec: &Spec) -> Option<Expanded> {
        let (table, name, op_key, recipe) = (spec.over, spec.name.clone(), spec.op.op_key, self.recipe);
        let fragments = self.seen.iter().copied().collect();
        let version = self.version.filter(|_| !self.failed)?;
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

#[cfg(test)]
#[path = "tests/reuse.rs"]
mod tests;
