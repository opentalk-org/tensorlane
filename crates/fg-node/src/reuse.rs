//! 1→N parent reuse (`coverage` + `version_diff`), cell `Writer`, and 1→N `_id` `Probe`.

use crate::cell::ADDR;
pub(crate) use crate::cutoff::under;
use crate::cutoff::{CoveredCursor, Prior, live_fragments, prior_hashes};
use crate::engine::Sink;
use crate::expand::Spec;
pub(crate) use crate::records::{Flushed, Writer, sorted};
use crate::stamp::{self, Head};
pub(crate) use crate::writer::Probe;
use arrow_array::{Array, RecordBatch, UInt32Array, cast::AsArray, types::UInt64Type};
use fg_logic::keys;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::lease::Lease;
use fg_model::part::Expanded;
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::{StreamExt, stream::BoxStream};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Default)]
enum Refresh {
    #[default]
    None,
    All,
    Ids(BTreeSet<String>),
}
#[derive(Clone)]
pub(crate) enum Action {
    Skip,
    Run(Option<Prior>),
}
#[derive(Default)]
pub(crate) struct Reuse {
    covered: BTreeMap<FileId, (u64, u64, bool)>,
    cursor: CoveredCursor,
    reads: BTreeSet<String>,
    refresh: Refresh,
    rank: Option<i64>,
    sampled: bool,
    version: Option<u64>,
    recipe: Key,
    seen: BTreeSet<FileId>,
    pub(crate) failed: bool,
    failed_cells: BTreeSet<u64>,
    live_cols: BTreeSet<String>,
    voids: Vec<PosRange>,
    pub(crate) gone: BTreeSet<u64>,
    stale: Option<Stale>,
    empty_parents: BTreeSet<Key>,
}

impl Reuse {
    pub(crate) fn of(lease: &Lease, spec: &Spec) -> Reuse {
        let op = spec.op.op_key;
        let kept = lease.state.keeps.iter().filter(|k| k.0 == op).flat_map(|k| k.1.iter().copied());
        let binding = keys::binding(spec.params.iter().map(|p| &p.1));
        let read = keys::read_recipes(spec.params.iter().map(|p| &p.1), spec.over, &lease.state.recipes);
        let streams = [&spec.streams[..], &read[..]].concat();
        let recipe = |k: Key| keys::recipe_at(keys::recipe_key(&k, &spec.constants, &binding), &streams);
        let accepted: BTreeSet<Key> = std::iter::once(op).chain(kept).map(recipe).collect();
        let at = |c: &fg_model::record::Coverage| -> Option<(u64, u64)> {
            let s = c.files_read.strip_prefix('v')?;
            let (l, v) = s.split_once(':').map_or((s, None), |(l, v)| (l, Some(v)));
            Some((l.parse().ok()?, v.and_then(|v| v.parse().ok()).unwrap_or(u64::MAX)))
        };
        let mut covered: BTreeMap<FileId, (u64, u64, bool)> = lease
            .state
            .coverage
            .iter()
            .filter(|c| c.table_id == spec.over && c.column_name == spec.name)
            .filter_map(|c| at(c).map(|(l, v)| (c.fragment, (l, v, accepted.contains(&c.recipe)))))
            .collect();
        let mut leaves = vec![];
        stamp::leaves(&spec.params, &mut leaves);
        let reads: BTreeSet<String> = leaves.into_iter().map(|l| l.0.to_owned()).collect();
        let read_ops = crate::stages::transitive_ops(spec.over, &reads, &lease.state.recipes);
        let dirty =
            |k: &Key| lease.options.refresh.contains(k) || lease.options.slice.iter().any(|s| s.0 == *k);
        if read_ops.iter().any(dirty) {
            covered.clear();
        } else if lease.inputs.iter().any(|i| i.table == spec.over) {
            crate::zset::retain_live_covered(&mut covered, lease, spec.over, &reads);
        }
        let slice: BTreeSet<String> =
            lease.options.slice.iter().filter(|s| s.0 == op).flat_map(|s| s.1.iter().cloned()).collect();
        let refresh = match (slice.is_empty(), lease.options.refresh.contains(&op)) {
            (false, _) => Refresh::Ids(slice),
            (true, true) => Refresh::All,
            (true, false) => Refresh::None,
        };
        let (version, sampled) =
            (lease.lance.iter().find(|l| l.0 == spec.over).map(|l| l.1), lease.options.limit.is_some());
        let empty_parents = lease
            .state
            .coverage
            .iter()
            .filter(|c| c.table_id == lease.table && c.column_name.starts_with("__fg_0:"))
            .map(|c| c.op_key)
            .collect();
        let (rank, recipe, failed) = (spec.rank, recipe(op), sampled);
        let mut r = Reuse {
            covered,
            reads,
            refresh,
            rank,
            sampled,
            version,
            recipe,
            failed,
            empty_parents,
            ..Default::default()
        };
        r.cursor = CoveredCursor::from_set(&live_fragments(&lease.state.files, spec.over), &r.skips());
        r
    }

    pub(crate) fn live_cols(mut self, lease: &Lease, spec: &Spec, g: &fg_logic::ir::GraphSpec) -> Reuse {
        if lease.inputs.iter().any(|i| i.table == spec.over)
            && let Some(t) = lease.heads.iter().find(|h| h.1 == spec.over).map(|h| h.0.as_str())
        {
            self.live_cols = g
                .nodes
                .keys()
                .filter_map(|n| match n {
                    fg_logic::ir::Name::Column { table, column } if table == t => Some(column.clone()),
                    _ => None,
                })
                .collect();
        }
        self
    }

    pub(crate) async fn diffed(mut self, store: &Store, lease: &Lease, spec: &Spec) -> Result<Reuse> {
        let Some(now) = self.version else { return Ok(self) };
        let live = live_fragments(&lease.state.files, spec.over);
        let olds: BTreeSet<u64> = self.covered.values().map(|c| c.0).filter(|v| *v < now).collect();
        for old in olds {
            let diff = crate::storage::version_diff(store, spec.over, old, now).await?;
            let then = |f: FileId| self.covered.get(&f).is_some_and(|c| c.0 == old);
            let gone = diff.deleted.into_iter().filter(|d| then(d.0.file()));
            self.voids.extend(gone.map(|d| PosRange::children(under(spec.rank, d.1))));
            self.moved(old, &diff.moved);
        }
        self.covered.retain(|f, _| live.binary_search(f).is_ok());
        let cols = crate::stages::transitive_cols(spec.over, &self.reads, &lease.state.recipes);
        for f in lease.state.files.iter().filter(|f| f.table_id == spec.over && f.retired.is_none()) {
            if f.column_name.as_deref().is_some_and(|c| cols.contains(c))
                && self.covered.get(&f.fragment).is_some_and(|c| f.version > c.1)
            {
                self.covered.remove(&f.fragment);
            }
        }
        let skips = self.skips();
        self.cursor = CoveredCursor::from_set(&live, &skips);
        self.seen = skips;
        let static_reads: BTreeSet<String> = self.reads.difference(&self.live_cols).cloned().collect();
        self.failed_cells = if static_reads.is_empty() || self.short_circuits(lease, spec) {
            BTreeSet::new()
        } else {
            crate::flight::failed_cells(store, lease, spec.over, Some(&static_reads)).await?
        };
        Ok(self)
    }

    pub(crate) fn cursor(&self) -> &CoveredCursor {
        &self.cursor
    }

    pub(crate) fn short_circuits(&self, lease: &Lease, spec: &Spec) -> bool {
        matches!(self.refresh, Refresh::None)
            && !lease.options.follow
            && !lease.options.live.contains(&spec.over)
            && !lease.inputs.iter().any(|i| i.table == spec.over)
            && !self.cursor.has_uncovered(&live_fragments(&lease.state.files, spec.over))
    }

    pub(crate) fn skips(&self) -> BTreeSet<FileId> {
        let none = matches!(self.refresh, Refresh::None);
        self.covered.iter().filter(|c| none && c.1.2).map(|c| *c.0).collect()
    }

    pub(crate) fn skip(&mut self, file: FileId, id: &str) -> bool {
        self.seen.insert(file);
        match &self.refresh {
            Refresh::None => self.cursor.is_covered(file) || self.covered.get(&file).is_some_and(|c| c.2),
            Refresh::All => false,
            Refresh::Ids(ids) => !ids.contains(id) && self.covered.get(&file).is_some_and(|c| c.2),
        }
    }

    pub(crate) fn select(
        &mut self,
        spec: &Spec,
        file: FileId,
        batch: &RecordBatch,
        vet: &[PosRange],
    ) -> Result<Vec<(usize, Head)>> {
        let (ids, positions) = Head::places(spec, batch)?;
        let addrs = batch
            .column_by_name(ADDR)
            .ok_or_else(|| Error::Invalid("rows without address".into()))?
            .as_primitive::<UInt64Type>();
        let live_fail = batch.column_by_name("__fg_failed").and_then(|c| c.as_string_opt::<i32>());
        let mut keep = Vec::with_capacity(batch.num_rows());
        for r in 0..batch.num_rows() {
            let bad = self.failed_cells.contains(&addrs.value(r))
                || live_fail
                    .and_then(|c| c.is_valid(r).then(|| c.value(r)))
                    .is_some_and(|s| s.split(',').any(|col| self.reads.contains(col)));
            if bad {
                self.failed = true;
                self.voids.push(PosRange::children(positions[r].clone()));
            } else if vet.iter().any(|rg| rg.contains(&positions[r])) || !self.skip(file, &ids[r]) {
                keep.push(r);
            }
        }
        if keep.is_empty() {
            return Ok(vec![]);
        }
        let target = if keep.len() == batch.num_rows() {
            batch.clone()
        } else {
            take_record_batch(batch, &UInt32Array::from_iter_values(keep.iter().map(|&r| r as u32)))?
        };
        let calls = stamp::cell_keys(
            &spec.op.op_key,
            &spec.constants,
            (&spec.params, &spec.streams),
            &target,
            &stamp::Known::new(),
        )?;
        Ok(keep
            .into_iter()
            .enumerate()
            .map(|(k, r)| {
                let a = addrs.value(r);
                let at = Row { file: FileId(a >> 32), row: a as u32 };
                (r, Head { id: ids[r].clone(), pos: positions[r].clone(), call: calls[k], at })
            })
            .collect())
    }

    pub(crate) fn deleted(&mut self) -> Vec<PosRange> {
        std::mem::take(&mut self.voids)
    }
    pub(crate) fn moved(&mut self, old: u64, moved: &[(FileId, String)]) {
        for (f, c) in moved {
            if self.reads.contains(c) && self.covered.get(f).is_some_and(|x| x.0 == old) {
                self.covered.remove(f);
            }
        }
    }

    async fn open_stale(&mut self, sink: &Sink, (t, v): (TableId, u64), start: Option<&Pos>) -> Result<()> {
        if self.stale.is_none() {
            if let Some(lo) = start
                && let Some((_, fs)) = sink.own_lance.get(&t)
                && !fs
                    .iter()
                    .any(|f| serde_json::from_str::<(Pos, Pos)>(&f.span).map_or(true, |(_, hi)| hi >= *lo))
            {
                return Ok(());
            }
            let cols = &[ADDR, "_pos", "__fg_h"];
            let rows = crate::storage::scan_after(&sink.store, t, v, start, cols).await?;
            self.stale = Some(Stale { rows, held: VecDeque::new() });
        }
        Ok(())
    }

    async fn fill_stale(&mut self) -> Result<bool> {
        let Some(s) = self.stale.as_mut() else { return Ok(false) };
        let Some(batch) = s.rows.next().await else { return Ok(false) };
        let b = batch?;
        let bad = || Error::Invalid("a scan without _rowaddr or _pos".into());
        let (addrs, pos) = b.column_by_name(ADDR).zip(b.column_by_name("_pos")).ok_or_else(bad)?;
        let h = b.column_by_name("__fg_h").and_then(|c| c.as_fixed_size_binary_opt());
        for (i, (&a, p)) in addrs
            .as_primitive::<UInt64Type>()
            .values()
            .iter()
            .zip(Pos::from_arrow(pos.as_list::<i32>())?)
            .enumerate()
        {
            let stamp = h.and_then(|h| h.is_valid(i).then(|| h.value(i).try_into().ok()).flatten());
            s.held.push_back((a, p, stamp));
        }
        Ok(true)
    }

    pub(crate) async fn check_parents(
        &mut self,
        sink: &mut Sink,
        output: Option<(TableId, u64)>,
        parents: &[(Pos, Key)],
    ) -> Result<Vec<Action>> {
        if parents.is_empty() {
            return Ok(vec![]);
        }
        if !self.covered.is_empty()
            && !matches!(self.refresh, Refresh::None)
            && let Some((t, _)) = output
            && sink.own_lance.contains_key(&t)
        {
            let ranges: Vec<PosRange> = parents.iter().map(|(p, _)| PosRange::children(p.clone())).collect();
            let gone = &mut self.gone;
            let hits = crate::drivers::void_stored_hits(sink, output, &ranges, |a| gone.insert(a)).await?;
            self.voids.extend(hits.into_iter().zip(ranges).filter_map(|(h, rg)| h.then_some(rg)));
            return Ok(vec![Action::Run(None); parents.len()]);
        }
        let Some(out_tv) = output else { return Ok(vec![Action::Run(None); parents.len()]) };
        let full_scan = self.covered.is_empty() && !self.sampled;
        let start = if full_scan {
            self.rank.map(|r| Pos(vec![r]))
        } else {
            Some(PosRange::children(parents[0].0.clone()).lo)
        };
        self.open_stale(sink, out_tv, start.as_ref()).await?;
        let (mut pending, mut gone) =
            (Vec::with_capacity(parents.len()), BTreeMap::<FileId, Vec<u32>>::new());
        let in_rank = |q: &Pos, r: Option<i64>| r.is_none_or(|k| q.0.first() == Some(&k));
        for (p, call) in parents {
            let (range, mut matched) = (PosRange::children(p.clone()), vec![]);
            loop {
                while let Some((_, q, _)) = self.stale.as_ref().and_then(|s| s.held.front()) {
                    if q >= &range.lo && !range.contains(q) {
                        break;
                    }
                    let (a, q, h) = self.stale.as_mut().unwrap().held.pop_front().unwrap();
                    if range.contains(&q) {
                        matched.push((a, q, h));
                    } else if full_scan && in_rank(&q, self.rank) && self.gone.insert(a) {
                        gone.entry(FileId(a >> 32)).or_default().push(a as u32);
                        self.voids.push(PosRange { hi: q.successor(), lo: q });
                    }
                }
                if self.stale.as_ref().is_some_and(|s| !s.held.is_empty()) || !self.fill_stale().await? {
                    break;
                }
            }
            let want = matches!(self.refresh, Refresh::None).then(|| keys::child_stamp(call, 0).0);
            let hit = (!matched.is_empty() && want.is_some_and(|w| matched[0].2 == Some(w)))
                || (matched.is_empty() && want.is_some() && self.empty_parents.contains(call));
            pending.push((!hit).then(|| matched.into_iter().map(|(a, _, _)| a).collect::<Vec<_>>()));
        }
        gone.into_iter().for_each(|(f, offs)| sink.void(f, offs));
        let groups: Vec<Vec<u64>> = pending.iter().filter_map(|p| p.clone()).collect();
        let mut priors = prior_hashes(&sink.store, out_tv, &groups).await?.into_iter();
        Ok(pending
            .into_iter()
            .map(|p| p.map_or(Action::Skip, |_| Action::Run(priors.next().flatten())))
            .collect())
    }

    pub(crate) async fn drain_orphans(
        &mut self,
        sink: &mut Sink,
        output: Option<(TableId, u64)>,
    ) -> Result<()> {
        let Some(out_tv) = output.filter(|_| self.covered.is_empty() && !self.sampled) else { return Ok(()) };
        self.open_stale(sink, out_tv, self.rank.map(|r| Pos(vec![r])).as_ref()).await?;
        let mut gone = BTreeMap::<FileId, Vec<u32>>::new();
        loop {
            while let Some((a, q, _)) = self.stale.as_mut().and_then(|s| s.held.pop_front()) {
                if self.rank.is_some_and(|k| q.0.first().is_some_and(|&r| r > k)) {
                    self.stale = None;
                    break;
                }
                if self.rank.is_none_or(|k| q.0.first() == Some(&k)) && self.gone.insert(a) {
                    gone.entry(FileId(a >> 32)).or_default().push(a as u32);
                    self.voids.push(PosRange { hi: q.successor(), lo: q });
                }
            }
            if !self.fill_stale().await? {
                break;
            }
        }
        gone.into_iter().for_each(|(f, offs)| sink.void(f, offs));
        Ok(())
    }

    pub(crate) fn expanded(&self, spec: &Spec) -> Option<Expanded> {
        let (table, name, op_key, recipe) = (spec.over, spec.name.clone(), spec.op.op_key, self.recipe);
        let fragments = self.seen.iter().copied().collect();
        let version = (!self.failed).then_some(self.version.unwrap_or(0))?;
        Some(Expanded { table, version, name, op_key, recipe, fragments })
    }
}

struct Stale {
    rows: BoxStream<'static, Result<RecordBatch>>,
    held: VecDeque<(u64, Pos, Option<[u8; 16]>)>,
}

#[cfg(test)]
#[path = "tests/reuse.rs"]
mod tests;
