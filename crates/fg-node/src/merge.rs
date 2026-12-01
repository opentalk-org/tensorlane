//! How the feed reads past a plain scan: the `_pos`-ordered read of an input's committed
//! fragments, and the follow watch of the inputs a `follow=True` lease reads.
//!
//! Fragments mostly hold disjoint position ranges, but an update re-inserts a row at its old
//! position in a newer fragment, so the ordered read merges them by position: it holds one batch
//! per fragment and sends, sliced from the batch with the lowest next position, the run of rows
//! below every other fragment's next one.

use super::live::{Edge, forward};
use crate::aggregate::Source;
use crate::engine::{Event, InputSpec, Lease};
use crate::spill::consolidate;
use crate::zset::weighted;
use arrow_array::BooleanArray;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::wire::Notice;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use fg_store::tables;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, future::try_join_all};
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch};
use std::collections::HashSet;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) type Rows = BoxStream<'static, Result<(FileId, RecordBatch)>>;

/// The unsent rows of a fragment's current batch.
pub(super) struct Head {
    pub(super) file: FileId,
    pub(super) batch: RecordBatch,
    pub(super) pos: Vec<Pos>,
    pub(super) at: usize,
}

impl Head {
    pub(super) fn next(&self) -> &Pos {
        &self.pos[self.at]
    }
}

/// The next non-empty batch of `rows`.
async fn head(rows: &mut Rows) -> Result<Option<Head>> {
    while let Some(read) = rows.next().await {
        let (file, batch) = read?;
        let pos =
            super::positions(&batch)?.ok_or_else(|| Error::Invalid("an ordered read needs _pos".into()))?;
        if !pos.is_empty() {
            return Ok(Some(Head { file, batch, pos, at: 0 }));
        }
    }
    Ok(None)
}

/// The rows of `fragments` in `_pos` order.
pub(crate) fn by_pos(fragments: Vec<Rows>) -> Rows {
    let state: (Vec<Rows>, Option<Vec<Option<Head>>>) = (fragments, None);
    let step = |(mut rows, heads): (Vec<Rows>, Option<Vec<Option<Head>>>)| async move {
        let mut heads = match heads {
            Some(heads) => heads,
            None => try_join_all(rows.iter_mut().map(head)).await?,
        };
        let live = (0..heads.len()).filter(|&i| heads[i].is_some());
        let key = |i: &usize| heads[*i].as_ref().map(Head::next);
        let Some(i) = live.clone().min_by(|a, b| key(a).cmp(&key(b))) else { return Ok(None) };
        let bound = live.filter(|&j| j != i).filter_map(|j| key(&j)).min().cloned();
        let h = heads[i].as_mut().expect("a live fragment");
        let below = h.pos[h.at..].iter().take_while(|p| bound.as_ref().is_none_or(|b| *p < b)).count();
        let n = below.max(1);
        let out = (h.file, h.batch.slice(h.at, n));
        h.at += n;
        if h.at == h.pos.len() {
            heads[i] = head(&mut rows[i]).await?;
        }
        Ok::<_, Error>(Some((out, (rows, Some(heads)))))
    };
    futures::stream::try_unfold(state, step).boxed()
}

/// Forwards the live events of each edge past its committed read up to its cursor
/// (`live::forward`), up to its writers' `Mark::End`; a `follow=True` lease then goes on with its
/// watch's edits.
pub(crate) async fn follow(
    edges: Vec<(TableId, Option<Pos>, Edge)>,
    tx: mpsc::Sender<Result<Event>>,
    watch: Option<(Watch, mpsc::Receiver<Notice>)>,
) {
    let deletes = |t: TableId| {
        watch.as_ref().is_some_and(|w| w.0.tables.iter().any(|w| (w.0, w.2) == (t, Reads::Deletes)))
    };
    let all = edges.into_iter().map(|(t, cursor, edge)| forward(t, cursor, edge, tx.clone(), deletes(t)));
    let all = futures::future::join_all(all);
    let Some((mut watch, mut notices)) = watch else { return drop(all.await) };
    let mut forwarding = std::pin::pin!(all);
    let mut forwarded = false;
    loop {
        tokio::select! {
            _ = &mut forwarding, if !forwarded => forwarded = true,
            notice = notices.recv() => {
                let Some(notice) = notice else { return };
                let edits = watch.edits(&notice).await;
                let failed = edits.is_err();
                for ev in edits.map_or_else(|e| vec![Err(e)], |evs| evs.into_iter().map(Ok).collect()) {
                    if tx.send(ev).await.is_err() {
                        return;
                    }
                }
                if failed {
                    return;
                }
            }
        }
    }
}

/// The follow watch (`follow=True`, core-model §5): after the committed read, each notice that
/// moves a watched input's Lance version past the one read becomes that input's edits, newest
/// version wins (a notice that arrives late is already covered). A view reads them as one
/// weighted delta (−1 old rows, +1 new); other drivers as voids of the deleted positions, then
/// the added rows. Nodes read no catalog, so another job's new cells on a followed table are not
/// seen; a job's own columns reach its followers over edges.
pub(crate) struct Watch {
    store: Store,
    lease: Lease,
    /// Each watched input: its table, the Lance version read, how its readers take edits, and its
    /// columns (`None`: all).
    tables: Vec<(TableId, u64, Reads, Option<BTreeSet<String>>)>,
    /// The versions read, whose manifests the next diff opens (`Store::release_manifests`).
    pins: BTreeMap<TableId, fg_store::objstore::Pins>,
    /// Appended fragments read once accepted (`Notice::accepted`), skipped when they commit.
    early: BTreeSet<FileId>,
}

impl Watch {
    pub(crate) fn new(
        store: Store,
        lease: &Lease,
        inputs: Vec<(TableId, Reads, Option<BTreeSet<String>>)>,
    ) -> Watch {
        // A table with no Lance version in the lease had no rows yet: every commit is new.
        let read = |t: TableId| lease.lance.iter().find(|l| l.0 == t).map_or(0, |l| l.1);
        let tables: Vec<_> = inputs.into_iter().map(|(t, w, c)| (t, read(t), w, c)).collect();
        let pins = tables.iter().map(|w| (w.0, store.pin_manifests(&[(w.0, w.1)]))).collect();
        Watch { store, lease: lease.clone(), tables, pins, early: BTreeSet::new() }
    }

    /// The watched inputs.
    pub(crate) fn tables(&self) -> Vec<TableId> {
        self.tables.iter().map(|w| w.0).collect()
    }

    /// The events of the commits `n` names, per watched input.
    pub(crate) async fn edits(&mut self, n: &Notice) -> Result<Vec<Event>> {
        let mut out = vec![];
        eprintln!(
            "M4DBG watch {:?} notice lance {:?} heads {:?}",
            self.tables.iter().map(|t| (t.0, t.1, t.2)).collect::<Vec<_>>(),
            n.lance,
            n.heads
        );
        for (table, read, reads, columns) in &mut self.tables {
            let t = *table;
            let state = &self.lease.state;
            let files: Vec<_> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
            let recipes: Vec<_> = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
            let names: Option<Vec<String>> = columns.as_ref().map(|c| c.iter().cloned().collect());
            // An append's fragments are read while it commits: a part that read them waits for that
            // commit, and is dropped if it fails (`Notice::accepted`). Weighted readers wait for it.
            let at = ((*read > 0).then_some(*read), files.clone(), recipes.clone());
            for &(f, size) in
                n.accepted.iter().filter(|a| a.0 == t && *reads == Reads::Plain).flat_map(|a| &a.1)
            {
                let Some(names) = &names else { break };
                if let Ok(batch) =
                    fg_store::tables::accepted(&self.store, (t, f, size), at.clone(), names).await
                {
                    out.push(Event { table: t, msg: Msg::Rows { batch, file: f } });
                    self.early.insert(f);
                }
            }
            let Some(&(_, new)) = n.lance.iter().find(|l| l.0 == t && l.1 > *read) else { continue };
            let version = |lance| Version { table: t, lance, files: files.clone(), recipes: recipes.clone() };
            let diff = fg_store::tables::version_diff(&self.store, t, *read, new).await?;
            let file = diff.added.first().copied().or(diff.deleted.first().map(|d| d.0.file()));
            let named: Vec<&str> = columns.iter().flatten().map(String::as_str).collect();
            if *reads == Reads::Weighted {
                let delta = edits(&self.store, &version(*read), &version(new), &[], &named).await?;
                eprintln!(
                    "M4DBG delta {:?} file {file:?}",
                    delta.as_ref().map(|d| (
                        d.num_rows(),
                        d.schema()
                            .fields()
                            .iter()
                            .filter(|f| crate::stored::untyped(f.data_type()))
                            .map(|f| format!("{} {}", f.name(), f.data_type()))
                            .collect::<Vec<_>>()
                    ))
                );
                if let (Some(batch), Some(file)) = (delta, file) {
                    out.push(Event { table: t, msg: Msg::Rows { batch, file } });
                }
            } else if *reads == Reads::Deletes {
                let old = olds(&self.store, &version(*read), &diff.deleted, &[], &named).await?;
                if let (Some(file), Some(first)) = (file, old.first()) {
                    let batch = concat_batches(&first.schema(), &old)?;
                    out.push(Event { table: t, msg: Msg::Rows { batch, file } });
                }
            } else {
                let gone = diff.deleted.iter().map(|(_, p)| PosRange { lo: p.clone(), hi: p.successor() });
                let gone: Vec<PosRange> = gone.collect();
                if !gone.is_empty() {
                    out.push(Event { table: t, msg: Msg::Void(gone) });
                }
                for f in diff.added.into_iter().filter(|f| !self.early.remove(f)) {
                    for batch in version(new).fragment(&self.store, f, &named).await? {
                        out.push(Event { table: t, msg: Msg::Rows { batch, file: f } });
                    }
                }
            }
            *read = new;
            self.pins.insert(t, self.store.pin_manifests(&[(t, new)]));
        }
        Ok(out)
    }
}

/// How the drivers reading a followed input take its edits.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Reads {
    /// As voids of the deleted positions, then the added rows.
    Plain,
    /// As one weighted delta (views).
    Weighted,
    /// A view reading it over a column's edge: the deleted rows as −1 rows (the edge's voids carry
    /// none); the added rows come over the edge.
    Deletes,
}

/// A pass over one input from its start, for drivers that read it again (`iter()` per pass): its
/// committed rows at the lease version in `_pos` order, then `Mark::End`. Rows committed after the
/// lease version reach a pass through the live edge only, once. `region`: the lease's region applies.
pub(crate) struct Rescan {
    store: Store,
    lease: Arc<Lease>,
    input: super::Input,
    region: bool,
}

impl Rescan {
    pub(crate) fn new(store: Store, lease: Arc<Lease>, spec: &InputSpec, region: bool) -> Rescan {
        let columns = super::listed(spec);
        Rescan {
            store,
            lease,
            input: super::Input { table: spec.table, ordered: true, columns, skip: Default::default() },
            region,
        }
    }

    pub(crate) fn pass(&self) -> BoxStream<'static, Result<Msg>> {
        let rows = super::committed(self.store.clone(), &self.lease, &self.input, (self.region, false)).0;
        let rows = rows.map(|r| r.map(|(file, batch)| Msg::Rows { batch, file }));
        rows.chain(futures::stream::once(async { Ok(Msg::Mark(Mark::End)) })).boxed()
    }
}

/// A version of a stored table as a view reads it: its id, Lance version, and the catalog files
/// and recipes of its computed columns at that version.
#[derive(Clone)]
pub(crate) struct Version {
    pub table: TableId,
    pub lance: u64,
    pub files: Vec<File>,
    pub recipes: Vec<Recipe>,
}

impl Version {
    /// The visible rows of fragment `f`, columns `columns` (none: all; computed ones overlaid), and
    /// `_rowaddr`.
    async fn fragment(&self, store: &Store, f: FileId, columns: &[&str]) -> Result<Vec<RecordBatch>> {
        let named = (!columns.is_empty()).then(|| columns.iter().map(|c| c.to_string()).collect::<Vec<_>>());
        let (at, cells) = ((self.files.clone(), self.recipes.clone()), &Default::default());
        let rows =
            tables::fragment_rows(store, self.table, self.lance, f, at.0, (at.1, cells), named.as_deref());
        rows.await?.try_collect().await
    }
}

/// The edits of a table from `old` to `new`, columns `columns`, as one consolidated delta: rows
/// deleted or replaced at −1 with their old values, added rows at +1, and the rows of fragments
/// `cells` (whose computed columns changed) as −old/+new, so that only rows that changed remain.
/// Rows are read per touched fragment.
pub(crate) async fn edits(
    store: &Store,
    old: &Version,
    new: &Version,
    cells: &[FileId],
    columns: &[&str],
) -> Result<Option<RecordBatch>> {
    let diff = tables::version_diff(store, old.table, old.lance, new.lance).await?;
    let mut parts = olds(store, old, &diff.deleted, cells, columns).await?;
    for f in diff.added.iter().chain(cells.iter().filter(|f| !diff.added.contains(f))) {
        for b in new.fragment(store, *f, columns).await? {
            parts.push(weighted(
                &b.project(&(0..b.num_columns() - 1).collect::<Vec<_>>())?,
                &vec![1; b.num_rows()],
            )?);
        }
    }
    let Some(first) = parts.first() else { return Ok(None) };
    let delta = consolidate(&concat_batches(&first.schema(), &parts)?)?;
    Ok(Some(delta).filter(|d| d.num_rows() > 0))
}

/// The rows of `old` at the `deleted` addresses, and every row of its `cells` files, weighted −1.
async fn olds(
    store: &Store,
    old: &Version,
    deleted: &[(fg_model::ids::RowAddr, Pos)],
    cells: &[FileId],
    columns: &[&str],
) -> Result<Vec<RecordBatch>> {
    let gone: HashSet<u64> = deleted.iter().map(|d| u64::from(d.0)).collect();
    let mut from_old: Vec<FileId> = deleted.iter().map(|d| d.0.file()).chain(cells.iter().copied()).collect();
    from_old.sort();
    from_old.dedup();
    let mut parts = vec![];
    for f in &from_old {
        for b in old.fragment(store, *f, columns).await? {
            let addrs = b.column(b.num_columns() - 1).as_primitive::<UInt64Type>();
            let keep: BooleanArray = addrs
                .iter()
                .map(|a| Some(cells.contains(f) || gone.contains(&a.unwrap_or_default())))
                .collect();
            let b = filter_record_batch(&b, &keep)?;
            parts.push(weighted(
                &b.project(&(0..b.num_columns() - 1).collect::<Vec<_>>())?,
                &vec![-1; b.num_rows()],
            )?);
        }
    }
    Ok(parts)
}

#[allow(dead_code)] // N-cell's follow feed calls it (requests/N-cell.md)
/// A recompute's source: the stored rows of a table at a version (`scan_after`), then the rows a
/// live tail holds.
pub(crate) struct Stored {
    pub store: Store,
    pub version: Version,
    pub columns: Vec<String>,
    pub tail: Option<Box<dyn Source>>,
}

impl Source for Stored {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>> {
        Box::pin(async move {
            let columns: Vec<&str> = self.columns.iter().map(String::as_str).collect();
            let (v, t) = (&self.version, self.version.table);
            let stored = tables::scan_after(&self.store, t, v.lance, None, &columns).await?;
            Ok(match &self.tail {
                Some(tail) => stored.chain(tail.scan().await?).boxed(),
                None => stored,
            })
        })
    }
}
