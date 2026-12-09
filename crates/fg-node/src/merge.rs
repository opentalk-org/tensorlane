//! `_pos`-ordered fragment merge and `follow=True` watch.

use super::live::{Edge, forward};
use crate::engine::{Event, InputSpec, Lease};
use crate::storage as tables;
use crate::zset::{Source, consolidate, weighted};
use arrow_array::{BooleanArray, RecordBatch, cast::AsArray, types::UInt64Type};
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::record::{File, Recipe};
use fg_model::wire::{Mark, Msg, Notice};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, future::try_join_all, stream::BoxStream};
use lance::deps::datafusion::arrow::compute::{concat_batches, filter_record_batch};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) type Rows = BoxStream<'static, Result<(FileId, RecordBatch)>>;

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

pub(crate) fn in_pos_order(fragments: &[(FileId, Option<(Pos, Pos)>)]) -> (Vec<FileId>, bool) {
    let mut f = fragments.to_vec();
    f.sort_by(|a, b| a.1.as_ref().map(|s| &s.0).cmp(&b.1.as_ref().map(|s| &s.0)));
    let spans: Option<Vec<&(Pos, Pos)>> = f.iter().map(|f| f.1.as_ref()).collect();
    let disjoint = spans.is_some_and(|s| s.windows(2).all(|w| w[0].1 < w[1].0));
    (f.into_iter().map(|f| f.0).collect(), disjoint)
}

pub(crate) fn gated(
    fragments: Vec<FileId>,
    files: &[File],
    (gate, ordered): (bool, bool),
) -> (Vec<FileId>, bool) {
    let spans: std::collections::HashMap<FileId, &str> =
        files.iter().map(|f| (f.id, f.span.as_str())).collect();
    let span = |f: FileId| spans.get(&f).and_then(|s| serde_json::from_str(s).ok());
    let (fragments, disjoint) =
        in_pos_order(&fragments.into_iter().map(|f| (f, span(f))).collect::<Vec<_>>());
    (fragments, gate && (disjoint || !ordered))
}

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
        let n = h.pos[h.at..].iter().take_while(|p| bound.as_ref().is_none_or(|b| *p < b)).count().max(1);
        let out = (h.file, h.batch.slice(h.at, n));
        h.at += n;
        if h.at == h.pos.len() {
            heads[i] = head(&mut rows[i]).await?;
        }
        Ok::<_, Error>(Some((out, (rows, Some(heads)))))
    };
    futures::stream::try_unfold(state, step).boxed()
}

pub(crate) async fn follow(
    edges: Vec<(TableId, Option<Pos>, Edge)>,
    tx: mpsc::Sender<Result<Event>>,
    watch: Option<(Watch, mpsc::Receiver<Notice>)>,
) {
    let deletes = |t: TableId| {
        watch.as_ref().is_some_and(|w| w.0.tables.iter().any(|w| (w.0, w.2) == (t, Reads::Deletes)))
    };
    let all = futures::future::join_all(
        edges.into_iter().map(|(t, c, e)| forward(t, c, e, tx.clone(), deletes(t))),
    );
    let Some((mut watch, mut notices)) = watch else { return drop(all.await) };
    let forwarding = async { (all.await, std::future::pending::<()>().await) };
    let watching = async {
        while let Some(notice) = notices.recv().await {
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
    };
    tokio::select! { _ = forwarding => {}, () = watching => {} }
}

pub(crate) type Watched = Arc<std::sync::Mutex<BTreeMap<TableId, u64>>>;

pub(crate) struct Watch {
    store: Store,
    lease: Lease,
    tables: Vec<(TableId, u64, Reads, Option<BTreeSet<String>>)>,
    early: BTreeSet<FileId>,
    watched: Watched,
}

impl Watch {
    pub(crate) fn new(
        store: Store,
        lease: &Lease,
        inputs: Vec<(TableId, Reads, Option<BTreeSet<String>>)>,
    ) -> Watch {
        let read = |t: TableId| lease.lance.iter().find(|l| l.0 == t).map_or(0, |l| l.1);
        let tables: Vec<_> = inputs.into_iter().map(|(t, w, c)| (t, read(t), w, c)).collect();
        Watch { store, lease: lease.clone(), tables, early: BTreeSet::new(), watched: Default::default() }
    }

    pub(crate) fn watched(mut self, watched: Watched) -> Watch {
        (self.watched = watched, self).1
    }

    pub(crate) fn tables(&self) -> Vec<TableId> {
        self.tables.iter().map(|w| w.0).collect()
    }

    pub(crate) async fn edits(&mut self, n: &Notice) -> Result<Vec<Event>> {
        {
            let mut w = self.watched.lock().unwrap();
            for &(t, v) in &n.lance {
                w.entry(t).and_modify(|cur| *cur = (*cur).max(v)).or_insert(v);
            }
        }
        let mut out = vec![];
        for (table, read, reads, columns) in &mut self.tables {
            let (t, state) = (*table, &self.lease.state);
            let files: Vec<_> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
            let recipes: Vec<_> = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
            let names: Option<Vec<String>> = columns.as_ref().map(|c| c.iter().cloned().collect());
            let at = ((*read > 0).then_some(*read), files.clone(), recipes.clone());
            for &(f, size) in
                n.accepted.iter().filter(|a| a.0 == t && *reads == Reads::Plain).flat_map(|a| &a.1)
            {
                let Some(names) = &names else { break };
                if let Ok(batch) = tables::accepted(&self.store, (t, f, size), at.clone(), names).await {
                    out.push(Event { table: t, msg: Msg::Rows { batch, file: f } });
                    self.early.insert(f);
                }
            }
            let Some(&(_, new)) = n.lance.iter().find(|l| l.0 == t && l.1 > *read) else { continue };
            let version = |lance| Version { table: t, lance, files: files.clone(), recipes: recipes.clone() };
            let diff = tables::version_diff(&self.store, t, *read, new).await?;
            let file = diff.added.first().copied().or(diff.deleted.first().map(|d| d.0.file()));
            let named: Vec<&str> = columns.iter().flatten().map(String::as_str).collect();
            if *reads == Reads::Weighted {
                if let (Some(batch), Some(file)) =
                    (edits(&self.store, &version(*read), &version(new), &[], &named).await?, file)
                {
                    out.push(Event { table: t, msg: Msg::Rows { batch, file } });
                }
            } else if *reads == Reads::Deletes {
                let old = olds(&self.store, &version(*read), &diff.deleted, &[], &named).await?;
                if let (Some(file), Some(first)) = (file, old.first()) {
                    out.push(Event {
                        table: t,
                        msg: Msg::Rows { batch: concat_batches(&first.schema(), &old)?, file },
                    });
                }
            } else {
                self.watched.lock().unwrap().insert(t, new);
                let gone: Vec<_> =
                    diff.deleted.iter().map(|(_, p)| PosRange { lo: p.clone(), hi: p.successor() }).collect();
                let mut hi = gone.iter().filter_map(|r| r.hi.clone().or_else(|| r.lo.successor())).max();
                let voided = !gone.is_empty();
                if voided {
                    out.push(Event { table: t, msg: Msg::Void(gone) });
                }
                for f in diff.added.into_iter().filter(|f| !self.early.remove(f)) {
                    for batch in version(new).fragment(&self.store, f, &named).await? {
                        if voided {
                            super::high(&batch, &mut hi)?;
                        }
                        out.push(Event { table: t, msg: Msg::Rows { batch, file: f } });
                    }
                }
                if let Some(hi) = hi.filter(|_| voided) {
                    out.push(Event { table: t, msg: Msg::Mark(Mark::Advanced(hi)) });
                }
            }
            *read = new;
        }
        Ok(out)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Reads {
    Plain,
    Weighted,
    Deletes,
}

pub(crate) struct Rescan {
    store: Store,
    lease: Arc<Lease>,
    input: super::Input,
    region: bool,
}

impl Rescan {
    pub(crate) fn new(store: Store, lease: Arc<Lease>, spec: &InputSpec, region: bool) -> Rescan {
        let input = super::Input {
            table: spec.table,
            ordered: true,
            columns: super::listed(spec),
            skip: Default::default(),
            cursor: None,
            voids: vec![],
        };
        Rescan { store, lease, input, region }
    }

    pub(crate) fn pass(&self) -> BoxStream<'static, Result<Msg>> {
        let rows = super::committed(self.store.clone(), &self.lease, &self.input, (self.region, false)).0;
        let rows = rows.map(|r| r.map(|(file, batch)| Msg::Rows { batch, file }));
        rows.chain(futures::stream::once(async { Ok(Msg::Mark(Mark::End)) })).boxed()
    }
}

#[derive(Clone)]
pub(crate) struct Version {
    pub table: TableId,
    pub lance: u64,
    pub files: Vec<File>,
    pub recipes: Vec<Recipe>,
}

impl Version {
    async fn fragment(&self, store: &Store, f: FileId, columns: &[&str]) -> Result<Vec<RecordBatch>> {
        let named = (!columns.is_empty()).then(|| columns.iter().map(|c| c.to_string()).collect::<Vec<_>>());
        let (at, cells) = ((self.files.clone(), self.recipes.clone()), &Default::default());
        tables::fragment_rows(store, self.table, self.lance, f, at.0, (at.1, cells), named.as_deref())
            .await?
            .try_collect()
            .await
    }
}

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
pub(crate) struct Stored {
    pub store: Store,
    pub version: Version,
    pub columns: Vec<String>,
    pub tail: Option<Box<dyn Source>>,
}

impl Source for Stored {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>> {
        Box::pin(async move {
            let cols: Vec<&str> = self.columns.iter().map(String::as_str).collect();
            let stored =
                tables::scan_after(&self.store, self.version.table, self.version.lance, None, &cols).await?;
            Ok(match &self.tail {
                Some(tail) => stored.chain(tail.scan().await?).boxed(),
                None => stored,
            })
        })
    }
}

pub(crate) async fn replace_emitted(
    (store, tid, head_lance, files): (&Store, TableId, u64, &[fg_model::record::File]),
    by_file: &std::collections::BTreeMap<fg_model::ids::FileId, Vec<u32>>,
    keeps: &std::collections::BTreeMap<fg_model::ids::Key, Vec<fg_model::ids::Key>>,
    b: RecordBatch,
    sink: &mut crate::engine::Sink,
) -> Result<RecordBatch> {
    use arrow_array::{Array, cast::AsArray};
    for (&fid, offs) in by_file {
        sink.void(fid, offs.clone());
    }
    let Ok(pos_idx) = b.schema().index_of("_pos") else { return Ok(b) };
    let Some(ids) = b.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()) else { return Ok(b) };
    let rdr =
        crate::scan::FragmentReader::open(store, tid, head_lance, files.to_vec(), (vec![], keeps)).await?;
    let cols: std::collections::BTreeSet<String> = ["_id".into(), "_pos".into()].into();
    let mut old_pos: std::collections::HashMap<String, Pos> = Default::default();
    for (&fid, offs) in by_file {
        let mut o = offs.clone();
        o.sort_unstable();
        o.dedup();
        for ob in rdr.take_fragment(fid, &o, Some(&cols)).await? {
            let ps = crate::chain::positions(&ob)?;
            if let Some(oids) = ob.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()) {
                for (i, p) in ps.into_iter().enumerate() {
                    if !oids.is_null(i) {
                        old_pos.insert(oids.value(i).to_owned(), p);
                    }
                }
            }
        }
    }
    if old_pos.is_empty() {
        return Ok(b);
    }
    let mut ps = crate::chain::positions(&b)?;
    for (i, p) in ps.iter_mut().enumerate() {
        if !ids.is_null(i)
            && let Some(op) = old_pos.get(ids.value(i))
        {
            *p = op.clone();
        }
    }
    let mut cs = b.columns().to_vec();
    cs[pos_idx] = std::sync::Arc::new(Pos::to_arrow(&ps));
    Ok(RecordBatch::try_new(b.schema(), cs)?)
}

#[cfg(test)]
#[path = "tests/merge.rs"]
mod tests;
