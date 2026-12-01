//! How the feed reads past a plain scan: the `_pos`-ordered read of an input's committed
//! fragments, and the follow watch of the inputs a `follow=True` lease reads.
//!
//! Fragments mostly hold disjoint position ranges, but an update re-inserts a row at its old
//! position in a newer fragment, so the ordered read merges them by position: it holds one batch
//! per fragment and sends, sliced from the batch with the lowest next position, the run of rows
//! below every other fragment's next one.

use crate::engine::{Event, Lease};
use crate::join::{Version, edits};
use arrow_array::RecordBatch;
use fg_model::ids::{FileId, Pos, PosRange, TableId};
use fg_model::wire::Notice;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use futures::{StreamExt, future::try_join_all};
use std::collections::BTreeSet;
use tokio::sync::mpsc;

pub(crate) type Rows = BoxStream<'static, Result<(FileId, RecordBatch)>>;

/// The unsent rows of a fragment's current batch.
struct Head {
    file: FileId,
    batch: RecordBatch,
    pos: Vec<Pos>,
    at: usize,
}

impl Head {
    fn next(&self) -> &Pos {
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

/// Forwards the live events of `t` with only `columns`, dropping rows at or below `cursor`, up to
/// the producer's `Mark::End`; a `follow=True` lease then goes on with its watch's edits.
pub(crate) async fn follow(
    t: TableId,
    cursor: Option<Pos>,
    live: mpsc::Receiver<Msg>,
    tx: mpsc::Sender<Result<Event>>,
    columns: Option<BTreeSet<String>>,
    watch: Option<(Watch, mpsc::Receiver<Notice>)>,
) {
    let Some((mut watch, mut notices)) = watch else { return forward(t, cursor, live, tx, columns).await };
    let mut forwarding = std::pin::pin!(forward(t, cursor, live, tx.clone(), columns));
    let mut forwarded = false;
    loop {
        tokio::select! {
            () = &mut forwarding, if !forwarded => forwarded = true,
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

/// The live edge alone: its events up to the producer's `Mark::End`.
async fn forward(
    t: TableId,
    cursor: Option<Pos>,
    mut live: mpsc::Receiver<Msg>,
    tx: mpsc::Sender<Result<Event>>,
    columns: Option<BTreeSet<String>>,
) {
    let project = |b: RecordBatch| super::project(b, &columns);
    while let Some(msg) = live.recv().await {
        let msg = match (msg, &cursor) {
            (Msg::Rows { batch, file }, None) => project(batch).map(|batch| Msg::Rows { batch, file }),
            (Msg::Rows { batch, file }, Some(c)) => match super::above(&batch, c).and_then(project) {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => Ok(Msg::Rows { batch, file }),
                Err(e) => Err(e),
            },
            (msg, _) => Ok(msg),
        };
        let end = matches!(msg, Ok(Msg::Mark(Mark::End)));
        if tx.send(msg.map(|msg| Event { table: t, msg })).await.is_err() || end {
            return;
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
    /// Each watched input: its table, the Lance version read, whether its readers take weighted
    /// deltas, and its columns (`None`: all).
    tables: Vec<(TableId, u64, bool, Option<BTreeSet<String>>)>,
}

impl Watch {
    pub(crate) fn new(
        store: Store,
        lease: &Lease,
        inputs: Vec<(TableId, bool, Option<BTreeSet<String>>)>,
    ) -> Watch {
        // A table with no Lance version in the lease had no rows yet: every commit is new.
        let read = |t: TableId| lease.lance.iter().find(|l| l.0 == t).map_or(0, |l| l.1);
        let tables = inputs.into_iter().map(|(t, w, c)| (t, read(t), w, c)).collect();
        Watch { store, lease: lease.clone(), tables }
    }

    /// The watched inputs.
    pub(crate) fn tables(&self) -> Vec<TableId> {
        self.tables.iter().map(|w| w.0).collect()
    }

    /// The events of the commits `n` names, per watched input.
    pub(crate) async fn edits(&mut self, n: &Notice) -> Result<Vec<Event>> {
        let mut out = vec![];
        eprintln!(
            "DBGW notice {:?} tables {:?}",
            n.lance,
            self.tables.iter().map(|t| (t.0, t.1, t.2)).collect::<Vec<_>>()
        );
        for (table, read, weighted, columns) in &mut self.tables {
            let t = *table;
            let Some(&(_, new)) = n.lance.iter().find(|l| l.0 == t && l.1 > *read) else { continue };
            let state = &self.lease.state;
            let files: Vec<_> = state.files.iter().filter(|f| f.table_id == t).cloned().collect();
            let recipes: Vec<_> = state.recipes.iter().filter(|r| r.table_id == t).cloned().collect();
            let version = |lance| Version { table: t, lance, files: files.clone(), recipes: recipes.clone() };
            let diff = fg_store::tables::version_diff(&self.store, t, *read, new).await?;
            let file = diff.added.first().copied().or(diff.deleted.first().map(|d| d.0.file()));
            eprintln!("DBGW diff {:?} {:?}", diff.deleted, diff.added);
            if *weighted {
                let named: Vec<&str> = columns.iter().flatten().map(String::as_str).collect();
                let delta = edits(&self.store, &version(*read), &version(new), &[], &named).await?;
                eprintln!("DBGW delta {delta:?}");
                if let (Some(batch), Some(file)) = (delta, file) {
                    out.push(Event { table: t, msg: Msg::Rows { batch, file } });
                }
            } else {
                let gone = diff.deleted.iter().map(|(_, p)| PosRange { lo: p.clone(), hi: p.successor() });
                let gone: Vec<PosRange> = gone.collect();
                if !gone.is_empty() {
                    out.push(Event { table: t, msg: Msg::Void(gone) });
                }
                let names: Option<Vec<String>> = columns.as_ref().map(|c| c.iter().cloned().collect());
                for f in diff.added {
                    let keeps = Default::default();
                    let rows = fg_store::tables::fragment_rows(
                        &self.store,
                        t,
                        new,
                        f,
                        files.clone(),
                        (recipes.clone(), &keeps),
                        names.as_deref(),
                    );
                    for batch in rows.await?.try_collect::<Vec<_>>().await? {
                        out.push(Event { table: t, msg: Msg::Rows { batch, file: f } });
                    }
                }
            }
            *read = new;
        }
        Ok(out)
    }
}
