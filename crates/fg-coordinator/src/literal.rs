//! Literal sync (R1-6): a define's literal arrives as frames (`frames`), each under the request
//! cap, compared with the table read in `_pos` order a batch at a time; nothing holds it whole.
//!
//! - Frames equal to the stored rows are dropped. From the first row that differs, each frame
//!   is written as a fragment of the new version as it arrives, under one fresh block.
//! - The old rows those frames cover are held, so a re-insert carries their cells; the old rows
//!   past the literal's end are only addresses, to delete. A literal row whose old row comes
//!   later in the table (a reorder) is written without its cells, which the cache serves again.
//! - One version at the end; none for an unchanged literal.

use crate::Shared;
use crate::edits::{Ctx, addrs, commit, drop_column, ordered};
use crate::rows::*;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::{Field, Schema};
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, RowAddr, TableId};
use fg_model::record::TableKind;
use fg_model::rpc::TableOptions;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::keymap;
use fg_store::tables::{self, Carry, Change, FileRef, Reinsert};
use futures::stream::{BoxStream, FuturesOrdered};
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

/// The most request rows one rpc may send, in Arrow bytes, blobs aside; larger edits append
/// through a write grant, whose rows never pass through the coordinator. A define's literal
/// streams, so the cap is per frame there (`literal`).
pub(crate) const REQUEST_BYTES: usize = 64 << 20;

pub(crate) type Frames<'a> = BoxStream<'a, Result<RecordBatch>>;

/// A frame's rows in Arrow bytes, as sliced; blobs (bound for packs) count none.
pub(crate) fn bytes(b: &RecordBatch) -> usize {
    let slice = |c: &arrow_array::ArrayRef| c.to_data().get_slice_memory_size().unwrap_or(usize::MAX);
    let blob = b.schema().metadata().contains_key(fg_model::rpc::BLOBS);
    if blob { 0 } else { b.columns().iter().map(slice).fold(0, usize::saturating_add) }
}

/// A request's rows as they arrive, each frame within `REQUEST_BYTES`.
pub(crate) fn frames(stream: &fg_link::Stream) -> Frames<'_> {
    let over = || Error::Invalid(format!("a frame of rows over {} MiB", REQUEST_BYTES >> 20));
    Box::pin(futures::stream::unfold(Some(stream), move |stream| async move {
        let frame = match stream?.recv().await {
            Ok(Some(Msg::Batch(b))) if bytes(&b) > REQUEST_BYTES => Err(over()),
            Ok(Some(Msg::Batch(b))) => return Some((Ok(b), stream)),
            Ok(Some(Msg::Mark(Mark::End)) | None) => return None,
            Ok(Some(_)) => Err(Error::Invalid("request rows are Batch messages".into())),
            Err(e) => Err(e),
        };
        Some((frame, None))
    }))
}

/// Fragment writes in flight at once.
const WRITES: usize = 4;

/// Defines `table` as the literal `frames`, or syncs it to them, after storing the blobs its
/// `Path` values name (the `rpc::BLOBS` frames, sent first). The first frame is checked before
/// anything is written: one that raises leaves no table.
pub(crate) async fn define(
    s: &Arc<Shared>,
    table: &str,
    options: &TableOptions,
    frames: Frames<'_>,
) -> Result<()> {
    let mut rows = Box::pin(frames.try_filter_map(|b| async move {
        if b.schema().metadata().contains_key(fg_model::rpc::BLOBS) {
            return s.put_blobs(&[b]).await.map(|()| None);
        }
        if b.num_columns() == 0 {
            return Ok(Some(b)); // an empty literal: no columns, no rows
        }
        unreserved_records(&b)?;
        Ok(Some(keyed(&s.located(b).await?)?))
    }));
    let first = rows.try_next().await?.ok_or_else(|| Error::Invalid("the request has no rows".into()))?;
    if first.num_rows() > 0 {
        positioned(&first, 0, 0)?;
    }
    s.place(table, options.store.as_deref()).await?;
    s.table_options(table, options, std::slice::from_ref(&first)).await?;
    let t = s.catalog.table(table, TableKind::Editable).await?;
    let _lock = s.locks.lock([t]).await;
    let cx = Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    if sync(&cx, table, Box::pin(futures::stream::once(async { Ok(first) }).chain(rows))).await? {
        s.edited(t).await;
        let s = s.clone(); // off the reply's path: an edit never waits on scheduling
        tokio::spawn(async move { s.maintain([t].into()).await });
    }
    Ok(())
}

/// Syncs editable `table` to the literal `rows` (keyed), in one version; `false` when unchanged.
pub(crate) async fn sync(cx: &Ctx<'_>, table: &str, mut rows: Frames<'_>) -> Result<bool> {
    let t = cx.catalog.table(table, TableKind::Editable).await?;
    let Some(first) = rows.try_next().await? else { return Ok(false) };
    if first.num_rows() > 0 {
        let stored = fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?;
        let gone = |f: &&Arc<Field>| user(f.name()) && first.column_by_name(f.name()).is_none();
        let fields = stored.iter().flat_map(|s| s.fields().iter());
        let gone: Vec<String> = fields.filter(gone).map(|f| f.name().clone()).collect();
        for column in &gone {
            drop_column(cx, table, column).await?; // the table follows the literal's columns
        }
    }
    let old = Box::pin(ordered(cx, t)).await?;
    let fresh = old.is_none();
    let recipes = if fresh { vec![] } else { cx.catalog.recipes(t).await? };
    let (mut sync, mut block, mut seen) = (Sync::new(old), None, Seen::default());
    let (mut writes, mut files) = (FuturesOrdered::new(), vec![]);
    let mut frame = Some(first);
    while let Some(c) = frame {
        let c = if c.num_rows() > 0 { crate::validate::typed(cx, (t, table), &keyed(&c)?).await? } else { c };
        if let Some((tail, from)) = sync.frame(&c).await?.filter(|(tail, _)| tail.num_rows() > 0) {
            let b = match block {
                Some(b) => b,
                None => *block.insert(cx.blocks.block(t).await?),
            };
            let schema = fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?;
            let rows = conform(stamped(positioned(&tail, b, from)?, b, from)?, schema)?;
            let carry = sync.carry(&tail, recipes.iter().map(|r| (r.column_name.as_str(), &r.args.0[..])))?;
            let keys = tables::id_keys(tail.column_by_name("_id").expect("keyed"))?;
            seen.check(cx, t, (&sync.at, &sync.first_held), &tail, &keys).await?;
            seen.writing.push_back(keys);
            let ids = cx.blocks.files(1 + recipes.len() as u64).await?;
            let (store, catalog) = (cx.store, cx.catalog);
            let edit = Reinsert { table: t, delete: vec![], rows, carry, ids, index: vec![] };
            writes.push_back(fg_store::compact::reinsert_files(store, catalog, edit));
            while writes.len() >= WRITES {
                files.extend(seen.written(writes.next().await.expect("a write in flight")?));
            }
        }
        frame = rows.try_next().await?;
    }
    while let Some(written) = writes.next().await {
        files.extend(seen.written(written?));
    }
    let Some(deletes) = sync.finish().await? else { return Ok(false) };
    if files.is_empty() && deletes.is_empty() {
        return Ok(false); // an empty literal of a new table
    }
    commit(cx, Change { table: t, files, deletes, job: None }).await?;
    Ok(true)
}

/// Checks that the literal repeats no `_id` past its first difference without holding its ids:
/// against the key-map runs of the fragments this define wrote, the frames still being written
/// (at most `WRITES`), and the table's rows before the first difference (those it keeps).
#[derive(Default)]
struct Seen {
    runs: Vec<keymap::Run>,
    writing: VecDeque<Vec<Key>>,
}

impl Seen {
    async fn check(
        &self,
        cx: &Ctx<'_>,
        t: TableId,
        (at, first_held): (&Held, &Option<Pos>),
        tail: &RecordBatch,
        keys: &[Key],
    ) -> Result<()> {
        let (ids, repeated) =
            (ids(tail)?, |id: &str| Error::Invalid(format!("the literal repeats the id {id:?}")));
        let written = keymap::lookup::<Row>(cx.store, &self.runs, keys).await?;
        let writing = |k: &Key| self.writing.iter().any(|w| w.contains(k));
        if let Some(i) = (0..keys.len()).find(|&i| written[i].is_some() || writing(&keys[i])) {
            return Err(repeated(ids[i]));
        }
        let unknown: Vec<&str> = ids.into_iter().filter(|id| !at.contains_key(*id)).collect();
        if unknown.is_empty() {
            return Ok(());
        }
        let Some(rows) = tables::by_id(cx.store, cx.catalog, t, &unknown).await?.filter(|r| r.num_rows() > 0)
        else {
            return Ok(());
        };
        let before = |p: &Pos| first_held.as_ref().is_none_or(|f| p < f);
        match positions(&rows)?.iter().position(before) {
            Some(i) => Err(repeated(crate::rows::ids(&rows)?[i])),
            None => Ok(()),
        }
    }

    /// A frame's files written: its fragment's key-map run now answers for its ids.
    fn written(&mut self, files: Vec<FileRef>) -> Vec<FileRef> {
        self.writing.pop_front();
        self.runs.extend(files.first().map(keymap::Run::from));
        files
    }
}

/// The `_pos` of each of `rows`.
fn positions(rows: &RecordBatch) -> Result<Vec<Pos>> {
    let pos = rows.column_by_name("_pos").and_then(|p| p.as_list_opt::<i32>());
    Pos::from_arrow(pos.ok_or_else(|| Error::Corrupt("rows without _pos".into()))?)
}

/// The table's rows not yet compared, in `_pos` order, with their addresses.
pub(crate) struct Old {
    rows: Option<BoxStream<'static, Result<RecordBatch>>>,
    next: Option<RecordBatch>,
}

impl Old {
    /// Up to `n` next rows, as one batch.
    async fn take(&mut self, n: usize) -> Result<RecordBatch> {
        let (mut out, mut left) = (vec![], n);
        while left > 0 {
            let b = match (self.next.take(), &mut self.rows) {
                (Some(b), _) => b,
                (None, Some(rows)) => match rows.try_next().await? {
                    Some(b) => b,
                    None => break,
                },
                (None, None) => break,
            };
            let k = left.min(b.num_rows());
            if k < b.num_rows() {
                self.next = Some(b.slice(k, b.num_rows() - k));
            }
            out.push(b.slice(0, k));
            left -= k;
        }
        match out.first() {
            Some(b) => Ok(concat_batches(&b.schema(), &out)?),
            None => Ok(RecordBatch::new_empty(Arc::new(Schema::empty()))),
        }
    }

    /// The addresses of the rows left, a batch at a time.
    async fn rest(&mut self) -> Result<Vec<RowAddr>> {
        let mut out = self.next.take().map(|b| addrs(&b)).unwrap_or_default();
        while let Some(rows) = &mut self.rows
            && let Some(b) = rows.try_next().await?
        {
            out.extend(addrs(&b));
        }
        Ok(out)
    }
}

/// Where each held old row is, by `_id`: its batch, row and address.
type Held = HashMap<String, (usize, usize, RowAddr)>;

/// Literal sync's state between frames.
pub(crate) struct Sync {
    old: Old,
    /// Literal rows compared so far, and the first that differs.
    seen: usize,
    k: Option<usize>,
    /// The old rows the literal covers from `k`, and where each `_id` among them is.
    held: Vec<RecordBatch>,
    at: Held,
    /// The `_pos` of the first old row from `k`; `None` when the table ended before it.
    first_held: Option<Pos>,
}

impl Sync {
    pub(crate) fn new(rows: Option<BoxStream<'static, Result<RecordBatch>>>) -> Sync {
        let (held, at, first_held) = Default::default();
        Sync { old: Old { rows, next: None }, seen: 0, k: None, held, at, first_held }
    }

    /// The rows of literal frame `c` the new version writes, with the first one's index from
    /// `k`; `None` while the literal equals the table.
    pub(crate) async fn frame(&mut self, c: &RecordBatch) -> Result<Option<(RecordBatch, i64)>> {
        let (len, old) = (c.num_rows(), self.old.take(c.num_rows()).await?);
        if len == 0 {
            return Ok(None);
        }
        let from = match self.k {
            Some(_) => 0,
            None => match first_difference(&old, c) {
                None => {
                    self.seen += len;
                    return Ok(None);
                }
                Some(d) => *self.k.insert(self.seen + d) - self.seen,
            },
        };
        let held = old.slice(from.min(old.num_rows()), old.num_rows().saturating_sub(from));
        if self.held.is_empty() && held.num_rows() > 0 {
            self.first_held = positions(&held)?.into_iter().next();
        }
        for (i, (id, a)) in ids(&held)?.into_iter().zip(addrs(&held)).enumerate() {
            self.at.insert(id.to_owned(), (self.held.len(), i, a));
        }
        self.held.push(held);
        let first = (self.seen + from - self.k.expect("set above")) as i64;
        self.seen += len;
        Ok(Some((c.slice(from, len - from), first)))
    }

    /// The cells `new` carries from the held old rows of its `_id`s: those of `recipes` (column,
    /// argument columns) reading no column that changed.
    pub(crate) fn carry<'r>(
        &self,
        new: &RecordBatch,
        recipes: impl Iterator<Item = (&'r str, &'r [String])> + Clone,
    ) -> Result<Vec<Carry>> {
        let mut out = vec![];
        for (j, id) in ids(new)?.into_iter().enumerate() {
            let Some(&(b, i, from)) = self.at.get(id) else { continue };
            for column in carried(recipes.clone(), &changed(&self.held[b], i, new, j)) {
                out.push(Carry { from, to: j as u32, column: column.into() });
            }
        }
        Ok(out)
    }

    /// The addresses the new version deletes: the held old rows and those past the literal's
    /// end; `None` when the literal equals the table.
    pub(crate) async fn finish(&mut self) -> Result<Option<Vec<RowAddr>>> {
        let beyond = self.old.rest().await?;
        if self.k.is_none() && beyond.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.held.iter().flat_map(addrs).chain(beyond).collect()))
    }
}

#[cfg(test)]
#[path = "tests/literal.rs"]
mod tests;
