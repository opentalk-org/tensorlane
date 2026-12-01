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
use crate::edits::{Ctx, Held, addrs, commit, drop_column, hold, ordered};
use crate::rows::*;
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use fg_model::formats::Row;
use fg_model::ids::{Key, Pos, RowAddr, TableId};
use fg_model::record::TableKind;
use fg_model::rpc::TableOptions;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::keymap;
use fg_store::tables::{self, Change, FileRef};
use fg_store::{catalog::Catalog, objstore::Store};
use futures::stream::{BoxStream, FuturesOrdered};
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::deps::datafusion::{arrow::util::display::array_value_to_string, common::TableReference as Named};
use std::collections::VecDeque;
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
    let mut rows = request_rows(s, frames).map(|b| keyed(&b?));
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
        // A column the literal lacks goes; so does one whose type the literal's neither fits nor
        // widens: the literal brings it back retyped.
        let retyped = |f: &Field, c: &arrow_array::ArrayRef| {
            let (have, t) = (f.data_type(), c.data_type());
            let join = fg_store::schema::widen(f.name(), have, t).ok();
            !have.is_null() && join.as_ref() != Some(have) && join.as_ref() != Some(t)
        };
        let gone =
            |f: &&Arc<Field>| user(f.name()) && first.column_by_name(f.name()).is_none_or(|c| retyped(f, c));
        let fields = stored.iter().flat_map(|s| s.fields().iter());
        let gone: Vec<String> = fields.filter(gone).map(|f| f.name().clone()).collect();
        for column in &gone {
            drop_column(cx, table, column).await?; // the table follows the literal's columns
        }
    }
    let old = Box::pin(ordered(cx, t)).await?;
    let recipes = if old.is_none() { vec![] } else { cx.catalog.recipes(t).await? };
    let (mut sync, mut block, mut seen) = (Sync::new(old), None, Seen::default());
    let (mut writes, mut files) = (FuturesOrdered::new(), vec![]);
    let mut frame = Some(first);
    while let Some(c) = frame {
        let c = if c.num_rows() > 0 { typed(cx, (t, table), &keyed(&c)?).await? } else { c };
        if let Some((tail, from)) = sync.frame(&c).await?.filter(|(tail, _)| tail.num_rows() > 0) {
            let b = match block {
                Some(b) => b,
                None => *block.insert(cx.blocks.block(t).await?),
            };
            let rows = positioned(&tail, b, from)?;
            let edit =
                crate::edits::reinsert(cx, t, (&rows, b, from), (&sync.held, &sync.at), &recipes).await?;
            let keys = tables::id_keys(tail.column_by_name("_id").expect("keyed"))?;
            seen.check(cx, t, (&sync.at, &sync.first_held), &tail, &keys).await?;
            seen.writing.push_back(keys);
            writes.push_back(fg_store::compact::reinsert_files(cx.store, cx.catalog, edit));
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
        let rows = crate::edits::read(cx, t, &unknown).await?;
        if rows.num_rows() == 0 {
            return Ok(());
        }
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
        hold(&mut self.at, self.held.len(), &held)?;
        self.held.push(held);
        let first = (self.seen + from - self.k.expect("set above")) as i64;
        self.seen += len;
        Ok(Some((c.slice(from, len - from), first)))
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

/// `rows` with each column the table stores cast to its stored type (none before its first rows). A column whose type does
/// not widen to it (the rule job outputs follow), or widens past it (a fragment column keeps its
/// type), fails naming the column. An all-null stored column takes the rows' type first (`retype_nulls`).
pub(crate) async fn typed(
    cx: &crate::edits::Ctx<'_>,
    (t, table): (TableId, &str),
    rows: &RecordBatch,
) -> Result<RecordBatch> {
    let (store, catalog) = (cx.store, cx.catalog);
    if catalog.head(t).await?.is_none() {
        return Ok(rows.clone());
    }
    let schema = async || {
        let ctx = fg_store::sql::context(store, catalog).await?;
        let named = if table.starts_with("fg.") { Named::from(table) } else { Named::bare(table) }; // as written
        let provider =
            ctx.table_provider(named).await.map_err(|e| Error::Failed(format!("table {table}: {e}")));
        Ok::<_, Error>(provider?.schema())
    };
    let mut stored = schema().await?;
    if retype_nulls(store, catalog, t, &stored, &rows.schema()).await? | widen(cx, t, &stored, rows).await? {
        stored = schema().await?;
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let (n, t, name) = (f.name(), f.data_type(), fg_store::schema::type_name);
        let have = match stored.field_with_name(n) {
            Ok(have) if name(have.data_type()) != name(t) => have.data_type(),
            _ => {
                fields.push(f.clone());
                columns.push(c.clone());
                continue;
            }
        };
        if fg_store::schema::widen(n, have, t).ok().as_ref() != Some(have) {
            let value = (0..c.len()).find(|i| c.is_valid(*i)).map(|i| array_value_to_string(c, i));
            let (have, t) = (have.to_string().to_lowercase(), t.to_string().to_lowercase());
            let value = value.transpose()?.unwrap_or_default();
            return Err(Error::Invalid(format!("column {n} holds {have}; {t} value {value:?} does not fit")));
        }
        columns.push(fg_store::schema::cast(n, c, have)?);
        fields.push(std::sync::Arc::new(f.as_ref().clone().with_data_type(have.clone())));
    }
    let schema = Schema::new_with_metadata(fields, rows.schema().metadata().clone());
    Ok(RecordBatch::try_new(std::sync::Arc::new(schema), columns)?)
}

/// Gives each all-null stored column that `rows` bring values for their type (with its metadata, such
/// as a codec tag), as one Edit version; whether it did.
async fn retype_nulls(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    stored: &Schema,
    rows: &Schema,
) -> Result<bool> {
    use arrow_schema::DataType::Null;
    let null = |n: &str| stored.field_with_name(n).is_ok_and(|h| h.data_type() == &Null);
    let new: Vec<_> = rows.fields().iter().filter(|f| f.data_type() != &Null && null(f.name())).collect();
    let retype = async |mut lance| {
        for f in &new {
            lance = tables::retype(store, t, lance, f.name(), f).await?;
        }
        Ok(lance)
    };
    Ok(!new.is_empty() && crate::edits::schema_edit(catalog, t, retype).await?)
}

/// Widens each stored column that `rows` bring a wider type for (an int column given a float), one
/// version each; whether it did.
async fn widen(cx: &crate::edits::Ctx<'_>, t: TableId, stored: &Schema, rows: &RecordBatch) -> Result<bool> {
    let mut done = false;
    for f in rows.schema().fields() {
        let Ok(have) = stored.field_with_name(f.name()) else { continue };
        if widens(f.name(), have.data_type(), f.data_type()) {
            rewrite(cx, t, &tables::Reshape::Cast(f.name(), f.data_type())).await?;
            done = true;
        }
    }
    Ok(done)
}

/// Whether stored type `have` of column `name` strictly widens to `to` (an int given a float).
pub(crate) fn widens(name: &str, have: &arrow_schema::DataType, to: &arrow_schema::DataType) -> bool {
    ![&arrow_schema::DataType::Null, to].contains(&have)
        && fg_store::schema::widen(name, have, to).ok().as_ref() == Some(to)
}

/// Rewrites every fragment of `t` by `reshape` (a widen or a recompute), its ids remapped.
pub(crate) async fn rewrite(cx: &Ctx<'_>, t: TableId, reshape: &tables::Reshape<'_>) -> Result<()> {
    let ids = cx.blocks.files(tables::widen_ids(cx.catalog, t).await?).await?;
    tables::rewrite_all(cx.store, cx.catalog, t, reshape, ids).await
}

#[cfg(test)]
#[path = "tests/literal.rs"]
mod tests;
