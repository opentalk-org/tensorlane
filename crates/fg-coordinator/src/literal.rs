//! Literal sync (R1-6): compares incoming literal frames against stored rows in `_pos` order and rewrites the tail.

use crate::Shared;
use crate::edits::{Ctx, Held, addrs, commit, drop_column, hold, ordered};
use crate::rows::*;
use crate::validate::{Fit, fit};
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use fg_model::formats::Row;
use fg_model::ids::{Key, Pos, RowAddr, TableId};
use fg_model::rpc::TableOptions;
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use fg_store::tables::{self, Change, FileRef};
use fg_store::{catalog::Catalog, keymap, objstore::Store};
use futures::stream::{BoxStream, FuturesOrdered};
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::collections::VecDeque;
use std::sync::Arc;

pub(crate) const REQUEST_BYTES: usize = 64 << 20;
pub(crate) type Frames<'a> = BoxStream<'a, Result<RecordBatch>>;
const WRITES: usize = 4;

pub(crate) fn bytes(b: &RecordBatch) -> usize {
    let slice = |c: &arrow_array::ArrayRef| c.to_data().get_slice_memory_size().unwrap_or(usize::MAX);
    if b.schema().metadata().contains_key(fg_model::rpc::BLOBS) {
        0
    } else {
        b.columns().iter().map(slice).fold(0, usize::saturating_add)
    }
}

pub(crate) fn fits(b: RecordBatch) -> Result<RecordBatch> {
    if b.num_rows() > 1 && bytes(&b) > REQUEST_BYTES {
        return Err(Error::Invalid(format!("a frame of rows over {} MiB", REQUEST_BYTES >> 20)));
    }
    Ok(b)
}

pub(crate) fn frames(stream: &fg_link::Stream) -> Frames<'_> {
    Box::pin(futures::stream::unfold(Some(stream), move |stream| async move {
        let frame = match stream?.recv().await {
            Ok(Some(Msg::Batch(b))) => match fits(b) {
                Ok(b) => return Some((Ok(b), stream)),
                Err(e) => Err(e),
            },
            Ok(Some(Msg::Mark(Mark::End)) | None) => return None,
            Ok(Some(_)) => Err(Error::Invalid("request rows are Batch messages".into())),
            Err(e) => Err(e),
        };
        Some((frame, None))
    }))
}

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
    if options.create_only
        && let Some(t) = s.catalog.table_id(table).await?
    {
        let _lock = s.locks.lock([t]).await;
        if s.catalog.head_row(t).await?.is_some() {
            let q = format!("SELECT count(*) FROM \"{}\"", table.replace('"', "\"\""));
            let rows =
                fg_store::sql::query_with(&s.store, &s.catalog, &q, &fg_store::sql::Params::None).await?;
            let existing = rows
                .first()
                .and_then(|b| {
                    arrow_array::cast::AsArray::as_primitive_opt::<arrow_array::types::Int64Type>(b.column(0))
                })
                .map_or(0, |c| c.value(0));
            if existing > 0 {
                return Err(Error::Invalid(format!(
                    "table {table:?} already exists with {existing} rows (create_only=true)"
                )));
            }
        }
    }
    s.place(table, options.store.as_deref()).await?;
    s.table_options(table, options, std::slice::from_ref(&first)).await?;
    let t = s.blocks.defined(table, fg_model::record::TableKind::Editable).await?;
    let _lock = s.locks.lock([t]).await;
    let cx = Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    let rows = Box::pin(futures::stream::once(async { Ok(first) }).chain(rows));
    let synced = fg_store::objstore::deferring(sync_seeded(&cx, table, rows)).await?;
    crate::blocks::make(s, t).await?;
    if let Some(seed) = synced {
        s.edited(t).await;
        if let (Some(schema), Ok(Some(v))) = (seed, s.catalog.head(t).await) {
            s.facts.seed(t, v, &schema);
        }
        let s = s.clone();
        tokio::spawn(async move { s.maintain([t].into()).await });
    }
    Ok(())
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn sync(cx: &Ctx<'_>, table: &str, rows: Frames<'_>) -> Result<bool> {
    Ok(sync_seeded(cx, table, rows).await?.is_some())
}

async fn sync_seeded(cx: &Ctx<'_>, table: &str, mut rows: Frames<'_>) -> Result<Option<Option<Arc<Schema>>>> {
    let t = cx.blocks.defined(table, fg_model::record::TableKind::Editable).await?;
    let Some(first) = rows.try_next().await? else { return Ok(None) };
    if first.num_rows() > 0 {
        let stored = fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?;
        let retyped = |f: &Field, c: &arrow_array::ArrayRef| {
            let (have, dt) = (f.data_type(), c.data_type());
            let join = fg_store::schema::widen(f.name(), have, dt).ok();
            !have.is_null() && join.as_ref() != Some(have) && join.as_ref() != Some(dt)
        };
        let gone =
            |f: &&Arc<Field>| user(f.name()) && first.column_by_name(f.name()).is_none_or(|c| retyped(f, c));
        let cols: Vec<_> =
            stored.iter().flat_map(|s| s.fields()).filter(gone).map(|f| f.name().clone()).collect();
        for column in &cols {
            drop_column(cx, table, column).await?;
        }
    }
    let old = Box::pin(ordered(cx, t)).await?;
    let fresh = old.is_none();
    let recipes = if fresh { vec![] } else { cx.catalog.recipes(t).await? };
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
    let Some(deletes) = sync.finish().await? else { return Ok(None) };
    if files.is_empty() && deletes.is_empty() {
        return Ok(None);
    }
    let seed = if fresh && recipes.is_empty() {
        let frag = |f: &&FileRef| f.kind == tables::FileKind::Fragment;
        let frags: Vec<_> = files.iter().filter(frag).map(|f| f.schema.as_ref().clone()).collect();
        (!frags.is_empty()).then(|| Schema::try_merge(frags).ok().map(Arc::new)).flatten()
    } else {
        None
    };
    commit(cx, Change { table: t, files, deletes, job: None }).await?;
    Ok(Some(seed))
}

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

    fn written(&mut self, files: Vec<FileRef>) -> Vec<FileRef> {
        self.writing.pop_front();
        self.runs.extend(files.first().map(keymap::Run::from));
        files
    }
}

pub(crate) struct Old {
    rows: Option<BoxStream<'static, Result<RecordBatch>>>,
    next: Option<RecordBatch>,
}

impl Old {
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

pub(crate) struct Sync {
    old: Old,
    seen: usize,
    k: Option<usize>,
    held: Vec<RecordBatch>,
    at: Held,
    first_held: Option<Pos>,
}

impl Sync {
    pub(crate) fn new(rows: Option<BoxStream<'static, Result<RecordBatch>>>) -> Sync {
        let (held, at, first_held) = Default::default();
        Sync { old: Old { rows, next: None }, seen: 0, k: None, held, at, first_held }
    }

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

    pub(crate) async fn finish(&mut self) -> Result<Option<Vec<RowAddr>>> {
        let beyond = self.old.rest().await?;
        if self.k.is_none() && beyond.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.held.iter().flat_map(addrs).chain(beyond).collect()))
    }
}

async fn table_schema(store: &Store, catalog: &Catalog, table: &str) -> Result<arrow_schema::SchemaRef> {
    let ctx = fg_store::sql::context(store, catalog).await?;
    let provider = ctx
        .table_provider(fg_store::sql::table_ref(table))
        .await
        .map_err(|e| Error::Failed(format!("table {table}: {e}")))?;
    Ok(provider.schema())
}

pub(crate) async fn typed(
    cx: &Ctx<'_>,
    (t, table): (TableId, &str),
    rows: &RecordBatch,
) -> Result<RecordBatch> {
    let (store, catalog) = (cx.store, cx.catalog);
    if catalog.head(t).await?.is_none() {
        return Ok(rows.clone());
    }
    let mut stored = table_schema(store, catalog, table).await?;
    if retype_nulls(store, catalog, t, &stored, &rows.schema()).await? | widen(cx, t, &stored, rows).await? {
        stored = table_schema(store, catalog, table).await?;
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let (n, dt, name) = (f.name(), f.data_type(), fg_store::schema::type_name);
        let have = match stored.field_with_name(n) {
            Ok(have) if name(have.data_type()) != name(dt) => have.data_type(),
            _ => {
                fields.push(f.clone());
                columns.push(c.clone());
                continue;
            }
        };
        if fit(n, Some(have), dt) == Fit::Refuse {
            let val = (0..c.len()).find(|i| c.is_valid(*i)).map(|i| array_value_to_string(c, i));
            let (have, dt) = (have.to_string().to_lowercase(), dt.to_string().to_lowercase());
            let val = val.transpose()?.unwrap_or_default();
            return Err(Error::Invalid(format!("column {n} holds {have}; {dt} value {val:?} does not fit")));
        }
        columns.push(fg_store::schema::cast(n, c, have)?);
        fields.push(Arc::new(f.as_ref().clone().with_data_type(have.clone())));
    }
    let schema = Schema::new_with_metadata(fields, rows.schema().metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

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

async fn widen(cx: &Ctx<'_>, t: TableId, stored: &Schema, rows: &RecordBatch) -> Result<bool> {
    let mut done = false;
    for f in rows.schema().fields() {
        let Ok(have) = stored.field_with_name(f.name()) else { continue };
        if fit(f.name(), Some(have.data_type()), f.data_type()) == Fit::Widen {
            rewrite(cx, t, &tables::Reshape::Cast(f.name(), f.data_type())).await?;
            done = true;
        }
    }
    Ok(done)
}

pub(crate) async fn rewrite(cx: &Ctx<'_>, t: TableId, reshape: &tables::Reshape<'_>) -> Result<()> {
    tables::rewrite_all(cx.store, cx.catalog, t, reshape, async |n| cx.blocks.files(n).await).await
}

#[cfg(test)]
#[path = "tests/literal.rs"]
mod tests;
