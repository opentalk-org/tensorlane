//! Edits of editable tables: append, update and delete (a define is `literal`). They are the
//! coordinator's own writes, one version each, made under the table's commit lock (the caller
//! holds it).
//!
//! - New rows get `_pos = [block, i]` from a fresh block of the table, so they sort after older
//!   rows. An update keeps the row's `_pos`.
//! - An update, an upsert (an appended `_id` that exists) and literal sync delete the old row and
//!   re-insert it into a new fragment through `fg_store::tables::reinsert`. The re-insert carries
//!   each cell whose recipe's argument columns did not change; other cells are dropped, so a stale
//!   in-flight cell lands on the deleted address and is never visible.
//! - Literal sync (`literal`) keeps the supplied order: it deletes and re-inserts the suffix from
//!   the first row that differs. An edit naming a missing `_id` makes no version.
//! - Rows are found through the `_id` key map, one page per run, and only they are read; a delete
//!   reads none, needing only their addresses.

use crate::blocks::{Blocks, IdGrant, commit_round};
use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::Schema;
use fg_model::ids::{FileId, GenId, RowAddr, TableId};
use fg_model::record::{Query, Recipe, TableKind};
use fg_model::rpc::WriteGrant;
use fg_model::{Error, Result};
use fg_store::catalog::{Advance, Catalog, RoundRecord};
use fg_store::objstore::Store;
use fg_store::reconcile::CatalogEdit;
use fg_store::tables::{self, Carry, Change, Reinsert};
use lance::deps::datafusion::arrow::compute::take_record_batch;
use lance::deps::datafusion::{arrow::util::display::array_value_to_string, common::TableReference as Named};
use std::collections::HashMap;
use std::sync::Arc;

use crate::rows::*;

pub struct Ctx<'a> {
    pub store: &'a Store,
    pub catalog: &'a Catalog,
    pub blocks: &'a Blocks,
}

/// The visible rows of `ids` in `t` with `_rowaddr`, in `_pos` order, found through the `_id` key
/// map (no rows and no columns when none is stored).
pub(crate) async fn read(cx: &Ctx<'_>, t: TableId, ids: &[&str]) -> Result<RecordBatch> {
    let all = if ids.is_empty() { None } else { tables::by_id(cx.store, cx.catalog, t, ids).await? };
    let Some(all) = all.filter(|a| a.num_rows() > 0) else {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    };
    let pos = positions(&all)?;
    let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
    order.sort_by_key(|i| &pos[*i as usize]);
    Ok(take_record_batch(&all, &UInt32Array::from(order))?)
}

pub(crate) fn addrs(rows: &RecordBatch) -> Vec<RowAddr> {
    let Some(a) = rows.column_by_name("_rowaddr") else { return vec![] };
    let a = a.as_primitive::<arrow_array::types::UInt64Type>();
    a.values().iter().map(|a| RowAddr::new(FileId(a >> 32), *a as u32)).collect()
}

/// `rows` without `_rowaddr`.
fn stored(rows: &RecordBatch) -> Result<RecordBatch> {
    let keep: Vec<usize> =
        (0..rows.num_columns()).filter(|&i| rows.schema().field(i).name() != "_rowaddr").collect();
    Ok(rows.project(&keep)?)
}

/// Deletes the rows `old` (with `_rowaddr`) and inserts `new` (with `_pos`) of block `block` in
/// one version, carrying the cells of rows of `old` whose `_id` is in both.
async fn write(cx: &Ctx<'_>, t: TableId, old: &RecordBatch, new: (RecordBatch, i64)) -> Result<()> {
    commit(cx, written(cx, t, old, new).await?).await
}

/// `write`'s files, not yet committed.
async fn written(
    cx: &Ctx<'_>,
    t: TableId,
    old: &RecordBatch,
    (new, block): (RecordBatch, i64),
) -> Result<Change> {
    let (mut at, mut files) = (Held::new(), vec![]);
    hold(&mut at, 0, old)?;
    if new.num_rows() > 0 {
        let recipes = cx.catalog.recipes(t).await?;
        let edit = reinsert(cx, t, (&new, block, 0), (std::slice::from_ref(old), &at), &recipes).await?;
        files = fg_store::compact::reinsert_files(cx.store, cx.catalog, edit).await?;
    }
    Ok(Change { table: t, files, deletes: addrs(old), job: None })
}

/// Where each held old row is, by `_id`: its batch, row and address.
pub(crate) type Held = HashMap<String, (usize, usize, RowAddr)>;

/// Adds where each of `rows` (with `_rowaddr`, held batch `b`) is to `at`.
pub(crate) fn hold(at: &mut Held, b: usize, rows: &RecordBatch) -> Result<()> {
    for (i, (id, a)) in ids(rows)?.into_iter().zip(addrs(rows)).enumerate() {
        at.insert(id.to_owned(), (b, i, a));
    }
    Ok(())
}

/// The re-insert of `rows` (with `_pos`; row `i` is row `from + i` of write block `block`) as a
/// fragment of `t`, carrying the cells of the held old rows of their `_id`s whose recipes read
/// no changed column.
pub(crate) async fn reinsert(
    cx: &Ctx<'_>,
    t: TableId,
    (rows, block, from): (&RecordBatch, i64, i64),
    (held, at): (&[RecordBatch], &Held),
    recipes: &[Recipe],
) -> Result<Reinsert> {
    let mut carry = vec![];
    for (j, id) in ids(rows)?.into_iter().enumerate() {
        let Some(&(b, i, from)) = at.get(id) else { continue };
        let recipes = recipes.iter().map(|r| (r.column_name.as_str(), &r.args.0[..]));
        for column in carried(recipes, &changed(&held[b], i, rows, j)) {
            carry.push(Carry { from, to: j as u32, column: column.into() });
        }
    }
    let schema = fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?;
    let rows = conform(stamped(rows.clone(), block, from)?, schema)?;
    let ids = cx.blocks.files(1 + recipes.len() as u64).await?;
    Ok(Reinsert { table: t, delete: vec![], rows, carry, ids, index: vec![] })
}

/// Editable `table`'s id: rows are appended, updated and deleted on editable tables only.
async fn editable(catalog: &Catalog, table: &str) -> Result<TableId> {
    let t = catalog.table_id(table).await?.ok_or_else(|| Error::NotFound(format!("table {table:?}")))?;
    match catalog.table_row(t).await?.kind {
        TableKind::Editable => Ok(t),
        kind => {
            Err(Error::Invalid(format!("table {table:?} is {kind:?}, not editable: its rows are computed")))
        }
    }
}

/// Drops input column `column` of editable `table`: a version whose Lance schema lacks it.
pub async fn drop_column(cx: &Ctx<'_>, table: &str, column: &str) -> Result<()> {
    let t = cx.catalog.table(table, TableKind::Editable).await?;
    let drop = async |lance| tables::rename_field(cx.store, t, lance, column, None).await;
    match schema_edit(cx.catalog, t, drop).await? {
        true => Ok(()),
        false => Err(Error::NotFound(format!("column {table}.{column}"))),
    }
}

/// Commits a schema change of `t` as an Edit version: `change` makes it from the head's Lance
/// version. Whether `t` has a head.
pub(crate) async fn schema_edit(
    catalog: &Catalog,
    t: TableId,
    change: impl AsyncFnOnce(u64) -> Result<u64>,
) -> Result<bool> {
    let Some(head) = catalog.head_row(t).await? else { return Ok(false) };
    let lance = Some(change(if head.lance == 0 { head.version } else { head.lance }).await?);
    let advance = edit_advance(t, head.version, lance);
    catalog.commit(&RoundRecord { advances: vec![advance], ..Default::default() }).await.map(|()| true)
}

/// An Edit version of `t` after `head`, with no rows, at Lance version `lance` (`None`: unchanged).
pub(crate) fn edit_advance(t: TableId, head: u64, lance: Option<u64>) -> Advance {
    let (from, to, kind) = (Some(head), head + 1, fg_model::record::VersionKind::Edit);
    Advance { table: t, from, to, lance, kind, rows: 0, job: None, files: vec![], coverage: vec![] }
}

/// The stored rows of `t` in `_pos` order, a batch at a time, with `_pos` and their addresses; `None` before
/// its first version.
pub(crate) async fn ordered(
    cx: &Ctx<'_>,
    t: TableId,
) -> Result<Option<futures::stream::BoxStream<'static, Result<RecordBatch>>>> {
    let (Some(head), Some(schema)) =
        (cx.catalog.head(t).await?, fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?)
    else {
        return Ok(None);
    };
    let v =
        cx.catalog.lance_version(t, head).await?.ok_or_else(|| Error::Corrupt(format!("{t:?}@{head}")))?;
    let data = |n: &&str| *n == "_id" || *n == "_pos" || user(n);
    let mut columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).filter(data).collect();
    columns.push("_rowaddr");
    Ok(Some(tables::scan_after(cx.store, t, v, None, &columns).await?))
}

/// Appends `rows`; an `_id` that is stored already fails the append, naming it.
pub async fn append(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    commit(cx, appended(cx, table, rows).await?).await
}

/// `append`'s change, written and not yet committed (`Shared::append`).
pub(crate) async fn appended(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<Change> {
    let t = editable(cx.catalog, table).await?;
    let rows = &crate::edits::typed(cx, (t, table), &keyed(rows)?).await?;
    let block = cx.blocks.block(t).await?;
    let new = positioned(rows, block, 0)?;
    let old = read(cx, t, &ids(rows)?).await?;
    if let Some(id) = ids(&old)?.first() {
        return Err(Error::Invalid(format!("_id {id:?} is stored already: update or delete it")));
    }
    written(cx, t, &old, (new, block)).await
}

/// Sets the values `row` names on the row `id`, keeping its position.
pub async fn update(cx: &Ctx<'_>, table: &str, id: &str, row: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let schema = row.schema();
    let own = |i: &usize| schema.field(*i).name() == "_id" && ids(row).is_ok_and(|v| v == [id]);
    unreserved(&row.project(&(0..row.num_columns()).filter(|i| !own(i)).collect::<Vec<_>>())?)?;
    let old = read(cx, t, &[id]).await?;
    found(&[id.to_owned()], &old)?;
    let row = crate::edits::typed(cx, (t, table), row).await?;
    if let (Some(a), Some(b)) = (old.column_by_name("id"), row.column_by_name("id"))
        && !same(a, 0, b, 0)
    {
        return Err(Error::Invalid(format!(
            "update of {id:?} changes its id: delete it and append the new row"
        )));
    }
    let new = merge(&stored(&old)?, &row)?;
    write(cx, t, &old, (new, cx.blocks.block(t).await?)).await
}

/// Commits an edit as a round of its own.
pub(crate) async fn commit(cx: &Ctx<'_>, change: Change) -> Result<()> {
    let t = [change.table].into();
    commit_round(cx.store, cx.catalog, cx.blocks, &[change], Default::default(), &t).await.map(drop)
}

pub async fn delete(cx: &Ctx<'_>, table: &str, ids: &[String]) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let mut deletes = tables::id_addrs(cx.store, cx.catalog, t, &wanted).await?;
    if deletes.len() < wanted.iter().collect::<std::collections::BTreeSet<_>>().len() {
        let old = read(cx, t, &wanted).await?; // to name the missing one
        found(ids, &old)?;
        deletes = addrs(&old);
    }
    commit(cx, Change { table: t, files: vec![], deletes, job: None }).await
}

impl crate::Shared {
    /// An edit of `t` committed: like a round, it moves the table's head, so followers hear of it.
    pub(crate) async fn edited(&self, t: TableId) {
        self.facts.forget(t);
        if let Ok(Some(head)) = self.catalog.head_row(t).await {
            self.notify_round([(t, head.version)].into(), vec![]).await;
        }
    }

    /// Makes `recipe` (op key under constants) the current recipe of `column`, with the row of
    /// its op, as one catalog edit. Definitions order strictly, even within one clock tick.
    pub(crate) async fn define(
        &self,
        t: TableId,
        column: &str,
        (op_key, recipe): (fg_model::ids::Key, fg_model::ids::Key),
        args: &fg_model::record::Args,
        job: fg_model::ids::JobId,
        op: Option<fg_model::fleet::Op>,
    ) -> Result<()> {
        let q = Query { order: Some("defined DESC".into()), limit: Some(1), ..Default::default() };
        let last = self.catalog.rows::<Recipe>(q).await?.pop().map_or(0, |r| r.defined.0 + 1);
        let defined = fg_model::record::Time(crate::jobs::now().0.max(last));
        let (column_name, args, job, removed) = (column.to_owned(), args.clone(), Some(job), None);
        let row = Recipe { table_id: t, column_name, op_key, job, defined, args, recipe, removed };
        let edits = op.map(CatalogEdit::Op).into_iter().chain([CatalogEdit::Recipe(row)]);
        crate::blocks::defer(self, edits.map(|e| (t, e)).collect()).await
    }

    /// `Append` with no rows (O-D5, O-D7): a writer gen for the client, with its first ids and
    /// block, the table's followers, and one PUT target per file name it may write. The client
    /// writes `f<id>`, pushes to the followers, and publishes on `publish/<gen>/<table>`; closing
    /// that stream ends the gen. Its tag is a fresh job id with no record, so a duplicate `_id`
    /// within one append fails it, and an `_id` already stored is an upsert.
    /// If no publish stream opens within the lease TTL, the gen ends with nothing.
    pub(crate) async fn write_grant(self: &Arc<Self>, table: &str) -> Result<WriteGrant> {
        let t = editable(&self.catalog, table).await?;
        let (tag, generation) = (self.blocks.job().await?, self.blocks.generation().await?);
        let mut grant = IdGrant::default();
        let ids = self.blocks.ids(&mut grant).await?;
        let block = self.blocks.block(t).await?;
        self.intake.lock().unwrap().lease(generation, tag, grant);
        self.writers.lock().unwrap().insert(generation, tag);
        let weak = Arc::downgrade(self);
        let ttl = self.config.lease_ttl;
        tokio::spawn(async move {
            tokio::time::sleep(ttl).await;
            let Some(s) = weak.upgrade() else { return };
            let opened = s.fleet.lock().unwrap().publish_stream((generation, t)).is_some();
            if !opened && s.intake.lock().unwrap().received(generation).is_empty() {
                s.writer_closed(generation).await;
            }
        });
        let followers = self.fleet.lock().unwrap().followers(t);
        // Local mode: the store path. Presigned URLs need `Store` support (requested from S-data).
        let put = |name: String| {
            let path = tables::file_path(&self.store, t, &name).to_string();
            (name, path)
        };
        let puts = ids.clone().flat_map(|i| [format!("f{i}"), format!("p{i}")]).map(put).collect();
        Ok(WriteGrant { table: t, generation, blocks: block..block + 1, ids, followers, puts })
    }

    /// A client writer's publish stream closed: its gen ends at the last part it sent.
    pub(crate) async fn writer_closed(self: &Arc<Self>, g: GenId) {
        if self.writers.lock().unwrap().remove(&g).is_none() {
            return;
        }
        {
            let mut intake = self.intake.lock().unwrap();
            let last = intake.received(g);
            intake.end(g, last);
        }
        self.end_drained().await;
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
        let (have, to) = (have.data_type(), f.data_type());
        let wider = fg_store::schema::widen(f.name(), have, to).ok().as_ref() == Some(to);
        if have != to && have != &arrow_schema::DataType::Null && wider {
            widen_column(cx, t, f.name(), to).await?;
            done = true;
        }
    }
    Ok(done)
}

/// Widens stored column `name` of `t` to `to`: every fragment rewritten, its ids remapped.
pub(crate) async fn widen_column(
    cx: &Ctx<'_>,
    t: TableId,
    name: &str,
    to: &arrow_schema::DataType,
) -> Result<()> {
    let ids = cx.blocks.files(tables::widen_ids(cx.catalog, t).await?).await?;
    tables::rewrite_all(cx.store, cx.catalog, t, &tables::Reshape::Cast(name, to), ids).await
}

#[cfg(test)]
#[path = "tests/edits.rs"]
mod tests;
