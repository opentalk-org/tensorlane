//! Edits of editable tables: define (a literal, synced on redefinition), append, update and
//! delete. They are the coordinator's own writes, one version each, made under the table's commit
//! lock (the caller holds it).
//!
//! - New rows get `_pos = [block, i]` from a fresh block of the table, so they sort after older
//!   rows. An update keeps the row's `_pos`.
//! - An update, an upsert (an appended `_id` that exists) and literal sync delete the old row and
//!   re-insert it into a new fragment through `fg_store::tables::reinsert`. The re-insert carries
//!   each cell whose recipe's argument columns did not change; other cells are dropped, so a stale
//!   in-flight cell lands on the deleted address and is never visible.
//! - Literal sync keeps the supplied order: it deletes and re-inserts the suffix from the first
//!   row that differs. An unchanged literal, and an edit naming a missing `_id`, make no version.
//! - Rows are found through the `_id` key map, one page per run, and only they are read; literal
//!   sync alone reads the whole table, to compare it with the literal.

use crate::blocks::{Blocks, IdGrant};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, ListArray, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use fg_model::ids::{FileId, GenId, Pos, RowAddr, TableId};
use fg_model::record::TableKind;
use fg_model::rpc::WriteGrant;
use fg_model::{Error, Result};
use fg_store::catalog::{Advance, Catalog, RoundRecord};
use fg_store::objstore::Store;
use fg_store::reconcile::CatalogEdit;
use fg_store::tables::{self, Carry, Change, Reinsert};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{cast, concat_batches, take_record_batch};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

pub struct Ctx<'a> {
    pub store: &'a Store,
    pub catalog: &'a Catalog,
    pub blocks: &'a Blocks,
}

/// The `_id` values of `rows`, as text; none for no rows (a scan that matched nothing).
fn ids(rows: &RecordBatch) -> Result<Vec<&str>> {
    if rows.num_rows() == 0 {
        return Ok(vec![]);
    }
    let col = rows.column_by_name("_id").ok_or_else(|| Error::Invalid("rows need an _id".into()))?;
    let col = col.as_string_opt::<i32>().ok_or_else(|| Error::Invalid("_id must be strings".into()))?;
    col.iter().map(|v| v.ok_or_else(|| Error::Invalid("_id is null".into()))).collect()
}

/// A define's literal, keyed and checked, before anything is written.
pub fn literal(rows: &RecordBatch) -> Result<RecordBatch> {
    let rows = keyed(rows)?;
    if rows.num_rows() > 0 {
        positioned(&rows, 0)?;
    }
    Ok(rows)
}

/// `rows` with `_id`, the string form of each row's `id`, first; rows that carry `_id` stay.
pub fn keyed(rows: &RecordBatch) -> Result<RecordBatch> {
    if rows.column_by_name("_id").is_some() || rows.num_rows() == 0 {
        return Ok(rows.clone());
    }
    let id = rows.column_by_name("id").ok_or_else(|| Error::Invalid("each row needs an id".into()))?;
    let text = cast(id, &DataType::Utf8).map_err(|e| Error::Invalid(format!("id: {e}")))?;
    let mut seen = HashMap::new();
    for (i, v) in text.as_string::<i32>().iter().enumerate() {
        let v = v.ok_or_else(|| Error::Invalid(format!("row {i} has a null id")))?;
        if let Some(j) = seen.insert(v, i) {
            return Err(Error::Invalid(format!("rows {j} and {i} have the same id {v:?}")));
        }
    }
    let mut fields = vec![Arc::new(Field::new("_id", DataType::Utf8, false))];
    fields.extend(rows.schema().fields().iter().cloned());
    let columns = [vec![text.clone()], rows.columns().to_vec()].concat();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Fails naming the first of `wanted` that `rows` lacks.
pub fn found(wanted: &[String], rows: &RecordBatch) -> Result<()> {
    let have: BTreeSet<&str> = ids(rows)?.into_iter().collect();
    match wanted.iter().find(|w| !have.contains(w.as_str())) {
        Some(id) => Err(Error::NotFound(format!("_id {id:?}"))),
        None => Ok(()),
    }
}

fn user(name: &str) -> bool {
    !name.starts_with('_')
}

/// `unreserved` on a client's records (they carry `id`; `_id` comes from it).
pub(crate) fn unreserved_records(rows: &RecordBatch) -> Result<()> {
    if rows.column_by_name("id").is_some() { unreserved(rows) } else { Ok(()) }
}

/// Fails naming the first column of `rows` whose name the system reserves (`_…`).
fn unreserved(rows: &RecordBatch) -> Result<()> {
    match rows.schema().fields().iter().find(|f| !user(f.name())) {
        Some(f) => Err(Error::Invalid(format!("column {:?}: names starting with _ are reserved", f.name()))),
        None => Ok(()),
    }
}

/// `rows` in the column order of the table's fragments (`schema`), null where they lack a column.
fn conform(rows: RecordBatch, schema: Option<Schema>) -> Result<RecordBatch> {
    let Some(schema) = schema else { return Ok(rows) };
    if let Some(f) = rows.schema().fields().iter().find(|f| schema.field_with_name(f.name()).is_err()) {
        return Err(Error::Invalid(format!("column {:?} is not in the table", f.name())));
    }
    let column = |f: &Arc<Field>| match rows.column_by_name(f.name()) {
        Some(c) => Ok(c.clone()),
        None if f.is_nullable() => Ok(arrow_array::new_null_array(f.data_type(), rows.num_rows())),
        None => Err(Error::Invalid(format!("each row needs a value for column {:?}", f.name()))),
    };
    let columns = schema.fields().iter().map(column).collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

fn same(a: &dyn Array, i: usize, b: &dyn Array, j: usize) -> bool {
    a.slice(i, 1).to_data() == b.slice(j, 1).to_data()
}

/// The one old row with the values `new` names; the columns it does not name keep theirs.
pub fn merge(old: &RecordBatch, new: &RecordBatch) -> Result<RecordBatch> {
    let schema = new.schema();
    let named: Vec<&Arc<Field>> = schema.fields().iter().filter(|f| user(f.name())).collect();
    if named.is_empty() {
        return Err(Error::Invalid("an update needs a value".into()));
    }
    let mut columns = old.columns().to_vec();
    for f in named {
        let i = old.schema().index_of(f.name());
        let i = i.map_err(|_| Error::Invalid(format!("no column {:?} to update", f.name())))?;
        columns[i] = new.column_by_name(f.name()).expect("named by its schema").clone();
    }
    Ok(RecordBatch::try_new(old.schema(), columns)?)
}

/// The first row at which literal `new` differs from the stored `old` (in `_pos` order), on `_id`
/// and the literal's columns; `None` when they are equal.
pub fn first_difference(old: &RecordBatch, new: &RecordBatch) -> Option<usize> {
    let names = |b: &RecordBatch| -> BTreeSet<String> {
        let fields = b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        fields.into_iter().filter(|n| n == "_id" || user(n)).collect()
    };
    if names(old) != names(new) {
        return Some(0);
    }
    let columns: Vec<(&ArrayRef, &ArrayRef)> =
        names(new).iter().map(|n| (old.column_by_name(n).unwrap(), new.column_by_name(n).unwrap())).collect();
    let n = old.num_rows().min(new.num_rows());
    let differs = (0..n).find(|&i| columns.iter().any(|(a, b)| !same(a, i, b, i)));
    differs.or((old.num_rows() != new.num_rows()).then_some(n))
}

/// The user columns of row `j` of `new` whose values differ from row `i` of `old`, or that only
/// one of them has.
pub fn changed(old: &RecordBatch, i: usize, new: &RecordBatch, j: usize) -> BTreeSet<String> {
    let (o, n) = (old.schema(), new.schema());
    let names = o.fields().iter().chain(n.fields().iter()).map(|f| f.name()).filter(|c| user(c));
    let differ = |c: &&String| match (old.column_by_name(c), new.column_by_name(c)) {
        (Some(a), Some(b)) => !same(a, i, b, j),
        _ => true,
    };
    names.filter(differ).cloned().collect()
}

/// The recipes (column, argument columns) whose cells a re-insert carries: those reading no
/// changed column.
pub fn carried<'a>(
    recipes: impl IntoIterator<Item = (&'a str, &'a [String])>,
    changed: &BTreeSet<String>,
) -> Vec<&'a str> {
    let keeps = |(_, args): &(&str, &[String])| !args.iter().any(|a| changed.contains(a));
    recipes.into_iter().filter(keeps).map(|r| r.0).collect()
}

/// `rows` (`_id` and user columns) with `_pos = [block, i]` after `_id`, checking their ids.
fn positioned(rows: &RecordBatch, block: i64) -> Result<RecordBatch> {
    let ids = ids(rows)?;
    if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
        return Err(Error::Invalid("rows repeat an _id".into()));
    }
    let pos: Vec<Pos> = (0..ids.len() as i64).map(|i| Pos(vec![block, i])).collect();
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos));
    let schema = rows.schema();
    let rest = schema.fields().iter().zip(rows.columns()).filter(|(f, _)| user(f.name()));
    let (mut fields, mut columns) = (vec![Field::new("_id", DataType::Utf8, false)], vec![]);
    let empty = || arrow_array::new_empty_array(&DataType::Utf8);
    columns.push(rows.column_by_name("_id").cloned().unwrap_or_else(empty)); // none on an empty literal
    fields.push(Field::new("_pos", pos.data_type().clone(), false));
    columns.push(pos);
    for (f, c) in rest {
        fields.push(f.as_ref().clone());
        columns.push(c.clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// `rows` with `__fg_h = row_stamp(block, i)` of row `i` of write block `block`, right after
/// `_pos`: an update keeps its row's position but gets a new block, so its stamp changes.
fn stamped(rows: RecordBatch, block: i64) -> Result<RecordBatch> {
    if rows.column_by_name("_pos").is_none() {
        return Ok(rows);
    }
    let stamp = |i: usize| fg_logic::keys::row_stamp(block, i as u64).0;
    let h = FixedSizeBinaryArray::try_from_iter((0..rows.num_rows()).map(stamp))?;
    let (schema, mut fields, mut columns) = (rows.schema(), vec![], vec![]);
    for (f, c) in schema.fields().iter().zip(rows.columns()).filter(|(f, _)| f.name() != "__fg_h") {
        fields.push(f.as_ref().clone());
        columns.push(c.clone());
        if f.name() == "_pos" {
            fields.push(Field::new("__fg_h", h.data_type().clone(), false));
            columns.push(Arc::new(h.clone()) as ArrayRef);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Every visible row of `t` with `_rowaddr`, in `_pos` order (no rows and no columns before the
/// table's first version), or with `ids`, only the rows of those `_id`s, found through the `_id`
/// key map.
async fn read(cx: &Ctx<'_>, t: TableId, ids: Option<&[&str]>) -> Result<RecordBatch> {
    let none = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let all = match ids {
        Some(ids) => tables::by_id(cx.store, cx.catalog, t, ids).await?,
        None => {
            let batches: Vec<RecordBatch> =
                tables::addressed(cx.store, cx.catalog, t).await?.try_collect().await?;
            match batches.first() {
                Some(first) => Some(concat_batches(&first.schema(), &batches)?),
                None => None,
            }
        }
    };
    let Some(all) = all.filter(|a| a.num_rows() > 0) else { return Ok(none) };
    let pos = all.column_by_name("_pos").and_then(|p| p.as_list_opt::<i32>());
    let pos: &ListArray = pos.ok_or_else(|| Error::Corrupt("rows without _pos".into()))?;
    let keys = Pos::rows(pos)?;
    let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
    order.sort_by(|a, b| keys.row(*a as usize).cmp(&keys.row(*b as usize)));
    Ok(take_record_batch(&all, &UInt32Array::from(order))?)
}

fn addrs(rows: &RecordBatch) -> Vec<RowAddr> {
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

/// Deletes the rows `old` (with `_rowaddr`) and inserts `new` (with `_pos`) in one version,
/// carrying the cells of rows whose `_id` is in both.
async fn write(cx: &Ctx<'_>, t: TableId, old: &RecordBatch, (new, block): (RecordBatch, i64)) -> Result<()> {
    let new = match new.num_rows() {
        0 => new,
        _ => {
            conform(stamped(new, block)?, fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?)?
        }
    };
    let (delete, head) = (addrs(old), cx.catalog.head(t).await?);
    if new.num_rows() == 0 || head.is_none() {
        let mut files = vec![];
        if new.num_rows() > 0 {
            let id = FileId(cx.blocks.files(1).await?.start);
            files.push(tables::write_fragment(cx.store, t, id, &new).await?);
        }
        let change = Change { table: t, files, deletes: delete, job: None };
        return commit(cx, change).await;
    }
    let recipes = cx.catalog.recipes(t).await?;
    let at: HashMap<&str, usize> = ids(old)?.into_iter().zip(0..).collect();
    let mut carry = vec![];
    for (j, id) in ids(&new)?.into_iter().enumerate() {
        let Some(&i) = at.get(id) else { continue };
        let changed = changed(old, i, &new, j);
        let recipes = recipes.iter().map(|r| (r.column_name.as_str(), &r.args.0[..]));
        for column in carried(recipes, &changed) {
            carry.push(Carry { from: delete[i], to: j as u32, column: column.into() });
        }
    }
    let ids = cx.blocks.files(1 + recipes.len() as u64).await?;
    let edit = Reinsert { table: t, delete, rows: new, carry, ids, index: vec![] };
    tables::reinsert(cx.store, cx.catalog, edit).await.map(drop)
}

/// Editable `table`'s id: rows are appended, updated and deleted on editable tables only.
async fn editable(catalog: &fg_store::catalog::Catalog, table: &str) -> Result<TableId> {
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
    let head =
        cx.catalog.head_row(t).await?.ok_or_else(|| Error::NotFound(format!("column {table}.{column}")))?;
    let lance = if head.lance == 0 { head.version } else { head.lance };
    let lance = Some(tables::rename_field(cx.store, t, lance, column, None).await?);
    let (from, to, kind) = (Some(head.version), head.version + 1, fg_model::record::VersionKind::Edit);
    let advance =
        Advance { table: t, from, to, lance, kind, rows: 0, job: None, files: vec![], coverage: vec![] };
    cx.catalog.commit(&RoundRecord { advances: vec![advance], ..Default::default() }).await
}

/// Defines `table` as the literal `rows`, or syncs it to them.
pub async fn define(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    let t = cx.catalog.table(table, TableKind::Editable).await?;
    let mut old = read(cx, t, None).await?;
    if rows.num_rows() == 0 {
        let none = RecordBatch::new_empty(Arc::new(Schema::empty()));
        return if old.num_rows() == 0 {
            Ok(())
        } else {
            write(cx, t, &old, (none, cx.blocks.block(t).await?)).await
        };
    }
    let rows = &keyed(rows)?;
    let gone = |f: &&Arc<Field>| user(f.name()) && rows.column_by_name(f.name()).is_none();
    let gone: Vec<String> = old.schema().fields().iter().filter(gone).map(|f| f.name().clone()).collect();
    for column in &gone {
        drop_column(cx, table, column).await?; // the table follows the literal's columns
    }
    if !gone.is_empty() {
        old = read(cx, t, None).await?;
    }
    let rows = &crate::validate::typed(cx.store, cx.catalog, (t, table), rows).await?;
    let Some(k) = first_difference(&old, rows) else { return Ok(()) };
    let block = cx.blocks.block(t).await?;
    let suffix = positioned(&rows.slice(k, rows.num_rows() - k), block)?;
    let old = old.slice(k.min(old.num_rows()), old.num_rows() - k.min(old.num_rows()));
    write(cx, t, &old, (suffix, block)).await
}

/// Appends `rows`; an `_id` that is stored already fails the append, naming it.
pub async fn append(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let rows = &crate::validate::typed(cx.store, cx.catalog, (t, table), &keyed(rows)?).await?;
    let block = cx.blocks.block(t).await?;
    let new = positioned(rows, block)?;
    let old = read(cx, t, Some(&ids(rows)?)).await?;
    if let Some(id) = ids(&old)?.first() {
        return Err(Error::Invalid(format!("_id {id:?} is stored already: update or delete it")));
    }
    write(cx, t, &old, (new, block)).await
}

/// Sets the values `row` names on the row `id`, keeping its position.
pub async fn update(cx: &Ctx<'_>, table: &str, id: &str, row: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let schema = row.schema();
    let own = |i: &usize| schema.field(*i).name() == "_id" && ids(row).is_ok_and(|v| v == [id]);
    unreserved(&row.project(&(0..row.num_columns()).filter(|i| !own(i)).collect::<Vec<_>>())?)?;
    let old = read(cx, t, Some(&[id])).await?;
    found(&[id.to_owned()], &old)?;
    let row = crate::validate::typed(cx.store, cx.catalog, (t, table), row).await?;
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
async fn commit(cx: &Ctx<'_>, change: Change) -> Result<()> {
    crate::round::commit_round(cx.store, cx.catalog, cx.blocks, &[change], Default::default()).await.map(drop)
}

pub async fn delete(cx: &Ctx<'_>, table: &str, ids: &[String]) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let old = read(cx, t, Some(&wanted)).await?;
    found(ids, &old)?;
    let change = Change { table: t, files: vec![], deletes: addrs(&old), job: None };
    commit(cx, change).await
}

impl crate::Shared {
    /// `Append` with no rows (O-D5, O-D7): a writer gen for the client, with its first ids and
    /// block, the table's followers, and one PUT target per file name it may write. The client
    /// writes `f<id>`, pushes to the followers, and publishes on `publish/<gen>/<table>`; closing
    /// that stream ends the gen. Its tag is a fresh job id with no record, so a duplicate `_id`
    /// within one append fails it, and an `_id` already stored is an upsert.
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
        let q = fg_model::record::Query {
            order: Some("defined DESC".into()),
            limit: Some(1),
            ..Default::default()
        };
        let last =
            self.catalog.rows::<fg_model::record::Recipe>(q).await?.pop().map_or(0, |r| r.defined.0 + 1);
        let defined = fg_model::record::Time(crate::jobs::now().0.max(last));
        let (column_name, args, job, removed) = (column.to_owned(), args.clone(), Some(job), None);
        let row = fg_model::record::Recipe {
            table_id: t,
            column_name,
            op_key,
            job,
            defined,
            args,
            recipe,
            removed,
        };
        let edits = op.map(CatalogEdit::Op).into_iter().chain([CatalogEdit::Recipe(row)]);
        crate::blocks::defer(self, edits.map(|e| (t, e)).collect()).await
    }

    /// A client writer's grant. If no publish stream opens within the lease TTL, the writer's gen
    /// ends with nothing, so it never holds intake open.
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
    pub(crate) async fn writer_closed(&self, g: GenId) {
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

#[cfg(test)]
#[path = "tests/edits.rs"]
mod tests;
