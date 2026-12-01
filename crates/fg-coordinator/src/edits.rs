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
//! - Rows are found through the `_id` key map, one page per run, and only they are read; a delete
//!   reads none, needing only their addresses. Literal sync streams the table in `_pos` order
//!   against the literal, holding no more old rows than the literal has (`suffix`).

use crate::blocks::{Blocks, IdGrant};
use arrow_array::cast::AsArray;
use arrow_array::{ListArray, RecordBatch, UInt32Array};
use arrow_schema::{Field, Schema};
use fg_model::ids::{FileId, GenId, Pos, RowAddr, TableId};
use fg_model::record::TableKind;
use fg_model::rpc::WriteGrant;
use fg_model::{Error, Result};
use fg_store::catalog::{Advance, Catalog, RoundRecord};
use fg_store::objstore::Store;
use fg_store::reconcile::CatalogEdit;
use fg_store::tables::{self, Carry, Change, Reinsert};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{concat_batches, take_record_batch};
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
async fn read(cx: &Ctx<'_>, t: TableId, ids: &[&str]) -> Result<RecordBatch> {
    let none = RecordBatch::new_empty(Arc::new(Schema::empty()));
    let all = tables::by_id(cx.store, cx.catalog, t, ids).await?;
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

/// Deletes the rows `old` (with `_rowaddr`) and those at `gone`, and inserts `new` (with `_pos`)
/// in one version, carrying the cells of rows of `old` whose `_id` is in both.
async fn write(
    cx: &Ctx<'_>,
    t: TableId,
    (old, gone): (&RecordBatch, Vec<RowAddr>),
    (new, block): (RecordBatch, i64),
) -> Result<()> {
    let new = match new.num_rows() {
        0 => new,
        _ => {
            conform(stamped(new, block)?, fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?)?
        }
    };
    let (delete, head) = ([addrs(old), gone].concat(), cx.catalog.head(t).await?);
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
    let rows = match rows.num_rows() {
        0 => rows.clone(), // every row goes
        _ => keyed(rows)?,
    };
    if rows.num_rows() > 0 {
        let stored = fg_store::schema::fragment_schema(cx.store, cx.catalog, t).await?;
        let gone = |f: &&Arc<Field>| user(f.name()) && rows.column_by_name(f.name()).is_none();
        let fields = stored.iter().flat_map(|s| s.fields().iter());
        let gone: Vec<String> = fields.filter(gone).map(|f| f.name().clone()).collect();
        for column in &gone {
            drop_column(cx, table, column).await?; // the table follows the literal's columns
        }
    }
    let rows = match rows.num_rows() {
        0 => rows,
        _ => crate::validate::typed(cx, (t, table), &rows).await?,
    };
    let Some(old) = Box::pin(ordered(cx, t)).await? else {
        return match rows.num_rows() {
            0 => Ok(()),
            _ => {
                let block = cx.blocks.block(t).await?;
                write(cx, t, (&rows.slice(0, 0), vec![]), (positioned(&rows, block)?, block)).await
            }
        };
    };
    let Some((k, old, beyond)) = suffix(old, &rows).await? else { return Ok(()) };
    let block = cx.blocks.block(t).await?;
    let new = match rows.num_rows() {
        0 => rows,
        n => positioned(&rows.slice(k, n - k), block)?,
    };
    write(cx, t, (&old, beyond), (new, block)).await
}

/// Where literal sync starts: the first row `k` at which the table, read in `_pos` order, and the
/// literal `new` differ; the old rows from `k` the literal also covers (a re-insert may carry
/// their cells); and the addresses of the old rows past the literal's end. `None` when they are
/// equal. It holds at most as many old rows as the literal has, whatever the table's size.
pub(crate) async fn suffix(
    mut old: futures::stream::BoxStream<'static, Result<RecordBatch>>,
    new: &RecordBatch,
) -> Result<Option<(usize, RecordBatch, Vec<RowAddr>)>> {
    let n = new.num_rows();
    let (mut seen, mut k, mut kept, mut beyond) = (0, None, vec![], vec![]);
    let mut schema = None;
    while let Some(b) = old.try_next().await? {
        let len = b.num_rows();
        schema.get_or_insert_with(|| b.schema());
        let from = match k {
            Some(_) => 0,
            None => {
                let cover = n.saturating_sub(seen).min(len);
                let differs = first_difference(&b.slice(0, cover), &new.slice(seen.min(n), cover));
                match differs.or((cover < len).then_some(cover)) {
                    Some(d) => {
                        k = Some(seen + d);
                        d
                    }
                    None => len,
                }
            }
        };
        let covered = n.saturating_sub(seen).clamp(from, len);
        kept.push(b.slice(from, covered - from));
        beyond.extend(addrs(&b.slice(covered, len - covered)));
        seen += len;
    }
    let k = match k {
        Some(k) => k,
        None if seen < n => seen,
        None => return Ok(None),
    };
    let schema = schema.unwrap_or_else(|| Arc::new(Schema::empty()));
    Ok(Some((k, concat_batches(&schema, &kept)?, beyond)))
}

/// The stored rows of `t` in `_pos` order, a batch at a time, with their addresses; `None` before
/// its first version.
async fn ordered(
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
    let data = |n: &&str| *n == "_id" || user(n);
    let mut columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).filter(data).collect();
    columns.push("_rowaddr");
    Ok(Some(tables::scan_after(cx.store, t, v, None, &columns).await?))
}

/// Appends `rows`; an `_id` that is stored already fails the append, naming it.
pub async fn append(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let rows = &crate::validate::typed(cx, (t, table), &keyed(rows)?).await?;
    let block = cx.blocks.block(t).await?;
    let new = positioned(rows, block)?;
    let old = read(cx, t, &ids(rows)?).await?;
    if let Some(id) = ids(&old)?.first() {
        return Err(Error::Invalid(format!("_id {id:?} is stored already: update or delete it")));
    }
    write(cx, t, (&old, vec![]), (new, block)).await
}

/// Sets the values `row` names on the row `id`, keeping its position.
pub async fn update(cx: &Ctx<'_>, table: &str, id: &str, row: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let schema = row.schema();
    let own = |i: &usize| schema.field(*i).name() == "_id" && ids(row).is_ok_and(|v| v == [id]);
    unreserved(&row.project(&(0..row.num_columns()).filter(|i| !own(i)).collect::<Vec<_>>())?)?;
    let old = read(cx, t, &[id]).await?;
    found(&[id.to_owned()], &old)?;
    let row = crate::validate::typed(cx, (t, table), row).await?;
    if let (Some(a), Some(b)) = (old.column_by_name("id"), row.column_by_name("id"))
        && !same(a, 0, b, 0)
    {
        return Err(Error::Invalid(format!(
            "update of {id:?} changes its id: delete it and append the new row"
        )));
    }
    let new = merge(&stored(&old)?, &row)?;
    write(cx, t, (&old, vec![]), (new, cx.blocks.block(t).await?)).await
}

/// Commits an edit as a round of its own.
async fn commit(cx: &Ctx<'_>, change: Change) -> Result<()> {
    let t = [change.table].into();
    crate::blocks::commit_round(cx.store, cx.catalog, cx.blocks, &[change], Default::default(), &t)
        .await
        .map(drop)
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
    let change = Change { table: t, files: vec![], deletes, job: None };
    commit(cx, change).await
}

impl crate::Shared {
    /// An edit of `t` committed: like a round, it moves the table's head, so followers hear of it.
    pub(crate) async fn edited(&self, t: TableId) {
        self.facts.forget(t);
        if let Ok(Some(head)) = self.catalog.head_row(t).await {
            self.notify_round([(t, head.version)].into(), vec![]).await;
        }
    }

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

#[cfg(test)]
#[path = "tests/edits.rs"]
mod tests;
