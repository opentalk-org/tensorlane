//! Editable-table edits: append, update, delete, schema edits, and client write grants.

use crate::blocks::{Blocks, IdGrant};
use crate::catalog::{Advance, Catalog, RoundRecord};
use crate::catalog_put::CatalogEdit;
use crate::gc::compact;
use crate::pipeline::commit_round;
use crate::rows::*;
use crate::scan;
use crate::sql_srv as sql;
use crate::tables::{self as tables, Carry, Change, Reinsert};
use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::Schema;
use fg_model::ids::{FileId, GenId, RowAddr, TableId};
use fg_model::record::{Recipe, TableKind};
use fg_model::rpc::WriteGrant;
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use std::collections::HashMap;
use std::sync::Arc;

pub struct Ctx<'a> {
    pub store: &'a Store,
    pub catalog: &'a Catalog,
    pub blocks: &'a Blocks,
}

/// Visible rows of `ids` in `t` with `_rowaddr` in `_pos` order via the `_id` key map.
pub(crate) async fn read(cx: &Ctx<'_>, t: TableId, ids: &[&str]) -> Result<RecordBatch> {
    let all = if ids.is_empty() { None } else { scan::by_id(cx.store, cx.catalog, t, ids).await? };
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

fn stored(rows: &RecordBatch) -> Result<RecordBatch> {
    let keep: Vec<usize> =
        (0..rows.num_columns()).filter(|&i| rows.schema().field(i).name() != "_rowaddr").collect();
    Ok(rows.project(&keep)?)
}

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
        files = compact::reinsert_files(cx.store, cx.catalog, edit).await?;
    }
    Ok(Change { table: t, files, deletes: addrs(old), job: None })
}

pub(crate) type Held = HashMap<String, (usize, usize, RowAddr)>;

pub(crate) fn hold(at: &mut Held, b: usize, rows: &RecordBatch) -> Result<()> {
    for (i, (id, a)) in ids(rows)?.into_iter().zip(addrs(rows)).enumerate() {
        at.insert(id.to_owned(), (b, i, a));
    }
    Ok(())
}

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
    let schema = scan::fragment_schema(cx.store, cx.catalog, t).await?;
    let rows = conform(stamped(rows.clone(), block, from)?, schema)?;
    let n_chunks = rows.num_rows().div_ceil(50_000).max(1) as u64;
    let ids = cx.blocks.files(n_chunks + recipes.len() as u64).await?;
    let mut index: Vec<String> = match cx.catalog.table_row(t).await {
        Ok(row) => serde_json::from_str(&row.index_cols).unwrap_or_default(),
        Err(Error::NotFound(_)) => vec![],
        Err(e) => return Err(e),
    };
    index.retain(|c| rows.column_by_name(c).is_some());
    Ok(Reinsert { table: t, delete: vec![], rows, carry, ids, index })
}

async fn editable(catalog: &Catalog, table: &str) -> Result<TableId> {
    let t = catalog.table_id(table).await?.ok_or_else(|| Error::NotFound(format!("table {table:?}")))?;
    match catalog.table_row(t).await?.kind {
        TableKind::Editable => {
            if catalog.has_external_files(t).await? {
                return Err(Error::Invalid(format!(
                    "table {table:?} is an external Parquet table (read-only): modify the source Parquet files and re-run"
                )));
            }
            Ok(t)
        }
        kind => {
            Err(Error::Invalid(format!("table {table:?} is {kind:?}, not editable: its rows are computed")))
        }
    }
}

pub async fn drop_column(cx: &Ctx<'_>, table: &str, column: &str) -> Result<()> {
    let t = cx.blocks.table(table, TableKind::Editable).await?;
    let drop = async |lance| scan::rename_field(cx.store, cx.catalog, t, lance, column, None).await;
    match schema_edit(cx.catalog, t, drop).await? {
        true => Ok(()),
        false => Err(Error::NotFound(format!("column {table}.{column}"))),
    }
}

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

pub(crate) fn edit_advance(t: TableId, head: u64, lance: Option<u64>) -> Advance {
    let (from, to, kind) = (Some(head), head + 1, fg_model::record::VersionKind::Edit);
    Advance {
        table: t,
        from,
        to,
        lance,
        kind,
        rows: 0,
        job: None,
        files: vec![],
        coverage: vec![],
        stats: vec![],
    }
}

pub(crate) async fn ordered(
    cx: &Ctx<'_>,
    t: TableId,
) -> Result<Option<futures::stream::BoxStream<'static, Result<RecordBatch>>>> {
    let (Some(head), Some(schema)) =
        (cx.catalog.head(t).await?, scan::fragment_schema(cx.store, cx.catalog, t).await?)
    else {
        return Ok(None);
    };
    let _v =
        cx.catalog.lance_version(t, head).await?.ok_or_else(|| Error::Corrupt(format!("{t:?}@{head}")))?;
    scan::prefetch(cx.store, &cx.catalog.files(t, head).await?);
    let data = |n: &&str| *n == "_id" || *n == "_pos" || user(n);
    let mut columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).filter(data).collect();
    columns.push("_rowaddr");
    Ok(Some(scan::scan_after(cx.store, cx.catalog, t, head, None, &columns).await?))
}

pub async fn append(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    commit(cx, appended(cx, table, rows).await?).await
}

pub(crate) async fn appended(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<Change> {
    let t = editable(cx.catalog, table).await?;
    let rows = &crate::literal::typed(cx, (t, table), &keyed(rows)?).await?;
    let block = cx.blocks.block(t).await?;
    let (new, old) = (positioned(rows, block, 0)?, read(cx, t, &ids(rows)?).await?);
    if let Some(id) = ids(&old)?.first() {
        return Err(Error::Invalid(format!("_id {id:?} is stored already: update or delete it")));
    }
    written(cx, t, &old, (new, block)).await
}

pub async fn update(cx: &Ctx<'_>, table: &str, id: &str, row: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let schema = row.schema();
    let own = |i: &usize| schema.field(*i).name() == "_id" && ids(row).is_ok_and(|v| v == [id]);
    unreserved(&row.project(&(0..row.num_columns()).filter(|i| !own(i)).collect::<Vec<_>>())?)?;
    let mut old = read(cx, t, &[id]).await?;
    found(&[id.to_owned()], &old)?;
    let named: Vec<_> = schema.fields().iter().filter(|f| user(f.name())).collect();
    if named.is_empty() {
        return Err(Error::Invalid("an update needs a value".into()));
    }
    for f in named {
        if old.schema().field_with_name(f.name()).is_err() {
            return Err(Error::Invalid(format!("no column {:?} to update", f.name())));
        }
    }
    let before = cx.catalog.head(t).await?;
    let row = crate::literal::typed(cx, (t, table), row).await?;
    if cx.catalog.head(t).await? != before {
        old = read(cx, t, &[id]).await?;
    }
    if let (Some(a), Some(b)) = (old.column_by_name("id"), row.column_by_name("id"))
        && !same(a, 0, b, 0)
    {
        return Err(Error::Invalid(format!(
            "update of {id:?} changes its id: delete it and append the new row"
        )));
    }
    let new = merge(&stored(&old)?, &row)?;
    commit(cx, written(cx, t, &old, (new, cx.blocks.block(t).await?)).await?).await
}

pub(crate) async fn commit(cx: &Ctx<'_>, change: Change) -> Result<()> {
    let t = [change.table].into();
    commit_round(cx.store, cx.catalog, cx.blocks, &[change], Default::default(), &t).await.map(drop)
}

pub async fn delete(cx: &Ctx<'_>, table: &str, ids: &[String]) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    let wanted: Vec<&str> = ids.iter().map(String::as_str).collect();
    let mut deletes = scan::id_addrs(cx.store, cx.catalog, t, &wanted).await?;
    if deletes.len() < wanted.iter().collect::<std::collections::BTreeSet<_>>().len() {
        let old = read(cx, t, &wanted).await?;
        found(ids, &old)?;
        deletes = addrs(&old);
    }
    commit(cx, Change { table: t, files: vec![], deletes, job: None }).await
}

pub async fn upsert(cx: &Ctx<'_>, table: &str, rows: &RecordBatch) -> Result<()> {
    let t = editable(cx.catalog, table).await?;
    if rows.num_rows() == 0 {
        return Ok(());
    }
    let keyed = keyed(rows)?;
    let row_ids = ids(&keyed)?;
    let old = read(cx, t, &row_ids).await?;
    let all_cols = old.num_rows() == 0
        || old
            .schema()
            .fields()
            .iter()
            .filter(|f| user(f.name()))
            .all(|f| keyed.schema().index_of(f.name()).is_ok());
    if all_cols {
        let typed = crate::literal::typed(cx, (t, table), &keyed).await?;
        let block = cx.blocks.block(t).await?;
        let new = positioned(&typed, block, 0)?;
        return commit(cx, written(cx, t, &old, (new, block)).await?).await;
    }
    let existing: std::collections::BTreeSet<&str> = ids(&old)?.into_iter().collect();
    let (mut to_update, mut to_append) = (vec![], vec![]);
    for (i, id) in row_ids.iter().enumerate() {
        if existing.contains(id) {
            to_update.push((i, *id));
        } else {
            to_append.push(i as u32);
        }
    }
    for (i, id) in to_update {
        update(cx, table, id, &keyed.slice(i, 1)).await?;
    }
    if !to_append.is_empty() {
        let added = take_record_batch(&keyed, &UInt32Array::from(to_append))?;
        append(cx, table, &added).await?;
    }
    Ok(())
}

pub async fn delete_where(cx: &Ctx<'_>, table: &str, predicate: &str) -> Result<bool> {
    let _ = editable(cx.catalog, table).await?;
    let q = format!("SELECT _id FROM \"{}\" WHERE ({predicate})", table.replace('"', "\"\""));
    let batches = sql::query_with(cx.store, cx.catalog, &q, &sql::Params::None).await?;
    let mut del = vec![];
    for b in &batches {
        if b.num_rows() > 0 {
            del.extend(ids(b)?.into_iter().map(str::to_owned));
        }
    }
    if del.is_empty() {
        return Ok(false);
    }
    delete(cx, table, &del).await?;
    Ok(true)
}

impl crate::Shared {
    pub(crate) async fn delete_and_notify(
        &self,
        table: &str,
        f: impl Future<Output = Result<bool>>,
    ) -> Result<()> {
        let t = self.table(table).await?;
        let _lock = self.locks.lock([t]).await;
        let prev = self.catalog.head(t).await?;
        if tables::deferring(f).await?
            && let Ok(Some(head)) = self.catalog.head_row(t).await
        {
            self.facts.bumped(t, prev, head.version);
            self.notify_round([(t, head.version)].into(), vec![]).await;
        }
        Ok(())
    }
    pub(crate) async fn edited(&self, t: TableId) {
        self.facts.forget(t);
        if let Ok(Some(head)) = self.catalog.head_row(t).await {
            self.notify_round([(t, head.version)].into(), vec![]).await;
        }
    }

    pub(crate) async fn define(
        &self,
        t: TableId,
        (column, args): (&str, &fg_model::record::Args),
        (op_key, recipe): (fg_model::ids::Key, fg_model::ids::Key),
        (job, op): (fg_model::ids::JobId, Option<fg_model::fleet::Op>),
        floor: &mut i64,
    ) -> Result<Vec<(TableId, CatalogEdit)>> {
        let last = self.catalog.all_recipes().into_iter().map(|r| r.defined.0 + 1).max().unwrap_or(0);
        *floor = crate::jobs::now().0.max(last).max(*floor + 1);
        let defined = fg_model::record::Time(*floor);
        let (column_name, args, job, removed) = (column.to_owned(), args.clone(), Some(job), None);
        let row = Recipe { table_id: t, column_name, op_key, job, defined, args, recipe, removed };
        Ok(op.map(CatalogEdit::Op).into_iter().chain([CatalogEdit::Recipe(row)]).map(|e| (t, e)).collect())
    }

    pub(crate) async fn write_grant(self: &Arc<Self>, table: &str) -> Result<WriteGrant> {
        let t = editable(&self.catalog, table).await?;
        let (tag, generation, mut grant) =
            (self.blocks.job().await?, self.blocks.generation().await?, IdGrant::default());
        let (ids, block) = (self.blocks.ids(&mut grant).await?, self.blocks.block(t).await?);
        self.intake.lock().unwrap().lease(generation, tag, grant);
        self.writers.lock().unwrap().insert(generation, tag);
        let (weak, ttl) = (Arc::downgrade(self), self.config.lease_ttl);
        tokio::spawn(async move {
            tokio::time::sleep(ttl).await;
            let Some(s) = weak.upgrade() else { return };
            let opened = s.fleet.lock().unwrap().publish.contains_key(&(generation, t));
            if !opened && s.intake.lock().unwrap().received(generation).is_empty() {
                s.writer_closed(generation).await;
            }
        });
        let followers = self.fleet.lock().unwrap().followers(t);
        let puts = ids
            .clone()
            .flat_map(|i| {
                let g = fg_model::edge::group_path(tables::group_key(t, FileId(i)));
                let p = fg_store::store::blob_pack_path(i);
                [(format!("f{i}"), g), (format!("p{i}"), p)]
            })
            .collect();
        Ok(WriteGrant { table: t, generation, blocks: block..block + 1, ids, followers, puts })
    }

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
