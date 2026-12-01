//! What a table definition records beyond its rows: its writers (`define_writer`, `drop_writers`)
//! and `index=` (core-model §2 "Index"). The columns a table indexes are recorded when it is
//! defined or declared, and refused there when the table lacks one or its type cannot be ordered.
//! A round whose cells first give an `index=` column a type the index cannot order fails that job,
//! naming the column, the type and `index=`. Fragments that lack their index runs are built by a
//! compaction (`system`), so old rows get indexed with nothing else to do.

use crate::Shared;
use crate::intake::{Pending, StreamId};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{File, TableKind};
use fg_model::{Error, Result};
use fg_store::index;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

impl Shared {
    /// The options of a define or declare of `name`: `index=` (`index`), then `doc=` and
    /// `disk_cache=` on its row, where `None` keeps what is stored (a new table has neither).
    pub(crate) async fn table_options(
        self: &Arc<Self>,
        name: &str,
        options: &fg_model::rpc::TableOptions,
        rows: &[RecordBatch],
    ) -> Result<()> {
        self.index(name, &options.index, rows).await?;
        if options.doc.is_none() && options.disk_cache.is_none() {
            return Ok(());
        }
        let t = match self.catalog.table_id(name).await? {
            Some(t) => t,
            None => self.catalog.table(name, TableKind::Editable).await?, // as the define or declare makes it
        };
        let Some(mut table) = self.catalog.tables().await?.into_iter().find(|x| x.id == t) else {
            return Ok(());
        };
        let before = (table.doc.clone(), table.disk_cache);
        table.doc = options.doc.clone().or(table.doc);
        table.disk_cache = options.disk_cache.unwrap_or(table.disk_cache);
        if before == (table.doc.clone(), table.disk_cache) {
            return Ok(());
        }
        crate::blocks::edit(self, vec![(t, fg_store::reconcile::CatalogEdit::Table(table))]).await
    }

    /// Records `index=` of table `name` and indexes its rows; an empty list keeps the recorded
    /// one. Each column is a stored one, a recipe's, or one of `rows` (which define the table), so a bad column fails
    /// here, before any work. A table with no columns yet takes the list as it is.
    pub(crate) async fn index(
        self: &Arc<Self>,
        name: &str,
        index: &[String],
        rows: &[RecordBatch],
    ) -> Result<()> {
        if index.is_empty() {
            return Ok(());
        }
        // Checked before the table is made: a refused index= leaves no table.
        let t = self.catalog.table_id(name).await?;
        if t.is_none() && rows.is_empty() {
            return Ok(());
        }
        let mut types = match t {
            Some(t) => self.types(t).await?,
            None => Default::default(),
        };
        for b in rows {
            types.extend(b.schema().fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
        }
        for c in index {
            match types.get(c) {
                None if !types.is_empty() => {
                    let have: Vec<&String> = types.keys().collect();
                    let why =
                        format!("index= names {c:?}, which table {name:?} does not have (it has {have:?})");
                    return Err(Error::Invalid(why));
                }
                Some(Some(t)) => index::indexable(t)
                    .map_err(|e| Error::Invalid(format!("index= on {c:?} of table {name:?}: {e}")))?,
                // A recipe not computed yet, or a table with no columns yet: checked when typed.
                _ => {}
            }
        }
        let t = match t {
            Some(t) => t,
            None => self.catalog.table(name, TableKind::Editable).await?,
        };
        let Some(mut table) = self.catalog.tables().await?.into_iter().find(|x| x.id == t) else {
            return Ok(());
        };
        table.index_cols = serde_json::to_string(index).expect("names serialize");
        crate::blocks::edit(self, vec![(t, fg_store::reconcile::CatalogEdit::Table(table))]).await?;
        self.maintain([t].into()).await;
        Ok(())
    }

    /// The jobs among `taken` whose cells first give an `index=` column a type the index cannot
    /// handle, each with its error: the user sees it at the first run, never an unindexed column.
    pub(crate) async fn unindexable(
        &self,
        taken: &[(StreamId, Vec<Pending>)],
        jobs: &HashMap<StreamId, JobId>,
    ) -> Vec<(JobId, String)> {
        let cells = taken
            .iter()
            .flat_map(|(id, ps)| ps.iter().flat_map(move |p| p.part.cells.iter().map(move |c| (id, c))));
        let cells: Vec<_> = cells.collect();
        if cells.is_empty() {
            return vec![];
        }
        let Ok(tables) = self.catalog.tables().await else { return vec![] };
        let mut out = vec![];
        for (id, c) in cells {
            let Some(table) = tables.iter().find(|x| x.id == id.1) else { continue };
            let index: Vec<String> = serde_json::from_str(&table.index_cols).unwrap_or_default();
            let Some(t) =
                index.contains(&c.column).then(|| fg_store::schema::field_of(&c.column, Some(&c.value_type)))
            else {
                continue;
            };
            let t = t.map(|f| f.data_type().clone()).unwrap_or(DataType::Null);
            if t != DataType::Null && index::indexable(&t).is_err() {
                let why = format!(
                    "index= on {:?} of table {:?}: its values are {t}, which the index cannot order",
                    c.column, table.name
                );
                out.push((jobs[id], why));
            }
        }
        out
    }

    /// The columns of `t` with their types: stored ones, and recipes' (typed once computed).
    pub(crate) async fn types(&self, t: TableId) -> Result<BTreeMap<String, Option<DataType>>> {
        let mut out = BTreeMap::new();
        if let Some(head) = self.catalog.head(t).await? {
            let stored = self.facts.stored(&self.store, &self.catalog, t).await?;
            out.extend(stored.fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
            for f in self.catalog.files(t, head).await? {
                let Some(c) = f.column_name else { continue };
                let typed = fg_store::schema::field_of(&c, f.value_type.as_deref()).ok();
                out.insert(c, typed.map(|f| f.data_type().clone()).filter(|t| *t != DataType::Null));
            }
        }
        for r in self.catalog.recipes(t).await? {
            out.entry(r.column_name).or_insert(None);
        }
        Ok(out)
    }
}

/// The live fragments of `files` holding some `index` column with no index run for it. A
/// computed column (one with cell runs) is indexed in its runs, so a fragment lacks it only when
/// it has runs of it and none carries the index; a stored column is indexed in the fragment.
/// `None` when every one has its runs.
pub(crate) fn unindexed(files: &[File], index: &[String], stored: &BTreeSet<String>) -> Option<Vec<FileId>> {
    let lacks = |frag: &File, c: &String| {
        let computed = files.iter().any(|f| f.column_name.as_ref() == Some(c));
        let on = |f: &&File| f.fragment == frag.id && f.column_name.as_ref() == Some(c);
        let cells: Vec<&File> = files.iter().filter(on).collect();
        match computed {
            true => !cells.is_empty() && !cells.iter().any(|f| index::has_run(f, c)),
            false => stored.contains(c) && !index::has_run(frag, c),
        }
    };
    let fragments = files.iter().filter(|f| f.id == f.fragment && index.iter().any(|c| lacks(f, c)));
    let out: Vec<FileId> = fragments.map(|f| f.id).collect();
    (!out.is_empty()).then_some(out)
}

/// Records writer `source` of `table` (its name is its source's) at its rank, fixed per
/// name; the table is created on first use. Literal rows never take a writer.
pub(crate) async fn define_writer(
    catalog: &fg_store::catalog::Catalog,
    table: &str,
    source: String,
    column: Option<String>,
) -> Result<()> {
    if source == table {
        return Err(fg_model::Error::Invalid(format!("table {table} copies itself through its writers")));
    }
    let t = match catalog.tables().await?.into_iter().find(|x| x.name == table) {
        Some(x) if x.kind == fg_model::record::TableKind::Editable && catalog.head(x.id).await?.is_some() => {
            return Err(fg_model::Error::Invalid(format!(
                "table {table} holds literal rows; it takes no writer"
            )));
        }
        // Declared by name only: its writers make it an op output.
        Some(x) if x.kind == fg_model::record::TableKind::Editable => {
            catalog
                .put(&[fg_model::record::Table { kind: fg_model::record::TableKind::Op, ..x.clone() }])
                .await?;
            x.id
        }
        Some(x) => x.id,
        None => catalog.table(table, fg_model::record::TableKind::Op).await?,
    };
    let rank = catalog.rank(t, &source).await?;
    let (name, defined) = (source.clone(), crate::jobs::now());
    let w = fg_model::fleet::Writer {
        table_id: t,
        name,
        rank,
        source,
        column_name: column,
        defined,
        dropped: None,
    };
    catalog.put(&[w]).await
}

/// Removes what table `source` wrote as a writer: the rows under each such writer's rank, and
/// its writer rows (its rank is never reused).
pub(crate) async fn drop_writers(cx: &crate::edits::Ctx<'_>, source: &str) -> Result<()> {
    use futures::TryStreamExt;
    let q = fg_model::record::Query {
        filter: Some("source = $1 AND dropped IS NULL".into()),
        binds: vec![source.into()],
        ..Default::default()
    };
    for mut w in cx.catalog.rows::<fg_model::fleet::Writer>(q).await? {
        let mut deletes = vec![];
        let mut rows = fg_store::tables::addressed(cx.store, cx.catalog, w.table_id).await?;
        while let Some(b) = rows.try_next().await? {
            let (Some(a), Some(p)) = (b.column_by_name("_rowaddr"), b.column_by_name("_pos")) else {
                continue;
            };
            let pos = fg_model::ids::Pos::from_arrow(arrow_array::cast::AsArray::as_list::<i32>(p))?;
            let a = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::UInt64Type>(a);
            let ours = pos.iter().zip(a.values()).filter(|(p, _)| p.0.first() == Some(&w.rank));
            deletes.extend(
                ours.map(|(_, a)| fg_model::ids::RowAddr::new(fg_model::ids::FileId(a >> 32), *a as u32)),
            );
        }
        let change = fg_store::tables::Change { table: w.table_id, files: vec![], deletes, job: None };
        let t = [change.table].into();
        crate::blocks::commit_round(cx.store, cx.catalog, cx.blocks, &[change], Default::default(), &t)
            .await?;
        w.dropped = Some(crate::jobs::now());
        cx.catalog.put(&[w]).await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/indexes.rs"]
mod tests;
