//! Writers, views, `index=`, and early-noticed appends.

use crate::Shared;
use crate::intake::{Pending, StreamId};
use crate::leases::Held;
use arrow_array::{RecordBatch, cast::AsArray};
use arrow_schema::DataType;
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::fleet::Writer;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::record::{File, Query, Table, TableKind};
use fg_model::rpc::JobMeta;
use fg_model::wire::Reply;
use fg_model::{Error, Result};
use fg_store::{catalog::Catalog, index, schema::field_of, sql::Params};
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

impl Shared {
    /// Applies `index=`, `doc=`, and `disk_cache=` options on define/declare, validating indexable columns.
    pub(crate) async fn table_options(
        self: &Arc<Self>,
        name: &str,
        options: &fg_model::rpc::TableOptions,
        rows: &[RecordBatch],
    ) -> Result<()> {
        let t = self.catalog.table_id(name).await?;
        let index = !options.index.is_empty() && (t.is_some() || !rows.is_empty());
        let mut types =
            if let Some(t) = t.filter(|_| index) { self.types(t).await? } else { Default::default() };
        for b in rows.iter().filter(|_| index) {
            types.extend(b.schema().fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
        }
        for c in options.index.iter().filter(|_| index) {
            match types.get(c) {
                None if !types.is_empty() => {
                    let have: Vec<_> = types.keys().collect();
                    return Err(Error::Invalid(format!(
                        "index= names {c:?}, which table {name:?} does not have (it has {have:?})"
                    )));
                }
                Some(Some(t)) => index::indexable(t)
                    .map_err(|e| Error::Invalid(format!("index= on {c:?} of table {name:?}: {e}")))?,
                _ => {}
            }
        }
        if !index && options.doc.is_none() && options.disk_cache.is_none() {
            return Ok(());
        }
        let t = if let Some(t) = t { t } else { self.blocks.table(name, TableKind::Editable).await? };
        let Some(mut table) = self.catalog.tables().await?.into_iter().find(|x| x.id == t) else {
            return Ok(());
        };
        let before = table.clone();
        table.doc = options.doc.clone().or(table.doc);
        table.disk_cache = options.disk_cache.unwrap_or(table.disk_cache);
        if index {
            table.index_cols = serde_json::to_string(&options.index).expect("names serialize");
        }
        if table != before {
            crate::blocks::edit(self, vec![(t, fg_store::reconcile::CatalogEdit::Table(table))]).await?;
        }
        if index {
            self.maintain([t].into()).await;
        }
        Ok(())
    }

    pub(crate) async fn define_view(
        &self,
        name: &str,
        sql: &str,
        params: &str,
        pending: &fg_store::serve::Pending,
    ) -> Result<Reply> {
        let edit =
            fg_store::sql::define_view_as(&self.store, &self.catalog, pending, name, sql, params).await?;
        crate::blocks::edit(self, vec![edit]).await?;
        Ok(Reply::Done)
    }

    pub(crate) async fn stored_view(&self, t: TableId, name: &str, sql: &str, params: &str) -> Result<()> {
        let def = fg_store::classify::StoredView { sql: sql.into(), params: params.into() };
        let definition = serde_json::to_string(&def).map_err(|e| Error::Invalid(e.to_string()))?;
        let current = self.catalog.table_row(t).await.ok().and_then(|x| x.definition);
        if self.catalog.head(t).await?.is_some() || current.as_ref() == Some(&definition) {
            return Ok(());
        }
        crate::blocks::defer(self, vec![self.catalog.viewed(name, definition).await?]).await
    }

    /// Jobs among `taken` whose cells first give an `index=` column an unorderable type.
    pub(crate) async fn unindexable(
        &self,
        taken: &[(StreamId, Vec<Pending>)],
        jobs: &HashMap<StreamId, JobId>,
    ) -> Vec<(JobId, String)> {
        let cells: Vec<(StreamId, String, String)> = taken
            .iter()
            .flat_map(|(id, ps)| {
                ps.iter().flat_map(move |p| {
                    p.part.cells.iter().map(move |c| (*id, c.column.clone(), c.value_type.clone()))
                })
            })
            .collect();
        if cells.is_empty() {
            return vec![];
        }
        let Ok(tables) = self.catalog.tables().await else { return vec![] };
        let mut out = vec![];
        for (id, column, value_type) in cells {
            let Some(table) = tables.iter().find(|x| x.id == id.1) else { continue };
            let index: Vec<String> = serde_json::from_str(&table.index_cols).unwrap_or_default();
            let Some(t) = index.contains(&column).then(|| field_of(&column, Some(&value_type))) else {
                continue;
            };
            let t = t.map(|f| f.data_type().clone()).unwrap_or(DataType::Null);
            if t != DataType::Null && index::indexable(&t).is_err() {
                let why = format!(
                    "index= on {:?} of table {:?}: its values are {t}, which the index cannot order",
                    column, table.name
                );
                out.push((jobs[&id], why));
            }
        }
        out
    }

    pub(crate) async fn types(&self, t: TableId) -> Result<BTreeMap<String, Option<DataType>>> {
        let mut out = BTreeMap::new();
        if let Some(head) = self.catalog.head(t).await? {
            let stored = self.facts.stored(&self.store, &self.catalog, t).await?;
            out.extend(stored.fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
            for f in self.catalog.files(t, head).await? {
                let Some(c) = f.column_name else { continue };
                let typed = field_of(&c, f.value_type.as_deref()).ok();
                out.insert(c, typed.map(|f| f.data_type().clone()).filter(|t| *t != DataType::Null));
            }
        }
        for r in self.catalog.recipes(t).await? {
            out.entry(r.column_name).or_insert(None);
        }
        Ok(out)
    }
}

/// Live fragments lacking an index run for some `index` column; `None` if all indexed.
pub(crate) fn unindexed(files: &[File], index: &[String], stored: &BTreeSet<String>) -> Option<Vec<FileId>> {
    let lacks = |frag: &File, c: &String| {
        if files.iter().any(|f| f.column_name.as_ref() == Some(c)) {
            let cells: Vec<_> =
                files.iter().filter(|f| f.fragment == frag.id && f.column_name.as_ref() == Some(c)).collect();
            !cells.is_empty() && !cells.iter().any(|f| index::has_run(f, c))
        } else {
            stored.contains(c) && !index::has_run(frag, c)
        }
    };
    let out: Vec<_> = files
        .iter()
        .filter(|f| f.id == f.fragment && index.iter().any(|c| lacks(f, c)))
        .map(|f| f.id)
        .collect();
    (!out.is_empty()).then_some(out)
}

pub(crate) async fn define_writer(
    catalog: &Catalog,
    table: &str,
    source: String,
    column_name: Option<String>,
    (ir, bundle): (&[u8], Option<String>),
) -> Result<()> {
    if source == table {
        return Err(Error::Invalid(format!("table {table} copies itself through its writers")));
    }
    let t = match catalog.tables().await?.into_iter().find(|x| x.name == table) {
        Some(x) if x.kind == TableKind::Editable && catalog.head(x.id).await?.is_some() => {
            return Err(Error::Invalid(format!("table {table} holds literal rows; it takes no writer")));
        }
        Some(x) if x.kind == TableKind::Editable => {
            catalog.put(&[Table { kind: TableKind::Op, ..x.clone() }]).await?;
            x.id
        }
        Some(x) => x.id,
        None => catalog.table(table, TableKind::Op).await?,
    };
    let (rank, name, defined) = (catalog.rank(t, &source).await?, source.clone(), crate::jobs::now());
    let ir = String::from_utf8(ir.to_vec()).ok();
    catalog
        .put(&[Writer { table_id: t, name, rank, source, column_name, defined, dropped: None, ir, bundle }])
        .await
}

async fn saved(catalog: &Catalog, id: TableId) -> Result<Vec<Writer>> {
    let q = Query {
        filter: Some("table_id = $1 AND dropped IS NULL AND ir IS NOT NULL".into()),
        binds: vec![id.0.into()],
        ..Default::default()
    };
    catalog.rows::<Writer>(q).await
}

fn add(graph: &mut GraphSpec, table: &str, w: Writer) -> Result<Vec<String>> {
    let saved = GraphSpec::decode(w.ir.as_deref().unwrap_or_default().as_bytes())?.nodes;
    let tables = saved.keys().filter_map(Name::table).chain([table]).map(String::from).collect();
    saved.into_iter().for_each(|(n, node)| _ = graph.nodes.entry(n).or_insert(node));
    graph.nodes.insert(
        Name::Writer { table: table.to_owned(), source: w.source },
        Node::Writer { column: w.column_name, rank: None },
    );
    Ok(tables)
}

pub(crate) async fn with_writers(
    catalog: &Catalog,
    (table, source, column): (&str, &str, Option<String>),
    ir: &[u8],
) -> Result<Vec<u8>> {
    let mut graph = GraphSpec::decode(ir)?;
    graph.nodes.insert(
        Name::Writer { table: table.to_owned(), source: source.to_owned() },
        Node::Writer { column, rank: None },
    );
    if let Some(id) = catalog.table_id(table).await? {
        for w in saved(catalog, id).await?.into_iter().filter(|w| w.source != source) {
            add(&mut graph, table, w)?;
        }
    }
    Ok(graph.encode())
}

pub(crate) async fn writers(catalog: &Catalog, graph: &mut GraphSpec, meta: &mut JobMeta) -> Result<bool> {
    let (mut ctx, mut reads, mut found) = (None::<SessionContext>, BTreeSet::new(), vec![]);
    for n in graph.nodes.values() {
        if let Node::View { sql, params } = n {
            let ctx = ctx.get_or_insert_with(SessionContext::new);
            reads.extend(fg_store::classify::view_reads(sql, &Params::from_json(params)?, ctx)?);
        }
        let over = if let Node::Rows { over: Some(t), .. } = n { Some(t.clone()) } else { None };
        reads.extend(n.streams().into_iter().map(String::from).chain(over));
    }
    for t in reads {
        let written = graph.nodes.keys().any(|n| matches!(n, Name::Writer { table, .. } if *table == t));
        let Some(id) = catalog.table_id(&t).await?.filter(|_| !written) else { continue };
        if catalog.head(id).await?.is_none() {
            found.extend(saved(catalog, id).await?.into_iter().map(|w| (t.clone(), w)));
        }
    }
    if found.is_empty() {
        return Ok(false);
    }
    for (table, w) in found {
        let bundle = w.bundle.clone();
        let tables = add(graph, &table, w)?;
        meta.bundles.extend(bundle.iter().flat_map(|b| tables.iter().map(|t| (t.clone(), b.clone()))));
        graph.targets.insert(fg_logic::ir::Target::Table(table));
    }
    Box::pin(writers(catalog, graph, meta)).await.map(|_| true)
}

pub(crate) async fn drop_writers(cx: &crate::edits::Ctx<'_>, source: &str) -> Result<()> {
    use futures::TryStreamExt;
    let q = Query {
        filter: Some("source = $1 AND dropped IS NULL".into()),
        binds: vec![source.into()],
        ..Default::default()
    };
    for mut w in cx.catalog.rows::<Writer>(q).await? {
        let (mut deletes, mut rows) =
            (vec![], fg_store::tables::addressed(cx.store, cx.catalog, w.table_id).await?);
        while let Some(b) = rows.try_next().await? {
            let (Some(a), Some(p)) = (b.column_by_name("_rowaddr"), b.column_by_name("_pos")) else {
                continue;
            };
            let pos = fg_model::ids::Pos::from_arrow(AsArray::as_list::<i32>(p))?;
            let a = AsArray::as_primitive::<arrow_array::types::UInt64Type>(a);
            let ours = pos.iter().zip(a.values()).filter(|(p, _)| p.0.first() == Some(&w.rank));
            deletes.extend(ours.map(|(_, a)| fg_model::ids::RowAddr::new(FileId(a >> 32), *a as u32)));
        }
        crate::edits::commit(
            cx,
            fg_store::tables::Change { table: w.table_id, files: vec![], deletes, job: None },
        )
        .await?;
        w.dropped = Some(crate::jobs::now());
        cx.catalog.put(&[w]).await?;
    }
    Ok(())
}

impl Shared {
    /// Appends `rows`, noticing early under a follow lease and fencing early readers on failure.
    pub(crate) async fn append(
        &self,
        cx: &crate::edits::Ctx<'_>,
        table: &str,
        rows: &RecordBatch,
    ) -> Result<()> {
        let prev = match self.catalog.table_id(table).await? {
            Some(t) => self.catalog.head(t).await?,
            None => None,
        };
        let change = crate::edits::appended(cx, table, rows).await?;
        let frag = |f: &&fg_store::tables::FileRef| f.kind == fg_store::tables::FileKind::Fragment;
        let schema = change.files.iter().find(frag).map(|f| f.schema.clone());
        let early: Vec<_> = change.files.iter().filter(frag).map(|f| (f.id, f.size)).collect();
        let lost: BTreeSet<_> = early.iter().map(|f| f.0).collect();
        let followed = !early.is_empty() && self.follows(change.table, None, &[]);
        if followed {
            fg_store::objstore::landed().await?;
            self.intake.lock().unwrap().editing.extend(&lost);
            self.notify(fg_model::wire::Notice {
                accepted: vec![(change.table, early)],
                ..Default::default()
            });
        }
        let t = change.table;
        let done = crate::edits::commit(cx, change).await;
        if done.is_ok() {
            match (self.catalog.head(t).await.ok().flatten(), schema) {
                (Some(v), Some(s)) => self.facts.appended(t, prev, v, &s),
                _ => self.facts.forget(t),
            }
        }
        if followed {
            if let (true, Ok(Some(v))) = (done.is_ok(), self.catalog.head(t).await) {
                self.followed(&BTreeMap::from([(t, v)]));
            }
            let cut = {
                let mut intake = self.intake.lock().unwrap();
                if done.is_ok() {
                    intake.editing.retain(|f| !lost.contains(f));
                    vec![]
                } else {
                    intake.abandon(&lost)
                }
            };
            for g in cut {
                self.fence(g, crate::fence::Why::Lost).await;
            }
        }
        done
    }

    pub(crate) fn follows(&self, t: TableId, on: Option<u64>, by: &[GenId]) -> bool {
        let fleet = self.fleet.lock().unwrap();
        let live = |h: &Held| h.lease.options.follow || h.lease.options.live.contains(&t);
        let fed = |h: &Held, g: GenId| {
            let to = |w: &Held| {
                w.lease.table == t && w.lease.followers.iter().any(|f| f.generation == h.lease.generation)
            };
            let from =
                h.lease.inputs.iter().filter(|i| i.table == t).any(|i| i.producers.iter().any(|p| p.0 == g));
            g == h.lease.generation || from || fleet.leases.get(&g).is_some_and(to)
        };
        let told = |h: &Held| by.is_empty() || !by.iter().all(|&g| fed(h, g));
        let on = |h: &&Held| live(h) && told(h) && on.is_none_or(|n| h.node == n);
        fleet.leases.values().filter(on).any(|h| h.lease.heads.iter().any(|i| i.1 == t))
    }
}

#[cfg(test)]
#[path = "tests/indexes.rs"]
mod tests;
