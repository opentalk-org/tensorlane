//! What a definition records beyond rows: writers and `index=` (core-model §2 "Index"). Indexed
//! columns are checked at define; a round giving one an unorderable type fails that job. Fragments
//! lacking index runs are built by a compaction (`system`).

use crate::Shared;
use crate::intake::{Pending, StreamId};
use crate::leases::Held;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::DataType;
use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::fleet::Writer;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::record::{File, TableKind};
use fg_model::rpc::JobMeta;
use fg_model::{Error, Result};
use fg_store::catalog::Catalog;
use fg_store::index;
use fg_store::schema::field_of;
use fg_store::sql::Params;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

impl Shared {
    /// A define's or declare's `index=` (empty keeps the recorded one), `doc=` and `disk_cache=` (`None`
    /// keeps them). Each `index=` column is stored, a recipe's or in `rows`; a bad one fails here.
    pub(crate) async fn table_options(
        self: &Arc<Self>,
        name: &str,
        options: &fg_model::rpc::TableOptions,
        rows: &[RecordBatch],
    ) -> Result<()> {
        let t = self.catalog.table_id(name).await?;
        let index = !options.index.is_empty() && (t.is_some() || !rows.is_empty());
        let mut types = match t {
            Some(t) if index => self.types(t).await?,
            _ => Default::default(),
        };
        for b in rows.iter().filter(|_| index) {
            types.extend(b.schema().fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
        }
        for c in options.index.iter().filter(|_| index) {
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
        if !index && options.doc.is_none() && options.disk_cache.is_none() {
            return Ok(());
        }
        // A new table is made as the define or declare makes it.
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

    /// The jobs among `taken` whose cells first give an `index=` column an unorderable type, with errors.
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
            let Some(t) = index.contains(&c.column).then(|| field_of(&c.column, Some(&c.value_type))) else {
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

/// The live fragments of `files` lacking an index run for some `index` column (a computed column is
/// indexed in its runs, a stored one in the fragment); `None` when none lacks one.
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

/// Records writer `source` of `table` at its fixed rank, creating the table on first use.
pub(crate) async fn define_writer(
    catalog: &fg_store::catalog::Catalog,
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
        // Declared by name only: its writers make it an op output.
        Some(x) if x.kind == TableKind::Editable => {
            catalog.put(&[fg_model::record::Table { kind: TableKind::Op, ..x.clone() }]).await?;
            x.id
        }
        Some(x) => x.id,
        None => catalog.table(table, TableKind::Op).await?,
    };
    let rank = catalog.rank(t, &source).await?;
    let (name, defined) = (source.clone(), crate::jobs::now());
    let ir = String::from_utf8(ir.to_vec()).ok(); // JSON: `facts::plan` decoded it
    let w = Writer { table_id: t, name, rank, source, column_name, defined, dropped: None, ir, bundle };
    catalog.put(&[w]).await
}

/// `ir` with its writer of `table` from `source`, and `table`'s other saved writers, so planning
/// it compares their column types at definition.
pub(crate) async fn with_writers(
    catalog: &Catalog,
    (table, source, column): (&str, &str, Option<String>),
    ir: &[u8],
) -> Result<Vec<u8>> {
    let mut graph = GraphSpec::decode(ir)?;
    let name = Name::Writer { table: table.to_owned(), source: source.to_owned() };
    graph.nodes.insert(name, Node::Writer { column, rank: None });
    let Some(id) = catalog.table_id(table).await? else { return Ok(ir.to_vec()) };
    let filter = Some("table_id = $1 AND dropped IS NULL AND ir IS NOT NULL".into());
    let q = fg_model::record::Query { filter, binds: vec![id.0.into()], ..Default::default() };
    for w in catalog.rows::<Writer>(q).await?.into_iter().filter(|w| w.source != source) {
        let saved = GraphSpec::decode(w.ir.as_deref().unwrap_or_default().as_bytes())?.nodes;
        saved.into_iter().for_each(|(n, node)| _ = graph.nodes.entry(n).or_insert(node));
        let node = Node::Writer { column: w.column_name, rank: None };
        graph.nodes.insert(Name::Writer { table: table.to_owned(), source: w.source }, node);
    }
    Ok(graph.encode())
}

/// Adds as targets the saved `DefineWriter` graphs, and their `meta.bundles` by table, of the rowless
/// tables `graph` reads and writes none of, recursively: unstored prerequisites run in their consumer.
pub(crate) async fn writers(catalog: &Catalog, graph: &mut GraphSpec, meta: &mut JobMeta) -> Result<bool> {
    let (ctx, mut reads, mut found) = (SessionContext::new(), BTreeSet::new(), vec![]);
    for n in graph.nodes.values() {
        if let Node::View { sql, params } = n {
            reads.extend(fg_store::classify::view_reads(sql, &Params::from_json(params)?, &ctx)?);
        }
        let over = if let Node::Rows { over: Some(t), .. } = n { Some(t.clone()) } else { None };
        reads.extend(n.streams().into_iter().map(String::from).chain(over));
    }
    for t in reads {
        let written = graph.nodes.keys().any(|n| matches!(n, Name::Writer { table, .. } if *table == t));
        let Some(id) = catalog.table_id(&t).await?.filter(|_| !written) else { continue };
        if catalog.head(id).await?.is_none() {
            let filter = Some("table_id = $1 AND dropped IS NULL AND ir IS NOT NULL".into());
            let q = fg_model::record::Query { filter, binds: vec![id.0.into()], ..Default::default() };
            found.extend(catalog.rows::<Writer>(q).await?.into_iter().map(|w| (t.clone(), w)));
        }
    }
    if found.is_empty() {
        return Ok(false);
    }
    for (table, w) in found {
        let saved = GraphSpec::decode(w.ir.as_deref().unwrap_or_default().as_bytes())?.nodes;
        let tables: Vec<String> =
            saved.keys().filter_map(Name::table).chain([&table[..]]).map(String::from).collect();
        meta.bundles.extend(w.bundle.iter().flat_map(|b| tables.iter().map(|t| (t.clone(), b.clone()))));
        saved.into_iter().for_each(|(n, node)| _ = graph.nodes.entry(n).or_insert(node));
        graph.targets.insert(fg_logic::ir::Target::Table(table.clone()));
        let node = Node::Writer { column: w.column_name, rank: None };
        graph.nodes.insert(Name::Writer { table, source: w.source }, node);
    }
    Box::pin(writers(catalog, graph, meta)).await.map(|_| true) // what the added writers read in turn
}

/// Removes what table `source` wrote as a writer: rows under its ranks and its writer rows.
pub(crate) async fn drop_writers(cx: &crate::edits::Ctx<'_>, source: &str) -> Result<()> {
    use futures::TryStreamExt;
    let (filter, binds) = (Some("source = $1 AND dropped IS NULL".into()), vec![source.into()]);
    let q = fg_model::record::Query { filter, binds, ..Default::default() };
    for mut w in cx.catalog.rows::<Writer>(q).await? {
        let mut deletes = vec![];
        let mut rows = fg_store::tables::addressed(cx.store, cx.catalog, w.table_id).await?;
        while let Some(b) = rows.try_next().await? {
            let (Some(a), Some(p)) = (b.column_by_name("_rowaddr"), b.column_by_name("_pos")) else {
                continue;
            };
            let pos = fg_model::ids::Pos::from_arrow(AsArray::as_list::<i32>(p))?;
            let a = AsArray::as_primitive::<arrow_array::types::UInt64Type>(a);
            let ours = pos.iter().zip(a.values()).filter(|(p, _)| p.0.first() == Some(&w.rank));
            deletes.extend(ours.map(|(_, a)| fg_model::ids::RowAddr::new(FileId(a >> 32), *a as u32)));
        }
        let change = fg_store::tables::Change { table: w.table_id, files: vec![], deletes, job: None };
        crate::edits::commit(cx, change).await?;
        w.dropped = Some(crate::jobs::now());
        cx.catalog.put(&[w]).await?;
    }
    Ok(())
}

impl Shared {
    /// Appends `rows`. Under a follow lease its fragments are noticed once written (`Notice::accepted`);
    /// no part that read them commits first, and if the append fails those parts drop and relet.
    pub(crate) async fn append(
        &self,
        cx: &crate::edits::Ctx<'_>,
        table: &str,
        rows: &RecordBatch,
    ) -> Result<()> {
        let change = crate::edits::appended(cx, table, rows).await?;
        let fragment = |f: &&fg_store::tables::FileRef| f.kind == fg_store::tables::FileKind::Fragment;
        let early: Vec<(FileId, u64)> =
            change.files.iter().filter(fragment).map(|f| (f.id, f.size)).collect();
        let lost: BTreeSet<FileId> = early.iter().map(|f| f.0).collect();
        let followed = !early.is_empty() && self.follows(change.table, None, &[]);
        if followed {
            fg_store::objstore::landed().await?; // followers elsewhere read the fragments from the store
            self.intake.lock().unwrap().editing.extend(&lost);
            let accepted = vec![(change.table, early)];
            self.notify(fg_model::wire::Notice { accepted, ..Default::default() });
        }
        let t = change.table;
        let done = crate::edits::commit(cx, change).await;
        if followed {
            // Before a part that read it commits, so that part's round records it as read.
            if let (true, Ok(Some(v))) = (done.is_ok(), self.catalog.head(t).await) {
                self.followed(&std::collections::BTreeMap::from([(t, v)]));
            }
            let cut = {
                let mut intake = self.intake.lock().unwrap();
                match done.is_ok() {
                    true => (intake.editing.retain(|f| !lost.contains(f)), vec![]).1,
                    false => intake.abandon(&lost),
                }
            };
            for g in cut {
                self.fence(g, crate::fence::Why::Lost).await;
            }
        }
        done
    }

    /// Whether a lease, on node `on` when named, reads table `t` live: it follows, or lists `t`.
    /// Parts of gens `by` moved `t`: they reach their writer, and a lease reading `t` from them live
    /// (it names the writer as a producer, or the writer, granted after it, names it a follower).
    pub(crate) fn follows(&self, t: TableId, on: Option<u64>, by: &[GenId]) -> bool {
        let fleet = self.fleet.lock().unwrap();
        let live = |h: &Held| h.lease.options.follow || h.lease.options.live.contains(&t);
        let fed = |h: &Held, g: GenId| {
            let to = |w: &Held| {
                w.lease.table == t && w.lease.followers.iter().any(|f| f.generation == h.lease.generation)
            };
            let mut ins = h.lease.inputs.iter().filter(|i| i.table == t);
            let from = ins.any(|i| i.producers.iter().any(|p| p.0 == g));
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
