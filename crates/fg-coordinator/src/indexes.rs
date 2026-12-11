//! Writers, views, `index=`, and early-noticed appends.

use crate::Shared;
use crate::catalog::Catalog;
use crate::catalog_put::CatalogEdit;
use crate::gc::index;
use crate::intake::{Pending, StreamId};
use crate::leases::Held;
use crate::sql_srv::classify;
use crate::tables::{FileKind, FileRef};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use fg_logic::ir::GraphSpec;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::record::{File, TableKind};
use fg_model::rpc::JobMeta;
use fg_model::{Error, Result};
use fg_store::schema::field_of;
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
            crate::blocks::edit(self, vec![(t, CatalogEdit::Table(table))]).await?;
        }
        if index {
            self.maintain([t].into()).await;
        }
        Ok(())
    }

    pub(crate) async fn stored_view(&self, t: TableId, name: &str, sql: &str, params: &str) -> Result<()> {
        let def = classify::StoredView { sql: sql.into(), params: params.into() };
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

pub(crate) async fn writers(_catalog: &Catalog, _graph: &mut GraphSpec, _meta: &mut JobMeta) -> Result<bool> {
    Ok(false)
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
        let frag = |f: &&FileRef| f.kind == FileKind::Fragment;
        let schema = change.files.iter().find(frag).map(|f| f.schema.clone());
        let early: Vec<_> = change.files.iter().filter(frag).map(|f| (f.id, f.size)).collect();
        let lost: BTreeSet<_> = early.iter().map(|f| f.0).collect();
        let followed = !early.is_empty() && self.follows(change.table, None, &[]);
        if followed {
            crate::tables::landed().await?;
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

pub(crate) async fn stage_run_snapshots(
    store: &fg_store::objstore::Store,
    cat: &crate::catalog::Catalog,
    advances: &[crate::catalog::Advance],
    ops: &mut Vec<fg_model::edge::CommitOp>,
) -> fg_model::Result<()> {
    use fg_model::{edge::RunSnapshotEntry, ids::Key};
    use sqlx::{Row, query};
    let mut by_job: std::collections::BTreeMap<fg_model::ids::JobId, Vec<RunSnapshotEntry>> =
        Default::default();
    for a in advances {
        let Some(jid) = a.job else { continue };
        let src = cat.source_id(a.table);
        let mut sgs: Vec<Key> = cat.ve().source_groups(&src).await?.into_iter().map(|g| g.group).collect();
        let mut edges: Vec<(String, Key)> = a
            .files
            .iter()
            .filter(|f| f.id != f.fragment)
            .map(|f| (crate::tables::file_edge_path(f).to_string(), f.op_key.unwrap_or_default()))
            .collect();
        for c in &a.coverage {
            let ek = a
                .files
                .iter()
                .rev()
                .find(|f| {
                    f.fragment == c.fragment && f.column_name.as_deref() == Some(c.column_name.as_str())
                })
                .map(|f| crate::tables::file_edge_keys(f).0)
                .unwrap_or(c.op_key);
            sgs.iter().for_each(|&gk| edges.push((fg_model::edge::edge_path(ek, gk), ek)));
        }
        for r in query("SELECT id FROM packs WHERE owner_ref = ?1")
            .bind(&src)
            .fetch_all(&cat.pool)
            .await
            .map_err(|e| fg_model::Error::Failed(format!("run_packs: {e}")))?
        {
            edges.push((fg_store::store::blob_pack_path(r.get::<i64, _>(0) as u64), Key::default()));
        }
        for op in ops.iter() {
            if let fg_model::edge::CommitOp::AppendSource { source_id, group, .. } = op
                && source_id == &src
                && !sgs.contains(group)
            {
                sgs.push(*group);
            }
        }
        by_job.entry(jid).or_default().push(RunSnapshotEntry { source_id: src, supergroups: sgs, edges });
    }
    if by_job.is_empty() {
        return Ok(());
    }
    let proj: String = query("SELECT name FROM projects LIMIT 1")
        .fetch_optional(&cat.pool)
        .await
        .map_err(|e| fg_model::Error::Failed(format!("run_proj: {e}")))?
        .map(|r| r.get(0))
        .unwrap_or_else(|| "default".into());
    for (jid, mut entries) in by_job {
        let rid = jid.to_string();
        if let Some(prev) = fg_store::store::load_run_snapshot(store, cat.ve(), &rid).await?
            && let Ok(mut old) = serde_json::from_slice::<Vec<RunSnapshotEntry>>(&prev)
        {
            old.append(&mut entries);
            entries = old;
        }
        let raw =
            serde_json::to_vec(&entries).map_err(|e| fg_model::Error::Failed(format!("encode_run: {e}")))?;
        let (inl, sp) = if raw.len() <= fg_model::edge::INLINE_SNAPSHOT_MAX {
            (Some(raw), None)
        } else {
            let p = fg_model::edge::run_path(&rid);
            fg_store::store::write_run_parquet(store, &p, &rid, &raw).await?;
            (None, Some(p))
        };
        ops.push(fg_model::edge::CommitOp::RecordRun {
            run_id: rid,
            project: proj.clone(),
            snapshot_inline: inl,
            snapshot_path: sp,
            pinned: false,
        });
    }
    Ok(())
}

pub(crate) async fn stored_recipes(
    catalog: &crate::catalog::Catalog,
    submit: &fg_model::rpc::Submit,
) -> fg_model::Result<Option<fg_model::rpc::Submit>> {
    use fg_logic::ir::{GraphSpec, Name, Node, Param, Target as IrTarget};
    let mut graph = GraphSpec::decode(&submit.ir)?;
    let mut missing = vec![];
    for target in &graph.targets {
        match target {
            IrTarget::Column { table, column } => missing.push((table.clone(), column.clone(), true)),
            IrTarget::Table(table) => {
                let Some(t) = catalog.table_id(table).await? else { continue };
                missing.extend(
                    catalog.recipes(t).await?.into_iter().map(|r| (table.clone(), r.column_name, false)),
                );
            }
            _ => {}
        }
    }
    missing
        .retain(|(t, c, _)| !graph.nodes.contains_key(&Name::Column { table: t.clone(), column: c.clone() }));
    let own = graph.nodes.values().any(|n| !matches!(n, Node::Writer { .. } | Node::View { .. }));
    let mut filled = submit.clone();
    if !writers(catalog, &mut graph, &mut filled.meta).await? && missing.is_empty() {
        return Ok(None);
    }
    let mut bundle = own.then(|| submit.meta.bundle.clone());
    for (table, column, named) in missing {
        let recipes = match catalog.table_id(&table).await? {
            Some(t) => catalog.recipes(t).await?,
            None => vec![],
        };
        let job = recipes.into_iter().find(|r| r.column_name == column).and_then(|r| r.job);
        let job = if let Some(j) = job { catalog.job(j).await? } else { None };
        let ir = job.as_ref().and_then(|j| j.ir.as_deref()).unwrap_or_default();
        let mut saved =
            (!ir.is_empty()).then(|| GraphSpec::decode(ir.as_bytes())).transpose()?.unwrap_or_default();
        let name = Name::Column { table: table.clone(), column: column.clone() };
        let (Some(job), Some(node)) = (job, saved.nodes.remove(&name)) else {
            if named {
                return Err(fg_model::Error::Invalid(format!(
                    "column {table}.{column} has no recipe to run"
                )));
            }
            continue;
        };
        if bundle.get_or_insert_with(|| job.bundle.clone()) != &job.bundle {
            if !named {
                continue;
            }
            return Err(fg_model::Error::Invalid(format!(
                "column {table}.{column} runs the code of {}; define its op here to run it with this code",
                job.id
            )));
        }
        let (mut todo, mut added) = (vec![(node, name)], vec![]);
        while let Some((node, name)) = todo.pop() {
            for leaf in node.leaves() {
                if let Param::Column { column: c, .. } = leaf {
                    let n = Name::Column { table: table.clone(), column: c.clone() };
                    todo.extend(c.starts_with('_').then(|| saved.nodes.remove(&n)).flatten().map(|p| (p, n)));
                }
            }
            added.push(name.clone());
            graph.nodes.entry(name).or_insert(node);
        }
        for (g, members) in saved.groups {
            for n in added.iter().filter(|n| members.contains(n)) {
                graph.groups.entry(g.clone()).or_default().insert(n.clone());
            }
        }
    }
    (filled.ir, filled.meta.bundle) = (graph.encode(), bundle.flatten());
    Ok(Some(filled))
}

#[cfg(test)]
#[path = "tests/indexes.rs"]
mod tests;
