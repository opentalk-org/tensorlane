//! Re-adopts committed rounds missed by a restored catalog snapshot from tagged manifests and edit logs.

use crate::catalog::{Advance, Catalog, RoundRecord};
use crate::snapshot::{Past, manifest_path, past};
use crate::tables::{self, file_path, open, read_columns};
use crate::{Ctx, objstore::Store};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_model::ids::{FileId, TableId};
use fg_model::record::{File, Recipe, Table, VersionKind};
use fg_model::{Error, Result};
use lance::table::format::Fragment;
use lance_table::io::commit::write_manifest_file_to_path;
use lance_table::io::manifest::read_manifest;
use object_store::{ObjectStoreExt, path::Path};
use std::collections::{BTreeMap, BTreeSet};

pub const PROJECT: TableId = TableId(0);

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CatalogEdit {
    Table(Table),
    Recipe(Recipe),
    Op(fg_model::fleet::Op),
    RemoveRecipe { column: String, at: fg_model::record::Time },
    Job(fg_model::record::Job),
    Token(fg_model::fleet::Token),
    Secret(fg_model::fleet::Secret),
    Store(fg_model::fleet::StoreRow),
    Pack(fg_model::fleet::Pack),
    Edge(fg_model::fleet::Edge),
    RenameColumn { old: String, new: String },
}

macro_rules! apply_edits {
    ($tx:expr, $edits:expr) => {
        for (t, e) in $edits {
            use $crate::reconcile::CatalogEdit as E;
            use $crate::records::{Values, bind_values, upsert};
            let row = match e {
                E::Table(r) => Some(bind_values!(upsert::<fg_model::record::Table, _>(), r.values())),
                E::Recipe(r) => Some(bind_values!(upsert::<fg_model::record::Recipe, _>(), r.values())),
                E::Op(r) => Some(bind_values!(upsert::<fg_model::fleet::Op, _>(), r.values())),
                E::Job(r) => Some(bind_values!(upsert::<fg_model::record::Job, _>(), r.values())),
                E::Token(r) => Some(bind_values!(upsert::<fg_model::fleet::Token, _>(), r.values())),
                E::Secret(r) => Some(bind_values!(upsert::<fg_model::fleet::Secret, _>(), r.values())),
                E::Store(r) => Some(bind_values!(upsert::<fg_model::fleet::StoreRow, _>(), r.values())),
                E::Pack(r) => Some(bind_values!(upsert::<fg_model::fleet::Pack, _>(), r.values())),
                E::Edge(r) => Some(bind_values!(upsert::<fg_model::fleet::Edge, _>(), r.values())),
                _ => None,
            };
            if let Some(q) = row {
                q.execute(&mut *$tx).await.ctx("catalog")?;
            }
            if let E::RemoveRecipe { column, at } = e {
                let rm = "UPDATE recipes SET removed = $3 WHERE table_id = $1 AND column_name = $2 AND removed IS NULL";
                sqlx::query(rm).bind(*t).bind(column).bind(*at).execute(&mut *$tx).await.ctx("catalog")?;
                let cov = "DELETE FROM coverage WHERE table_id = $1 AND column_name = $2";
                sqlx::query(cov).bind(*t).bind(column).execute(&mut *$tx).await.ctx("catalog")?;
            }
            if let E::RenameColumn { old, new } = e {
                for table in ["recipes", "coverage", "files"] {
                    let sql = format!("UPDATE {table} SET column_name = $3 WHERE table_id = $1 AND column_name = $2");
                    sqlx::query(sqlx::AssertSqlSafe(sql)).bind(*t).bind(old).bind(new).execute(&mut *$tx).await.ctx("catalog")?;
                }
            }
        }
    };
}
pub(crate) use apply_edits;

impl Catalog {
    pub async fn table_row(&self, t: TableId) -> Result<Table> {
        let q = fg_model::record::Query {
            filter: Some("id = ?".into()),
            binds: vec![t.0.into()],
            ..Default::default()
        };
        self.rows::<Table>(q).await?.pop().ok_or_else(|| Error::NotFound(format!("table {}", t.0)))
    }
    pub async fn op(&self, key: fg_model::ids::Key) -> Result<Option<fg_model::fleet::Op>> {
        let sql = "SELECT * FROM ops WHERE op_key = $1";
        crate::catalog::on!(self, p => sqlx::query_as(sql).bind(key).fetch_optional(p).await).ctx("catalog")
    }
    pub async fn renamed(&self, old: &str, new: &str) -> Result<(TableId, CatalogEdit)> {
        if self.table_id(new).await?.is_some() {
            return Err(Error::Invalid(format!("table {new:?} exists")));
        }
        let t = self.table_id(old).await?.ok_or_else(|| Error::NotFound(format!("table {old:?}")))?;
        let active = self.tables().await?;
        let mut bare_ctx = None;
        for v in &active {
            let Some(d) = v.definition.as_deref() else { continue };
            let reads = if let Ok(u) = serde_json::from_str::<crate::sql::Unstored>(d) {
                u.reads
            } else if let Ok(s) = serde_json::from_str::<crate::classify::StoredView>(d) {
                let ctx = bare_ctx.get_or_insert_with(|| {
                    let cfg = lance::deps::datafusion::prelude::SessionConfig::new()
                        .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
                    lance::deps::datafusion::prelude::SessionContext::new_with_config(cfg)
                });
                crate::classify::view_reads(&s.sql, &crate::sqltext::Params::from_json(&s.params)?, ctx)?
            } else {
                continue;
            };
            if reads.iter().any(|r| r.split('@').next() == Some(old)) {
                return Err(Error::Invalid(format!("table {old:?} is read by view {:?}", v.name)));
            }
        }
        let q = fg_model::record::Query {
            filter: Some("source = ? AND dropped IS NULL".into()),
            binds: vec![old.into()],
            ..Default::default()
        };
        for w in self.rows::<fg_model::fleet::Writer>(q).await? {
            if let Some(dst) = active.iter().find(|x| x.id == w.table_id) {
                return Err(Error::Invalid(format!("table {old:?} is a source of table {:?}", dst.name)));
            }
        }
        Ok((t, CatalogEdit::Table(Table { name: new.to_owned(), ..self.table_row(t).await? })))
    }
    pub async fn viewed(&self, name: &str, definition: String) -> Result<(TableId, CatalogEdit)> {
        let t = self.table(name, fg_model::record::TableKind::View).await?;
        Ok((t, CatalogEdit::Table(Table { definition: Some(definition), ..self.table_row(t).await? })))
    }
    pub async fn dropped(&self, name: &str) -> Result<(TableId, CatalogEdit)> {
        let t = self.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))?;
        for v in self.tables().await? {
            let def =
                v.definition.as_deref().and_then(|d| serde_json::from_str::<crate::sql::Unstored>(d).ok());
            if def.is_some_and(|d| d.reads.contains(name)) {
                return Err(Error::Invalid(format!("table {name:?} is read by view {:?}", v.name)));
            }
        }
        Ok((
            t,
            CatalogEdit::Table(Table { dropped: Some(crate::catalog::now()), ..self.table_row(t).await? }),
        ))
    }
}

async fn adopt(store: &Store, p: &Past, prev: &[Fragment], to: u64) -> Result<Option<Adopted>> {
    let (mut files, mut block) = (vec![], None);
    for f in p.manifest.fragments.iter() {
        if let Some(old) = prev.iter().find(|o| o.id == f.id) {
            let changed = f.deletion_file.as_ref().is_some_and(|d| Some(d) != old.deletion_file.as_ref());
            if changed && tables::deletions(store, p.table, f).await.is_err() {
                return Ok(None);
            }
            continue;
        }
        let mut size = 0;
        for d in &f.files {
            let path = file_path(store, p.table, d.path.trim_end_matches(".lance"));
            let Some(n) = store.head(&path).await? else { return Ok(None) };
            let pos = read_columns(&open(store, &path, n).await?, &["_pos"]).await?;
            let firsts = pos.column(0).as_list::<i32>().iter().flatten();
            block = block.max(firsts.filter_map(|p| p.as_primitive::<Int64Type>().iter().next()?).max());
            size += n;
        }
        let id = FileId(f.id);
        files.push(File {
            table_id: p.table,
            id,
            fragment: id,
            column_name: None,
            op_key: None,
            value_type: None,
            version: to,
            rows: f.physical_rows.unwrap_or(0) as u64,
            tail_start: 0,
            tail_end: 0,
            size,
            retired: None,
            extra: "[]".to_owned(),
            span: String::new(),
        });
    }
    let gone = prev.iter().filter(|f| !p.manifest.fragments.iter().any(|n| n.id == f.id));
    Ok(Some(Adopted { files, gone: gone.map(|f| FileId(f.id)).collect(), block }))
}

struct Adopted {
    files: Vec<File>,
    gone: Vec<FileId>,
    block: Option<i64>,
}

fn raise(seen: &mut BTreeMap<String, u64>, name: &str, id: Option<u64>) {
    if let Some(id) = id {
        let max = seen.entry(name.to_owned()).or_insert(id);
        *max = id.max(*max);
    }
}

pub async fn reconcile(store: &Store, cat: &Catalog) -> Result<u64> {
    let (mut heads, mut prev, mut rounds) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::<u64, Round>::new());
    let (mut stale, mut seen, mut logged) = (vec![], BTreeMap::new(), BTreeSet::new());
    let known: BTreeSet<u64> = cat.tables().await?.iter().map(|t| t.id.0).collect();
    let from = crate::snapshot::counter(cat, "edits").await?;
    let mut ids = vec![];
    for id in &known {
        ids.push((TableId(*id), cat.head_row(TableId(*id)).await?.map(|h| (h.version, h.lance))));
    }
    let read = |(t, head): (TableId, Option<(u64, u64)>)| async move {
        let lance = head.map_or(0, |h| h.1);
        let manifest = async {
            Ok(match lance {
                0 => vec![],
                v => store.manifest(t, v).await?.fragments.to_vec(),
            })
        };
        futures::try_join!(past(store, t, lance), manifest)
    };
    let (log, listed, mut found) = futures::try_join!(
        crate::snapshot::logged(store, from),
        async { store.lance().inner.list_with_delimiter(Some(&Path::from("tables"))).await.ctx("tables") },
        futures::future::try_join_all(ids.iter().copied().map(read))
    )?;
    for (round, edits) in log {
        logged.extend(edits.iter().filter(|e| matches!(e.1, CatalogEdit::Table(_))).map(|e| e.0.0));
        raise(&mut seen, "rounds", Some(round));
        raise(&mut seen, "edits", Some(round));
        rounds.entry(round).or_default().logged = edits;
    }
    let new: Vec<_> = listed
        .common_prefixes
        .iter()
        .filter_map(|p| p.filename()?.parse::<u64>().ok())
        .filter(|d| !known.contains(d))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|d| (TableId(d), None))
        .collect();
    found.extend(futures::future::try_join_all(new.iter().copied().map(read)).await?);
    ids.extend(new);
    let mut tables: Vec<_> = ids.into_iter().zip(found).collect();
    tables.sort_by_key(|((t, _), _)| t.0);
    for ((t, head), (mut all, fragments)) in tables {
        raise(&mut seen, "tables", Some(t.0));
        for p in &all {
            let ids = p.manifest.fragments.iter().map(|f| f.id);
            raise(&mut seen, "files", ids.chain(p.manifest.max_fragment_id.map(u64::from)).max());
            raise(&mut seen, "rounds", p.round);
            raise(&mut seen, "jobs", p.job.map(|j| j.0));
            raise(
                &mut seen,
                &crate::gc::deletion_counter(t),
                crate::gc::names_deletion_files(&p.manifest).then_some(p.version),
            );
        }
        let created =
            all.first().is_some_and(|p| p.edits.iter().any(|e| matches!(e.1, CatalogEdit::Table(_))));
        if !known.contains(&t.0) && !created && !logged.contains(&t.0) {
            continue;
        }
        let cut = all.iter().position(|p| p.round.is_none()).unwrap_or(all.len());
        stale.extend(all.iter().skip(cut).map(|p| (t, p.version)));
        for p in all.drain(..cut) {
            rounds.entry(p.round.expect("before the cut")).or_default().written.push(p);
        }
        heads.insert(t, head);
        prev.insert(t, fragments);
    }
    let (mut adopted, mut stopped) = (0, None);
    for (round, r) in rounds {
        if stopped.is_none() && adopt_round(store, cat, round, &r, &mut heads, &mut prev, &mut seen).await? {
            stopped = Some(round);
        }
        if stopped.is_some() {
            stale.extend(r.written.iter().map(|p| (p.table, p.version)));
        } else {
            adopted += 1;
        }
    }
    for (t, v) in stale {
        let path = manifest_path(store, t, v);
        match heads[&t] {
            None => store.lance().inner.delete(&path).await.ctx("reconcile")?,
            Some((_, lance)) => {
                let mut head = read_manifest(store.lance(), &manifest_path(store, t, lance), None)
                    .await
                    .ctx("manifest")?;
                head.version = v;
                write_manifest_file_to_path(store.lance(), &mut head, None, &path, None)
                    .await
                    .ctx("reconcile")?;
            }
        }
    }
    let counters: Vec<(&str, u64)> = seen.iter().map(|(name, max)| (name.as_str(), max + 1)).collect();
    crate::snapshot::raise(cat, &counters).await?;
    Ok(adopted)
}

#[derive(Default)]
struct Round {
    written: Vec<Past>,
    logged: Vec<(TableId, CatalogEdit)>,
}

async fn adopt_round(
    store: &Store,
    cat: &Catalog,
    round: u64,
    Round { written: r, logged }: &Round,
    heads: &mut BTreeMap<TableId, Option<(u64, u64)>>,
    prev: &mut BTreeMap<TableId, Vec<Fragment>>,
    seen: &mut BTreeMap<String, u64>,
) -> Result<bool> {
    if r.iter().any(|p| p.tables.is_some_and(|n| n != r.len())) {
        return Ok(true);
    }
    let mut record = RoundRecord { round, edits: logged.clone(), ..Default::default() };
    record.edits.extend(r.iter().flat_map(|p| p.edits.iter().cloned()));
    let mut moved = BTreeMap::new();
    for p in r {
        let from = heads[&p.table].map(|h| h.0);
        let to = match from {
            Some(v) => v + 1,
            None => {
                let name = record.edits.iter().find_map(|e| match e {
                    (t, CatalogEdit::Table(row)) if *t == p.table => Some(&row.name),
                    _ => None,
                });
                match name {
                    Some(name) => cat.first_version_named(p.table, name).await?,
                    None => cat.first_version(p.table).await?,
                }
            }
        };
        let Some(a) = adopt(store, p, &prev[&p.table], to).await? else { return Ok(true) };
        raise(seen, &crate::tables::block_counter(p.table), a.block.map(|b| b as u64));
        let kind = match (p.job, a.files.is_empty() && a.gone.is_empty() && !p.edits.is_empty()) {
            (_, true) => VersionKind::System,
            (Some(_), false) => VersionKind::Job,
            (None, false) => VersionKind::Edit,
        };
        let (rows, lance, table, job, files) =
            (a.files.iter().map(|f| f.rows).sum(), Some(p.version), p.table, p.job, a.files);
        record.advances.push(Advance { table, from, to, lance, kind, rows, job, files, coverage: vec![] });
        record.retired.extend(a.gone.into_iter().map(|f| (p.table, f)));
        moved.insert(p.table, (to, p.version, p.manifest.fragments.to_vec()));
    }
    if cat.commit(&record).await.is_err() {
        return Ok(true);
    }
    for (t, (to, lance, fragments)) in moved {
        heads.insert(t, Some((to, lance)));
        prev.insert(t, fragments);
    }
    Ok(false)
}

#[cfg(test)]
#[path = "tests/reconcile.rs"]
mod tests;
