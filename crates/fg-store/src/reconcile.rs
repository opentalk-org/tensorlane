//! Re-adopting the rounds a restored snapshot missed (O-D11). A round's trace in the store is
//! the Lance manifests it wrote, tagged `fg.round` / `fg.job` (`fg.tables`: how many).
//! `reconcile` adopts them in round order, a round at a time, once a HEAD finds every file the
//! round added. A missing file, a round whose manifests did not all land, or a manifest without a
//! round stops adoption there: each Lance version past the reconciled head is rewritten with the
//! head's content (removed when the table has no head), so the next commit builds on the head.
//! Then every counter rises past the ids it saw in the store (data files are named by their id).
//!
//! Restore never adopts uncommitted files: when the catalog itself is lost, rounds since the
//! last snapshot that added only cell runs (O-D1, no manifest) are recomputed on the next run,
//! while a live SQLite or Postgres catalog keeps them. Also not recovered: chains, links, values
//! and packs of lost rounds. Catalog changes are replayed: each manifest holds its round's edits
//! of its table (`fg.catalog`: table rows on create, rename and drop, recipes, ops, removed and
//! renamed columns, project rows), and the edit log (`snapshot::log`) holds those no round
//! carried, numbered among the rounds; all apply in round order. A table without them is
//! orphaned, its id never reused. Files adopted from manifests carry no op key, coverage or
//! key-map tail until compaction.

use crate::catalog::{Advance, Catalog, RoundRecord};
use crate::snapshot::{Past, manifest_path, past};
use crate::tables::{self, file_path, open, read_columns};
use crate::{Ctx, objstore::Store};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_model::Result;
use fg_model::ids::{FileId, TableId};
use fg_model::record::{File, Recipe, Table, VersionKind};
use lance::table::format::Fragment;
use lance_table::io::commit::write_manifest_file_to_path;
use lance_table::io::manifest::read_manifest;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// The table of edits to rows of no table (tokens, secrets, stores, jobs, client packs).
pub const PROJECT: TableId = TableId(0);

/// A catalog change a commit records in the manifest of the table it changes (`fg.catalog`,
/// contracts §8 decision 16), applied in the commit's catalog transaction and replayed here.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CatalogEdit {
    /// The table's row: on create, rename, and drop (its `dropped` set, a tombstone).
    Table(Table),
    Recipe(Recipe),
    /// An op a recipe of the table names.
    Op(fg_model::fleet::Op),
    /// `del t[column]`, at `at`: no current recipe and no coverage.
    RemoveRecipe {
        column: String,
        at: fg_model::record::Time,
    },
    Job(fg_model::record::Job),
    Token(fg_model::fleet::Token),
    Secret(fg_model::fleet::Secret),
    Store(fg_model::fleet::StoreRow),
    /// A client pack (blobs) or a pack of a table.
    Pack(fg_model::fleet::Pack),
    /// A job's edge with its counters (`fg.edges`), at each round and at the job's end.
    Edge(fg_model::fleet::Edge),
    /// Column `old` renamed in recipes, coverage and cell runs.
    RenameColumn {
        old: String,
        new: String,
    },
}

/// Applies `$edits` (`&[(TableId, CatalogEdit)]`) in transaction `$tx` (either backend).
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
                let removed = "UPDATE recipes SET removed = $3
                    WHERE table_id = $1 AND column_name = $2 AND removed IS NULL";
                sqlx::query(removed)
                    .bind(*t)
                    .bind(column)
                    .bind(*at)
                    .execute(&mut *$tx)
                    .await
                    .ctx("catalog")?;
                let uncovered = "DELETE FROM coverage WHERE table_id = $1 AND column_name = $2";
                sqlx::query(uncovered).bind(*t).bind(column).execute(&mut *$tx).await.ctx("catalog")?;
            }
            if let E::RenameColumn { old, new } = e {
                for table in ["recipes", "coverage", "files"] {
                    let sql = format!(
                        "UPDATE {table} SET column_name = $3 WHERE table_id = $1 AND column_name = $2"
                    );
                    let q = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(*t).bind(old).bind(new);
                    q.execute(&mut *$tx).await.ctx("catalog")?;
                }
            }
        }
    };
}
pub(crate) use apply_edits;

/// The edits that create table `t` as it stands, for its first manifest: its row, then the op
/// and row of each current recipe.
pub(crate) async fn creation(cat: &Catalog, t: TableId, recipes: &[Recipe]) -> Result<Vec<CatalogEdit>> {
    let mut edits = vec![CatalogEdit::Table(cat.table_row(t).await?)];
    for r in recipes {
        edits.extend(cat.op(r.op_key).await?.map(CatalogEdit::Op));
        edits.push(CatalogEdit::Recipe(r.clone()));
    }
    Ok(edits)
}

impl Catalog {
    /// The row of table `t`.
    pub async fn table_row(&self, t: TableId) -> Result<Table> {
        let q = fg_model::record::Query {
            filter: Some("id = ?".into()),
            binds: vec![t.0.into()],
            ..Default::default()
        };
        self.rows::<Table>(q).await?.pop().ok_or_else(|| fg_model::Error::NotFound(format!("table {}", t.0)))
    }

    /// The `fg.ops` row of op `key`.
    pub async fn op(&self, key: fg_model::ids::Key) -> Result<Option<fg_model::fleet::Op>> {
        let sql = "SELECT * FROM ops WHERE op_key = $1";
        crate::catalog::on!(self, p => sqlx::query_as(sql).bind(key).fetch_optional(p).await).ctx("catalog")
    }

    /// The edit renaming table `old` (commit it); the new name must be free.
    pub async fn renamed(&self, old: &str, new: &str) -> Result<(TableId, CatalogEdit)> {
        if self.table_id(new).await?.is_some() {
            return Err(fg_model::Error::Invalid(format!("table {new:?} exists")));
        }
        let t =
            self.table_id(old).await?.ok_or_else(|| fg_model::Error::NotFound(format!("table {old:?}")))?;
        Ok((t, CatalogEdit::Table(Table { name: new.to_owned(), ..self.table_row(t).await? })))
    }

    /// The edit defining unstored view `name` (commit it): its row holds `definition`
    /// (`sql::Unstored`), and it has no versions.
    pub async fn viewed(&self, name: &str, definition: String) -> Result<(TableId, CatalogEdit)> {
        let t = self.table(name, fg_model::record::TableKind::View).await?;
        Ok((t, CatalogEdit::Table(Table { definition: Some(definition), ..self.table_row(t).await? })))
    }

    /// The edit dropping table `name` (commit it): its row stays a tombstone, keeping ids and history.
    /// An unstored view that reads it refuses.
    pub async fn dropped(&self, name: &str) -> Result<(TableId, CatalogEdit)> {
        let t =
            self.table_id(name).await?.ok_or_else(|| fg_model::Error::NotFound(format!("table {name:?}")))?;
        for v in self.tables().await? {
            let def =
                v.definition.as_deref().and_then(|d| serde_json::from_str::<crate::sql::Unstored>(d).ok());
            if def.is_some_and(|d| d.reads.contains(name)) {
                return Err(fg_model::Error::Invalid(format!("table {name:?} is read by view {:?}", v.name)));
            }
        }
        let row = Table { dropped: Some(crate::catalog::now()), ..self.table_row(t).await? };
        Ok((t, CatalogEdit::Table(row)))
    }
}

/// The catalog rows of version `p` over the fragments before it (`prev`) and the highest `_pos`
/// block its new rows use, or `None` when one of its files is missing.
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
        let (id, rows, version, table_id) = (FileId(f.id), f.physical_rows.unwrap_or(0) as u64, to, p.table);
        let (column_name, op_key, value_type, extra) = (None, None, None, "[]".to_owned());
        let (fragment, tail_start, tail_end, retired) = (id, 0, 0, None);
        files.push(File {
            table_id,
            id,
            fragment,
            column_name,
            op_key,
            value_type,
            version,
            rows,
            tail_start,
            tail_end,
            size,
            retired,
            extra,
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

/// Raises `seen[name]` to `id`.
fn raise(seen: &mut BTreeMap<String, u64>, name: &str, id: Option<u64>) {
    if let Some(id) = id {
        let max = seen.entry(name.to_owned()).or_insert(id);
        *max = id.max(*max);
    }
}

/// Re-adopts the rounds the catalog `cat` (just restored) misses; returns how many.
pub async fn reconcile(store: &Store, cat: &Catalog) -> Result<u64> {
    let (mut heads, mut prev, mut rounds) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::<u64, Round>::new());
    let (mut stale, mut seen) = (vec![], BTreeMap::new());
    let known: BTreeSet<u64> = cat.tables().await?.iter().map(|t| t.id.0).collect();
    let mut logged = BTreeSet::new(); // tables the edit log creates
    let from = crate::snapshot::counter(cat, "edits").await?;
    let mut ids = vec![];
    for id in &known {
        ids.push((TableId(*id), cat.head_row(TableId(*id)).await?.map(|h| (h.version, h.lance))));
    }
    // Every table's versions past its head and its head manifest: the known tables' read with the
    // edit log and the `tables/` LIST, the tables only that LIST finds after it.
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
    let dirs = listed.common_prefixes.iter().filter_map(|p| p.filename()?.parse::<u64>().ok());
    let new: Vec<_> = dirs
        .filter(|d| !known.contains(d))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|d| (TableId(d), None))
        .collect();
    found.extend(futures::future::try_join_all(new.iter().copied().map(read)).await?);
    ids.extend(new);
    let mut tables: Vec<_> = ids.into_iter().zip(found).collect();
    tables.sort_by_key(|((t, _), _)| t.0); // in id order, as before the split
    for ((t, head), (mut all, fragments)) in tables {
        let id = &t.0;
        raise(&mut seen, "tables", Some(t.0));
        for p in &all {
            let ids = p.manifest.fragments.iter().map(|f| f.id);
            raise(&mut seen, "files", ids.chain(p.manifest.max_fragment_id.map(u64::from)).max());
            raise(&mut seen, "rounds", p.round);
            raise(&mut seen, "jobs", p.job.map(|j| j.0));
        }
        // A table made after the snapshot is created again by its first manifest's edits;
        // without them it is an orphan: its ids are reserved, its data not adopted.
        let created =
            all.first().is_some_and(|p| p.edits.iter().any(|e| matches!(e.1, CatalogEdit::Table(_))));
        if !known.contains(id) && !created && !logged.contains(id) {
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
    for (name, max) in seen {
        crate::snapshot::raise(cat, &name, max + 1).await?;
    }
    Ok(adopted)
}

/// A round's trace: the manifests it wrote and its object in the edit log.
#[derive(Default)]
struct Round {
    written: Vec<Past>,
    logged: Vec<(TableId, CatalogEdit)>,
}

/// Commits round `r` if the store holds all of it; `true` when it stops adoption instead.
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
    let mut record = RoundRecord { round, ..Default::default() };
    record.edits = logged.clone();
    record.edits.extend(r.iter().flat_map(|p| p.edits.iter().cloned()));
    let mut moved = BTreeMap::new();
    for p in r {
        let from = heads[&p.table].map(|h| h.0);
        let to = match from {
            Some(v) => v + 1,
            None => {
                // A new table's versions continue its name's: its row goes first to find them.
                let row = p
                    .edits
                    .iter()
                    .find_map(|e| if let (_, CatalogEdit::Table(r)) = e { Some(r) } else { None });
                if cat.put(&row.into_iter().cloned().collect::<Vec<_>>()).await.is_err() {
                    return Ok(true);
                }
                cat.first_version(p.table).await?
            }
        };
        let Some(a) = adopt(store, p, &prev[&p.table], to).await? else { return Ok(true) };
        raise(seen, &crate::tables::block_counter(p.table), a.block.map(|b| b as u64));
        let kind = match (p.job, a.files.is_empty() && a.gone.is_empty() && !p.edits.is_empty()) {
            (_, true) => VersionKind::System,
            (Some(_), false) => VersionKind::Job,
            (None, false) => VersionKind::Edit,
        };
        let (rows, lance) = (a.files.iter().map(|f| f.rows).sum(), Some(p.version));
        let (table, job, files, coverage) = (p.table, p.job, a.files, vec![]);
        record.advances.push(Advance { table, from, to, lance, kind, rows, job, files, coverage });
        record.retired.extend(a.gone.into_iter().map(|f| (p.table, f)));
        moved.insert(p.table, (to, p.version, p.manifest.fragments.to_vec()));
    }
    if cat.commit(&record).await.is_err() {
        return Ok(true); // e.g. a replayed name clashes: stop here rather than adopt out of order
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
