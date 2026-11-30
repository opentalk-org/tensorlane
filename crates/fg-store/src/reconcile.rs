//! Re-adopting the rounds a restored snapshot missed (O-D11). A round leaves two traces in the
//! store: the Lance manifests it wrote, tagged `fg.round` / `fg.job` (`fg.tables`: how many), and,
//! for advances without a manifest (cell-only, O-D1), a round log `_catalog/rounds/<round>.json`
//! that `log_round` writes before the catalog commit. `reconcile` adopts them in round order, a
//! round at a time, once a HEAD finds every file the round added. A missing file, a round whose
//! manifests did not all land, or a manifest without a round stops adoption there: each Lance
//! version past the reconciled head is rewritten with the head's content (removed when the table
//! has no head) and the later logs are deleted, so the next commit builds on the head. Then every
//! counter rises past the ids it saw in the store (data files are named by their id).
//!
//! Not recovered: chains, links, values and packs of lost rounds; the catalog rows of tables
//! created after the snapshot (their directories are orphaned, their ids never reused). Files
//! adopted from manifests carry no op key, coverage or key-map tail until compaction.

use crate::Ctx;
use crate::catalog::{Advance, Catalog, RoundRecord, on};
use crate::objstore::Store;
use crate::tables::{self, file_path, open, read_columns};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{File, VersionKind};
use fg_model::{Error, Result};
use futures::TryStreamExt;
use lance::table::format::{Fragment, Manifest};
use lance_table::io::commit::{ManifestNamingScheme, write_manifest_file_to_path};
use lance_table::io::manifest::read_manifest;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sqlx::{query, query_scalar};
use std::collections::{BTreeMap, BTreeSet};

const LOGS: &str = "_catalog/rounds";

fn log_path(round: u64) -> Path {
    Path::from(format!("{LOGS}/{round:020}.json"))
}

/// Records the advances of `round` that write no Lance manifest, so `reconcile` can re-adopt
/// them: one PUT, before the catalog commit, like a manifest write. No-op for other rounds.
pub async fn log_round(store: &Store, round: &RoundRecord) -> Result<()> {
    let cells: Vec<&Advance> = round.advances.iter().filter(|a| a.lance.is_none()).collect();
    if cells.is_empty() {
        return Ok(());
    }
    store.put(&log_path(round.round), serde_json::to_vec(&cells).ctx("round log")?.into()).await
}

/// The logged rounds, by round number.
async fn logs(store: &Store) -> Result<BTreeMap<u64, Path>> {
    let listed: Vec<_> = store.lance().inner.list(Some(&Path::from(LOGS))).try_collect().await.ctx("logs")?;
    let round = |p: &Path| p.filename()?.strip_suffix(".json")?.parse().ok();
    Ok(listed.into_iter().filter_map(|m| Some((round(&m.location)?, m.location))).collect())
}

/// Deletes the round logs a snapshot holding rounds up to `covered` makes redundant.
pub(crate) async fn forget_logs(store: &Store, covered: u64) -> Result<()> {
    let done = logs(store).await?.into_iter().filter(|(r, _)| *r <= covered).map(|(_, p)| p);
    store.delete(done.collect()).await
}

/// A Lance version of `table` past its catalog head, with what its manifest records.
struct Past {
    table: TableId,
    version: u64,
    round: Option<u64>,
    /// `fg.tables`: how many tables the round wrote a manifest for, when recorded.
    tables: Option<usize>,
    job: Option<JobId>,
    manifest: Manifest,
}

fn manifest_path(store: &Store, t: TableId, v: u64) -> Path {
    ManifestNamingScheme::V2.manifest_path(&Path::from(store.table_path(t)), v)
}

/// Every Lance version of `t` after `from`, in order.
async fn past(store: &Store, t: TableId, from: u64) -> Result<Vec<Past>> {
    let mut out = vec![];
    for version in from + 1.. {
        let path = manifest_path(store, t, version);
        if store.head(&path).await?.is_none() {
            return Ok(out);
        }
        let manifest = read_manifest(store.lance(), &path, None).await.ctx("manifest")?;
        let meta = |k: &str| manifest.table_metadata.get(k).map(String::as_str);
        let round = meta("fg.round").and_then(|r| r.parse().ok());
        let (tables, job) =
            (meta("fg.tables").and_then(|n| n.parse().ok()), meta("fg.job").and_then(|j| j.parse().ok()));
        out.push(Past { table: t, version, round, tables, job, manifest });
    }
    unreachable!("versions are finite")
}

/// What the store shows of a round: its manifests and its logged advances.
#[derive(Default)]
struct Round {
    manifests: Vec<Past>,
    logged: Vec<Advance>,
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
    let listed = store.lance().inner.list_with_delimiter(Some(&Path::from("tables"))).await.ctx("tables")?;
    let dirs = listed.common_prefixes.iter().filter_map(|p| p.filename()?.parse::<u64>().ok());
    for id in dirs.collect::<BTreeSet<_>>().union(&known) {
        let t = TableId(*id);
        raise(&mut seen, "tables", Some(t.0));
        let head =
            if known.contains(id) { cat.head_row(t).await?.map(|h| (h.version, h.lance)) } else { None };
        let lance = head.map_or(0, |h| h.1);
        let mut all = past(store, t, lance).await?;
        for p in &all {
            let ids = p.manifest.fragments.iter().map(|f| f.id);
            raise(&mut seen, "files", ids.chain(p.manifest.max_fragment_id.map(u64::from)).max());
            raise(&mut seen, "rounds", p.round);
            raise(&mut seen, "jobs", p.job.map(|j| j.0));
        }
        if !known.contains(id) {
            continue; // an orphan: its ids are reserved, its data is not adopted
        }
        let fragments = match lance {
            0 => vec![],
            v => store.manifest(t, v).await?.fragments.to_vec(),
        };
        let cut = all.iter().position(|p| p.round.is_none()).unwrap_or(all.len());
        stale.extend(all.iter().skip(cut).map(|p| (t, p.version)));
        for p in all.drain(..cut) {
            rounds.entry(p.round.expect("before the cut")).or_default().manifests.push(p);
        }
        heads.insert(t, head);
        prev.insert(t, fragments);
    }
    let sql = "SELECT count(*) FROM versions WHERE round = $1";
    let mut dropped_logs = vec![];
    for (round, path) in logs(store).await? {
        let held: i64 = on!(cat, p => query_scalar(sql).bind(round as i64).fetch_one(p).await).ctx("logs")?;
        if held > 0 {
            continue;
        }
        let size = store.head(&path).await?.ok_or_else(|| Error::NotFound(path.to_string()))?;
        let logged: Vec<Advance> =
            serde_json::from_slice(&store.get(&path, 0..size).await?).ctx("round log")?;
        raise(&mut seen, "rounds", Some(round));
        for a in &logged {
            raise(&mut seen, "jobs", a.job.map(|j| j.0));
            raise(&mut seen, "files", a.files.iter().map(|f| f.id.0).max());
        }
        rounds.entry(round).or_default().logged = logged;
        dropped_logs.push((round, path));
    }
    let (mut adopted, mut stopped) = (0, None);
    for (round, r) in rounds {
        if stopped.is_none() && adopt_round(store, cat, round, &r, &mut heads, &mut prev, &mut seen).await? {
            stopped = Some(round);
        }
        if stopped.is_some() {
            stale.extend(r.manifests.iter().map(|p| (p.table, p.version)));
        } else {
            adopted += 1;
        }
    }
    let later = dropped_logs.into_iter().filter(|(r, _)| stopped.is_some_and(|s| *r >= s));
    store.delete(later.map(|(_, p)| p).collect()).await?;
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
    let sql = "INSERT INTO counters (name, next) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE
        SET next = CASE WHEN counters.next < excluded.next THEN excluded.next ELSE counters.next END";
    for (name, max) in seen {
        let next = i64::try_from(max + 1).expect("ids fit i64");
        on!(cat, p => query(sql).bind(name).bind(next).execute(p).await.map(drop)).ctx("reconcile")?;
    }
    Ok(adopted)
}

/// Commits round `r` if the store holds all of it; `true` when it stops adoption instead.
async fn adopt_round(
    store: &Store,
    cat: &Catalog,
    round: u64,
    r: &Round,
    heads: &mut BTreeMap<TableId, Option<(u64, u64)>>,
    prev: &mut BTreeMap<TableId, Vec<Fragment>>,
    seen: &mut BTreeMap<String, u64>,
) -> Result<bool> {
    if r.manifests.iter().any(|p| p.tables.is_some_and(|n| n != r.manifests.len())) {
        return Ok(true);
    }
    let mut record = RoundRecord { round, ..Default::default() };
    let mut moved = BTreeMap::new();
    for p in &r.manifests {
        let from = heads[&p.table].map(|h| h.0);
        let to = from.map_or(1, |v| v + 1);
        let Some(a) = adopt(store, p, &prev[&p.table], to).await? else { return Ok(true) };
        raise(seen, &format!("blocks/{}", p.table.0), a.block.map(|b| b as u64));
        let kind = if p.job.is_some() { VersionKind::Job } else { VersionKind::Edit };
        let (rows, lance) = (a.files.iter().map(|f| f.rows).sum(), Some(p.version));
        let (table, job, files, coverage) = (p.table, p.job, a.files, vec![]);
        record.advances.push(Advance { table, from, to, lance, kind, rows, job, files, coverage });
        record.retired.extend(a.gone.into_iter().map(|f| (p.table, f)));
        moved.insert(p.table, (to, p.version, p.manifest.fragments.to_vec()));
    }
    for a in &r.logged {
        let Some(head) = heads.get(&a.table) else { return Ok(true) };
        for f in &a.files {
            if store.head(&file_path(store, a.table, &format!("c{}", f.id.0))).await?.is_none() {
                return Ok(true);
            }
        }
        let from = moved.get(&a.table).map(|m| m.0).or(head.map(|h| h.0));
        let to = from.map_or(1, |v| v + 1);
        let files = a.files.iter().map(|f| File { version: to, ..f.clone() }).collect();
        record.advances.push(Advance { from, to, files, ..a.clone() });
        let lance = head.map_or(0, |h| h.1);
        moved.entry(a.table).and_modify(|m| m.0 = to).or_insert((to, lance, prev[&a.table].clone()));
    }
    cat.commit(&record).await?;
    for (t, (to, lance, fragments)) in moved {
        heads.insert(t, Some((to, lance)));
        prev.insert(t, fragments);
    }
    Ok(false)
}

#[cfg(test)]
#[path = "tests/reconcile.rs"]
mod tests;
