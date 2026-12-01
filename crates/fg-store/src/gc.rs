//! The GC sweep. The coordinator decides what must stay (`GcPlan`); the sweep finds the versions
//! that may go (`removable`), the files no kept version holds, and deletes them by path: the
//! catalog names every committed file and pack, so nothing is listed (requests.md D8).
//! - A cell run that a kept run references for its hits stays, since the value lives only there.
//! - A Lance manifest goes when no kept version reads it; a deletion file when neither kept
//!   neighbour of a removed manifest names it (a deletion file lives over a contiguous run of
//!   versions, so its nearest kept versions are the only ones that can).
//! - A whole sweep (no target) also removes the packs no kept file, value, link state or job
//!   names: located cells point at their pack, the others are located by hash. A writer that
//!   reuses a pack names it in its round (`RoundRecord.packs`), so a pack is first marked
//!   (`MARK`), and goes in a later sweep only when it is still unnamed and its mark is older than
//!   the lease deadline; a round that names a marked pack fails and its writer uploads again.
//!
//! Catalog rows go first, in one transaction, then the objects in DeleteObjects calls of 1,000
//! keys; a crash between the two leaves unreferenced objects, never rows naming missing files.

use crate::Ctx;
use crate::blobs::{self, holds_blobs};
use crate::catalog::{Catalog, on};
use crate::cellrun_io;
use crate::objstore::Store;
use crate::tables::{self, file_path};
use arrow_array::{Array, cast::AsArray};
use fg_model::Result;
use fg_model::fleet::Pack;
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::record::{File, Version};
use fg_model::rpc::GcReport;
use fg_model::wire::PackFile;
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt, stream};
use lance_table::io::deletion::deletion_file_path;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// What a sweep keeps, decided by the coordinator.
#[derive(Clone, Debug, Default)]
pub struct GcPlan {
    /// One table by name, or every table (and then blob packs too).
    pub target: Option<String>,
    /// Versions committed at or after this time (µs) stay: now − `FG_RETENTION`.
    pub before: u64,
    /// Jobs whose versions stay (`Pin`).
    pub pinned: Vec<JobId>,
    /// Versions still read: running jobs' inputs, open leases, cursors and stored views.
    pub reading: Vec<(TableId, u64)>,
    /// The lease deadline (µs): a pack goes only this long after a sweep marked it unnamed.
    pub grace: u64,
}

/// A pack's mark in `meta`: `gc.pack.<id>` → the time (µs) a sweep found it unnamed, or `gone`.
/// A round that names a marked pack fails (`commit_with`), so a mark older than any lease means
/// no writer can still name it.
pub(crate) const MARK: &str = "gc.pack.";

async fn marks(catalog: &Catalog) -> Result<BTreeMap<u64, String>> {
    let sql = "SELECT key, value FROM meta WHERE key LIKE 'gc.pack.%'";
    let rows: Vec<(String, String)> =
        on!(catalog, p => sqlx::query_as(sql).fetch_all(p).await).ctx("catalog")?;
    Ok(rows.into_iter().filter_map(|(k, v)| Some((k.strip_prefix(MARK)?.parse().ok()?, v))).collect())
}

/// The statements that mark newly unnamed packs, unmark named ones, and forget `dead` (gone).
fn remark(marked: &BTreeMap<u64, String>, unnamed: &[PackFile], dead: &[PackFile], now: u64) -> Vec<String> {
    let unnamed: BTreeSet<u64> = unnamed.iter().map(|p| p.id.0).collect();
    let key = |id: &u64| format!("'{MARK}{id}'");
    let fresh = unnamed.iter().filter(|id| !marked.contains_key(id));
    let mut sql: Vec<String> = fresh
        .map(|id| {
            format!(
                "INSERT INTO meta (key, value) VALUES ({}, '{now}') ON CONFLICT (key) DO NOTHING",
                key(id)
            )
        })
        .collect();
    let named: Vec<String> = marked
        .iter()
        .filter(|(id, v)| *v != "gone" && !unnamed.contains(id))
        .map(|(id, _)| key(id))
        .collect();
    if !named.is_empty() {
        sql.push(format!("DELETE FROM meta WHERE key IN ({})", named.join(",")));
    }
    if !dead.is_empty() {
        let (ids, keys): (Vec<u64>, Vec<String>) = dead.iter().map(|p| (p.id.0, key(&p.id.0))).unzip();
        sql.push(format!("DELETE FROM packs WHERE id IN ({})", list(ids.into_iter())));
        sql.push(format!("UPDATE meta SET value = 'gone' WHERE key IN ({})", keys.join(",")));
    }
    sql
}

/// The versions of `t` (oldest first) that may go: not the latest, older than the retention
/// window, not written by a pinned job and read by nothing. A dropped table keeps no latest.
pub fn removable(t: TableId, versions: &[Version], plan: &GcPlan, dropped: bool) -> Vec<u64> {
    let latest = versions.iter().map(|v| v.version).max().filter(|_| !dropped);
    let stays = |v: &Version| {
        Some(v.version) == latest
            || v.committed.0 >= plan.before as i64
            || v.job.is_some_and(|j| plan.pinned.contains(&j))
            || plan.reading.contains(&(t, v.version))
    };
    versions.iter().filter(|v| !stays(v)).map(|v| v.version).collect()
}

/// Whether `f` is in the table at version `v`.
fn live_at(f: &File, v: u64) -> bool {
    f.version <= v && f.retired.is_none_or(|r| r as u64 > v)
}

fn manifest(store: &Store, t: TableId, lance: u64) -> Path {
    Path::from(format!("{}/_versions/{}.manifest", store.table_path(t), u64::MAX - lance))
}

fn list(ids: impl Iterator<Item = u64>) -> String {
    ids.map(|v| v.to_string()).collect::<Vec<_>>().join(",")
}

pub async fn sweep(store: &Store, catalog: &Catalog, plan: &GcPlan) -> Result<GcReport> {
    // Marks, then packs: a pack listed here committed with the files that name it.
    let start = std::time::SystemTime::UNIX_EPOCH.elapsed().expect("after 1970").as_micros() as u64;
    let (marked, packs): (_, Vec<Pack>) = match plan.target {
        Some(_) => (BTreeMap::new(), vec![]),
        None => {
            let marked = marks(catalog).await?;
            let sql = "SELECT * FROM packs";
            (marked, on!(catalog, p => sqlx::query_as(sql).fetch_all(p).await).ctx("catalog")?)
        }
    };
    // Dropped tables too: their versions stay readable only until retention.
    let all = "SELECT * FROM tables ORDER BY id";
    let tables: Vec<fg_model::record::Table> =
        on!(catalog, p => sqlx::query_as(all).fetch_all(p).await).ctx("catalog")?;
    let named = |t: &&fg_model::record::Table| {
        plan.target.as_ref().is_none_or(|n| *n == t.name && t.dropped.is_none())
    };
    let tables = tables.iter().filter(named);
    let (mut report, mut paths, mut forget) = (GcReport::default(), vec![], vec![]);
    for t in tables {
        let versions = catalog.versions(t.id).await?;
        let gone = removable(t.id, &versions, plan, t.dropped.is_some());
        let kept: Vec<&Version> = versions.iter().filter(|v| !gone.contains(&v.version)).collect();
        let files = files(catalog, Some(t.id)).await?;
        // A removed column's cell runs go with any version; a dropped table's unretired ones are
        // cache entries, gone with `drop cache:<op>`.
        let current: BTreeSet<String> =
            catalog.recipes(t.id).await?.into_iter().map(|r| r.column_name).collect();
        let cache = |f: &File| t.dropped.is_some() && f.id != f.fragment && f.retired.is_none();
        let removed = |c: &String| !current.contains(c);
        let dropped =
            |f: &&File| !cache(f) && f.id != f.fragment && f.column_name.as_ref().is_some_and(removed);
        if gone.is_empty() && !files.iter().any(|f| dropped(&f)) {
            continue;
        }
        let unread = |f: &&File| !cache(f) && !kept.iter().any(|k| live_at(f, k.version));
        let mut dead: Vec<&File> = files.iter().filter(|f| dropped(f) || unread(f)).collect();
        let columns: BTreeSet<&str> =
            files.iter().filter(dropped).filter_map(|f| f.column_name.as_deref()).collect();
        report.columns_dropped.extend(columns.into_iter().map(|c| format!("{}.{c}", t.name)));
        let held = referenced(store, catalog, &dead).await?;
        dead.retain(|f| !held.contains(&(f.table_id, f.id)));
        let lance = |v: &Version| if v.lance == 0 { v.version } else { v.lance };
        let lances: BTreeSet<u64> = kept.iter().map(|k| lance(k)).collect();
        let old = versions.iter().filter(|v| gone.contains(&v.version) && !lances.contains(&lance(v)));
        let old: BTreeSet<u64> = old.map(lance).collect();
        paths.extend(deletions(store, catalog, t.id, &old, &lances).await?);
        let delete = |of: &str, w: String| format!("DELETE FROM {of} WHERE table_id = {} AND {w}", t.id.0);
        if !gone.is_empty() {
            forget.push(delete("versions", format!("version IN ({})", list(gone.iter().copied()))));
        }
        if !dead.is_empty() {
            forget.push(delete("files", format!("id IN ({})", list(dead.iter().map(|f| f.id.0)))));
        }
        report.versions_removed += gone.len() as u64;
        report.bytes_removed += dead.iter().map(|f| f.size).sum::<u64>();
        let name = |f: &File| format!("{}{}", if f.id == f.fragment { "f" } else { "c" }, f.id.0);
        paths.extend(dead.iter().map(|f| file_path(store, t.id, &name(f))));
        paths.extend(old.into_iter().map(|l| manifest(store, t.id, l)));
    }
    transact(catalog, forget).await?;
    // An unnamed pack goes once a mark older than the lease deadline stands for it.
    let unnamed = dead_packs(store, catalog, packs).await?;
    let old = |p: &&PackFile| {
        marked.get(&p.id.0).and_then(|v| v.parse::<u64>().ok()).is_some_and(|at| at + plan.grace <= start)
    };
    let dead: Vec<PackFile> = unnamed.iter().filter(old).cloned().collect();
    let counts = try_join_all(dead.iter().map(|p| blobs::count(store, p))).await?;
    report.blobs_removed = counts.iter().sum();
    report.bytes_removed += dead.iter().map(|p| p.size).sum::<u64>();
    transact(catalog, remark(&marked, &unnamed, &dead, start)).await?;
    paths.extend(dead.iter().map(|p| blobs::pack_path(p.id)));
    store.delete(paths).await?;
    Ok(report)
}

/// Drops job `job`'s history: its record (graph, code, options), its edges and its rows of the
/// history datasets (`fg.calls`, `fg.logs`, `fg.errors`). Its versions stay, by number, until a
/// sweep; by job they are gone. Fails while it is queued or running, or while a table's latest
/// version or a current recipe comes from it.
pub async fn drop_job(store: &Store, catalog: &Catalog, job: JobId) -> Result<()> {
    use fg_model::{Error, record::JobState::*, record::TableKind};
    let record = catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("job {job}")))?;
    if matches!(record.status, Queued | Running) {
        return Err(Error::Conflict(format!("job {job} is {:?}", record.status)));
    }
    let mut history = vec![];
    for t in catalog.tables().await? {
        if t.kind == TableKind::System {
            history.push(t.id);
            continue;
        }
        let head = catalog.head(t.id).await?;
        let latest = catalog.versions(t.id).await?.into_iter().find(|v| Some(v.version) == head);
        let defines = catalog.recipes(t.id).await?.into_iter().any(|r| r.job == Some(job));
        if defines || latest.is_some_and(|v| v.job == Some(job)) {
            let what = format!("job {job} wrote the current version or recipe of table {}", t.name);
            return Err(Error::Conflict(what));
        }
    }
    for t in history {
        let mut rows = tables::addressed(store, catalog, t).await?;
        let mut deletes = vec![];
        while let Some(b) = rows.try_next().await? {
            let (Some(jobs), Some(addrs)) = (b.column_by_name("job"), b.column_by_name("_rowaddr")) else {
                continue;
            };
            let (jobs, addrs) =
                (jobs.as_string::<i32>(), addrs.as_primitive::<arrow_array::types::UInt64Type>());
            let mine = (0..b.num_rows()).filter(|i| jobs.is_valid(*i) && jobs.value(*i) == job.to_string());
            deletes.extend(
                mine.map(|i| {
                    fg_model::ids::RowAddr::new(FileId(addrs.value(i) >> 32), addrs.value(i) as u32)
                }),
            );
        }
        if !deletes.is_empty() {
            crate::commit::commit(
                store,
                catalog,
                &[tables::Change { table: t, files: vec![], deletes, job: None }],
            )
            .await?;
        }
    }
    transact(
        catalog,
        vec![
            format!("DELETE FROM edges WHERE job = '{job}'"),
            format!("DELETE FROM jobs WHERE id = '{job}'"),
        ],
    )
    .await
}

async fn files(catalog: &Catalog, t: Option<TableId>) -> Result<Vec<File>> {
    let sql = match t {
        Some(t) => format!("SELECT * FROM files WHERE table_id = {}", t.0),
        None => "SELECT * FROM files".to_owned(),
    };
    on!(catalog, p => sqlx::query_as(sqlx::AssertSqlSafe(sql)).fetch_all(p).await).ctx("catalog")
}

/// Raised past each Lance version of `t` whose manifest names a deletion file (`stage`, `reconcile`).
pub(crate) fn deletion_counter(t: TableId) -> String {
    format!("deletions/{}", t.0)
}

/// Whether `m` names a deletion file: a vector held inline in the manifest has none.
pub(crate) fn names_deletion_files(m: &lance::table::format::Manifest) -> bool {
    m.fragments.iter().any(|f| f.deletion_file.as_ref().is_some_and(|d| d.inline.is_none()))
}

/// The deletion files of removed Lance versions `old` that no kept neighbour (in `kept`) names.
/// Versions from the table's `deletion_counter` on name none: their manifests are not read.
async fn deletions(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    old: &BTreeSet<u64>,
    kept: &BTreeSet<u64>,
) -> Result<Vec<Path>> {
    let below = crate::snapshot::counter(catalog, &deletion_counter(t)).await?;
    let old: Vec<u64> = old.range(..below).copied().collect();
    let near = old.iter().flat_map(|v| [kept.range(..v).next_back(), kept.range(v..).next()]).flatten();
    let near: BTreeSet<u64> = near.copied().collect();
    let base = Path::from(store.table_path(t));
    let named = |v: u64| {
        let base = base.clone();
        async move {
            let m = store.manifest(t, v).await?;
            let files = m.fragments.iter().filter_map(|f| Some((f.id, f.deletion_file.as_ref()?)));
            let files = files.filter(|f| f.1.inline.is_none()).map(|f| deletion_file_path(&base, f.0, f.1));
            Ok::<_, fg_model::Error>(files.map(|p| p.to_string()).collect::<Vec<_>>())
        }
    };
    let (gone, stay) = futures::try_join!(
        try_join_all(old.iter().map(|v| named(*v))),
        try_join_all(near.iter().map(|v| named(*v)))
    )?;
    let stay: BTreeSet<String> = stay.into_iter().flatten().collect();
    let gone: BTreeSet<String> = gone.into_iter().flatten().filter(|p| !stay.contains(p)).collect();
    Ok(gone.into_iter().map(Path::from).collect())
}

/// Hashes a sweep locates at once: their keys stream through one reused buffer of this many
/// (no allocation per hash), so its memory is O(chunk + packs), whatever the number of cells.
const CHUNK: usize = 1 << 16;

/// The packs among `packs` that nothing kept names. Blob cells name their pack (`at`) or only
/// their hash; the hashes are located a chunk at a time, keeping only the pack ids they hit.
async fn dead_packs(store: &Store, catalog: &Catalog, packs: Vec<Pack>) -> Result<Vec<PackFile>> {
    if packs.is_empty() {
        return Ok(vec![]);
    }
    let packs: Vec<PackFile> = packs
        .into_iter()
        .map(|p| PackFile { id: p.id, size: p.size, tail: p.tail_start..p.tail_end })
        .collect();
    let mut runs: Vec<_> = packs.iter().map(blobs::run).collect();
    runs.reverse();
    let (mut live, mut hashes) = (BTreeSet::new(), Vec::with_capacity(2 * CHUNK));
    let flush = async |live: &mut BTreeSet<FileId>, hashes: &mut Vec<Key>| {
        live.extend(blobs::locate(store, &runs, hashes).await?.into_iter().flatten().map(|s| s.pack));
        hashes.clear();
        Ok::<_, fg_model::Error>(())
    };
    let files = files(catalog, None).await?;
    let blob_files = stream::iter(files.iter().map(|f| blob_cells(store, f))).buffered(4);
    let mut blob_files = blob_files.try_filter_map(|b| async move { Ok(b) }).boxed();
    while let Some(batch) = blob_files.try_next().await? {
        batch.columns().iter().try_for_each(|c| blobs::refs(c, &mut live, &mut hashes))?;
        if hashes.len() >= CHUNK {
            flush(&mut live, &mut hashes).await?;
        }
    }
    let named = "SELECT blob FROM \"values\" WHERE blob IS NOT NULL UNION SELECT state FROM links WHERE state IS NOT NULL UNION SELECT ir FROM jobs UNION SELECT bundle FROM jobs WHERE bundle IS NOT NULL";
    on!(catalog, p => {
        let mut rows = sqlx::query_scalar::<_, String>(named).fetch(p);
        while let Some(h) = rows.try_next().await.ctx("catalog")? {
            if h.len() == 64 {
                hashes.push(blobs::key(&h)?);
            }
            if hashes.len() >= CHUNK {
                flush(&mut live, &mut hashes).await?;
            }
        }
        Ok::<_, fg_model::Error>(())
    })?;
    flush(&mut live, &mut hashes).await?;
    Ok(packs.into_iter().filter(|p| !live.contains(&p.id)).collect())
}

/// The columns of `f` that can hold blob cells, or `None` when it has none.
async fn blob_cells(store: &Store, f: &File) -> Result<Option<arrow_array::RecordBatch>> {
    let typed = |t: &str| crate::schema::field_of("", Some(t)).is_ok_and(|c| holds_blobs(c.data_type()));
    if f.id != f.fragment && !f.value_type.as_deref().is_some_and(typed) {
        return Ok(None);
    }
    let name = format!("{}{}", if f.id == f.fragment { "f" } else { "c" }, f.id.0);
    let reader = tables::open(store, &file_path(store, f.table_id, &name), f.size).await?;
    let schema = arrow_schema::Schema::from(reader.schema().as_ref());
    let names: Vec<&str> =
        schema.fields().iter().filter(|c| holds_blobs(c.data_type())).map(|c| c.name().as_str()).collect();
    if names.is_empty() {
        return Ok(None);
    }
    tables::read_columns(&reader, &names).await.map(Some)
}

/// The dead cell runs that live runs of the same op keys reference for their hits.
async fn referenced(store: &Store, catalog: &Catalog, dead: &[&File]) -> Result<BTreeSet<(TableId, FileId)>> {
    let ops: BTreeSet<_> = dead.iter().filter_map(|f| f.op_key).collect();
    if ops.is_empty() {
        return Ok(BTreeSet::new());
    }
    let runs = catalog.cell_runs(&ops.into_iter().collect::<Vec<_>>()).await?;
    let gone: BTreeSet<(TableId, FileId)> = dead.iter().map(|f| (f.table_id, f.id)).collect();
    let live = runs.iter().filter(|f| f.column_name.is_some() && !gone.contains(&(f.table_id, f.id)));
    let refs = try_join_all(live.map(|f| cellrun_io::refs(store, f))).await?;
    Ok(refs.into_iter().flatten().filter(|r| gone.contains(r)).collect())
}

/// Runs `statements` in one transaction; none is a no-op.
async fn transact(catalog: &Catalog, statements: Vec<String>) -> Result<()> {
    if statements.is_empty() {
        return Ok(());
    }
    on!(catalog, p => {
        let mut tx = p.begin().await.ctx("catalog")?;
        for q in statements {
            sqlx::query(sqlx::AssertSqlSafe(q)).execute(&mut *tx).await.ctx("catalog")?;
        }
        tx.commit().await.ctx("catalog")
    })
}

#[cfg(test)]
#[path = "tests/gc.rs"]
mod tests;
