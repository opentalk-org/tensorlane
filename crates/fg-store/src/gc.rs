//! The GC sweep. The coordinator decides what must stay (`GcPlan`); the sweep finds the versions
//! that may go (`removable`), the files no kept version holds, and deletes them by path: the
//! catalog names every committed file and pack, so nothing is listed (requests.md D8).
//! - A cell run that a kept run references for its hits stays, since the value lives only there.
//! - A Lance manifest goes when no kept version reads it; a deletion file when neither kept
//!   neighbour of a removed manifest names it (a deletion file lives over a contiguous run of
//!   versions, so its nearest kept versions are the only ones that can).
//! - A whole sweep (no target) also removes the packs no kept file, value, link state or job
//!   names: located cells point at their pack, the others are located by hash.
//!
//! Catalog rows go first, in one transaction, then the objects in DeleteObjects calls of 1,000
//! keys; a crash between the two leaves unreferenced objects, never rows naming missing files.

use crate::Ctx;
use crate::blobs::{self, holds_blobs};
use crate::catalog::{Catalog, on};
use crate::cellrun_io;
use crate::objstore::Store;
use crate::tables::{self, file_path};
use fg_model::Result;
use fg_model::fleet::Pack;
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{File, Version};
use fg_model::rpc::GcReport;
use fg_model::wire::PackFile;
use futures::future::try_join_all;
use futures::{StreamExt, TryStreamExt, stream};
use lance_table::io::deletion::deletion_file_path;
use object_store::path::Path;
use std::collections::BTreeSet;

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
}

/// The versions of `t` (oldest first) that may go: not the latest, older than the retention
/// window, not written by a pinned job and read by nothing.
pub fn removable(t: TableId, versions: &[Version], plan: &GcPlan) -> Vec<u64> {
    let latest = versions.iter().map(|v| v.version).max();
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
    // Packs first: a pack listed here committed with the files that name it.
    let packs: Vec<Pack> = match plan.target {
        Some(_) => vec![],
        None => on!(catalog, p => sqlx::query_as("SELECT * FROM packs").fetch_all(p).await).ctx("catalog")?,
    };
    let tables = catalog.tables().await?;
    let tables = tables.iter().filter(|t| plan.target.as_ref().is_none_or(|n| *n == t.name));
    let (mut report, mut paths, mut forget) = (GcReport::default(), vec![], vec![]);
    for t in tables {
        let versions = catalog.versions(t.id).await?;
        let gone = removable(t.id, &versions, plan);
        if gone.is_empty() {
            continue;
        }
        let kept: Vec<&Version> = versions.iter().filter(|v| !gone.contains(&v.version)).collect();
        let files = files(catalog, Some(t.id)).await?;
        let mut dead: Vec<&File> =
            files.iter().filter(|f| !kept.iter().any(|k| live_at(f, k.version))).collect();
        let held = referenced(store, catalog, &dead).await?;
        dead.retain(|f| !held.contains(&(f.table_id, f.id)));
        let lance = |v: &Version| if v.lance == 0 { v.version } else { v.lance };
        let lances: BTreeSet<u64> = kept.iter().map(|k| lance(k)).collect();
        let old = versions.iter().filter(|v| gone.contains(&v.version) && !lances.contains(&lance(v)));
        let old: BTreeSet<u64> = old.map(lance).collect();
        paths.extend(deletions(store, t.id, &old, &lances).await?);
        forget.push(format!(
            "DELETE FROM versions WHERE table_id = {} AND version IN ({})",
            t.id.0,
            list(gone.iter().copied())
        ));
        if !dead.is_empty() {
            forget.push(format!(
                "DELETE FROM files WHERE table_id = {} AND id IN ({})",
                t.id.0,
                list(dead.iter().map(|f| f.id.0))
            ));
        }
        report.versions_removed += gone.len() as u64;
        report.bytes_removed += dead.iter().map(|f| f.size).sum::<u64>();
        let name = |f: &File| format!("{}{}", if f.id == f.fragment { "f" } else { "c" }, f.id.0);
        paths.extend(dead.iter().map(|f| file_path(store, t.id, &name(f))));
        paths.extend(old.into_iter().map(|l| manifest(store, t.id, l)));
    }
    transact(catalog, forget).await?;
    let dead = dead_packs(store, catalog, packs).await?;
    let counts = try_join_all(dead.iter().map(|p| blobs::count(store, p))).await?;
    report.blobs_removed = counts.iter().sum();
    report.bytes_removed += dead.iter().map(|p| p.size).sum::<u64>();
    if !dead.is_empty() {
        transact(
            catalog,
            vec![format!("DELETE FROM packs WHERE id IN ({})", list(dead.iter().map(|p| p.id.0)))],
        )
        .await?;
    }
    paths.extend(dead.iter().map(|p| blobs::pack_path(p.id)));
    store.delete(paths).await?;
    Ok(report)
}

async fn files(catalog: &Catalog, t: Option<TableId>) -> Result<Vec<File>> {
    let sql = match t {
        Some(t) => format!("SELECT * FROM files WHERE table_id = {}", t.0),
        None => "SELECT * FROM files".to_owned(),
    };
    on!(catalog, p => sqlx::query_as(sqlx::AssertSqlSafe(sql)).fetch_all(p).await).ctx("catalog")
}

/// The deletion files of removed Lance versions `old` that no kept neighbour (in `kept`) names.
async fn deletions(
    store: &Store,
    t: TableId,
    old: &BTreeSet<u64>,
    kept: &BTreeSet<u64>,
) -> Result<Vec<Path>> {
    let near = old.iter().flat_map(|v| [kept.range(..v).next_back(), kept.range(v..).next()]).flatten();
    let near: BTreeSet<u64> = near.copied().collect();
    let base = Path::from(store.table_path(t));
    let named = |v: u64| {
        let base = base.clone();
        async move {
            let m = store.manifest(t, v).await?;
            let named = m
                .fragments
                .iter()
                .filter_map(|f| Some(deletion_file_path(&base, f.id, f.deletion_file.as_ref()?)));
            Ok::<_, fg_model::Error>(named.map(|p| p.to_string()).collect::<Vec<_>>())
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

/// The packs among `packs` that nothing kept names.
async fn dead_packs(store: &Store, catalog: &Catalog, packs: Vec<Pack>) -> Result<Vec<PackFile>> {
    if packs.is_empty() {
        return Ok(vec![]);
    }
    let (mut live, mut hashes) = (BTreeSet::new(), BTreeSet::new());
    let files = files(catalog, None).await?;
    let blob_files = stream::iter(files.iter().map(|f| blob_cells(store, f))).buffer_unordered(16);
    let mut blob_files = blob_files.try_filter_map(|b| async move { Ok(b) }).boxed();
    while let Some(batch) = blob_files.try_next().await? {
        batch.columns().iter().for_each(|c| blobs::refs(c, &mut live, &mut hashes));
    }
    let named = "SELECT blob FROM \"values\" UNION SELECT state FROM links WHERE state IS NOT NULL UNION SELECT ir FROM jobs";
    let named: Vec<String> =
        on!(catalog, p => sqlx::query_scalar(named).fetch_all(p).await).ctx("catalog")?;
    hashes.extend(named.into_iter().filter(|h| h.len() == 64));
    let packs: Vec<PackFile> = packs
        .into_iter()
        .map(|p| PackFile { id: p.id, size: p.size, tail: p.tail_start..p.tail_end })
        .collect();
    let mut runs: Vec<_> = packs.iter().map(blobs::run).collect();
    runs.reverse();
    let keys = hashes.iter().map(|h| blobs::key(h)).collect::<Result<Vec<_>>>()?;
    live.extend(blobs::locate(store, &runs, &keys).await?.into_iter().flatten().map(|s| s.pack));
    Ok(packs.into_iter().filter(|p| !live.contains(&p.id)).collect())
}

/// The columns of `f` that can hold blob cells, or `None` when it has none.
async fn blob_cells(store: &Store, f: &File) -> Result<Option<arrow_array::RecordBatch>> {
    if f.id != f.fragment && !f.value_type.as_deref().is_some_and(|t| t.contains("FixedSizeBinary(16)")) {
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
    let live = runs.iter().filter(|f| !gone.contains(&(f.table_id, f.id)));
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
