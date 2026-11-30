//! The GC sweep. The coordinator decides what must stay (`GcPlan`); the sweep finds the versions
//! that may go (`removable`), the files no kept version holds, and deletes them by path: the
//! catalog names every committed file, so nothing is listed (requests.md D8). A cell run that a
//! kept run references for its hits stays, since the value lives only there. Catalog rows go
//! first, in one transaction per table, then the objects in DeleteObjects calls of 1,000 keys; a
//! crash between the two leaves unreferenced objects, never rows naming missing files.

use crate::Ctx;
use crate::catalog::{Catalog, on};
use crate::cellrun_io;
use crate::objstore::Store;
use crate::tables::file_path;
use fg_model::Result;
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{File, Version};
use fg_model::rpc::GcReport;
use futures::future::try_join_all;
use object_store::path::Path;
use std::collections::BTreeSet;

/// What a sweep keeps, decided by the coordinator.
#[derive(Clone, Debug, Default)]
pub struct GcPlan {
    /// One table by name, or every table.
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

pub async fn sweep(store: &Store, catalog: &Catalog, plan: &GcPlan) -> Result<GcReport> {
    let tables = catalog.tables().await?;
    let tables = tables.iter().filter(|t| plan.target.as_ref().is_none_or(|n| *n == t.name));
    let mut report = GcReport::default();
    let mut paths = vec![];
    for t in tables {
        let versions = catalog.versions(t.id).await?;
        let gone = removable(t.id, &versions, plan);
        if gone.is_empty() {
            continue;
        }
        let kept: Vec<&Version> = versions.iter().filter(|v| !gone.contains(&v.version)).collect();
        let sql = "SELECT * FROM files WHERE table_id = $1";
        let files: Vec<File> =
            on!(catalog, p => sqlx::query_as(sql).bind(t.id).fetch_all(p).await).ctx("catalog")?;
        let mut dead: Vec<&File> =
            files.iter().filter(|f| !kept.iter().any(|k| live_at(f, k.version))).collect();
        let held = referenced(store, catalog, &dead).await?;
        dead.retain(|f| !held.contains(&(f.table_id, f.id)));
        let lance = |v: &Version| if v.lance == 0 { v.version } else { v.lance };
        let lances: BTreeSet<u64> = kept.iter().map(|k| lance(k)).collect();
        let old = versions.iter().filter(|v| gone.contains(&v.version) && !lances.contains(&lance(v)));
        let old: BTreeSet<u64> = old.map(lance).collect();
        forget(catalog, t.id, &gone, &dead.iter().map(|f| f.id).collect::<Vec<_>>()).await?;
        report.versions_removed += gone.len() as u64;
        report.bytes_removed += dead.iter().map(|f| f.size).sum::<u64>();
        let name = |f: &File| format!("{}{}", if f.id == f.fragment { "f" } else { "c" }, f.id.0);
        paths.extend(dead.iter().map(|f| file_path(store, t.id, &name(f))));
        paths.extend(old.into_iter().map(|l| manifest(store, t.id, l)));
    }
    store.delete(paths).await?;
    Ok(report)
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

/// Removes the rows of versions `gone` and files `dead` of `t` in one transaction.
async fn forget(catalog: &Catalog, t: TableId, gone: &[u64], dead: &[FileId]) -> Result<()> {
    let list = |n: &mut dyn Iterator<Item = u64>| n.map(|v| v.to_string()).collect::<Vec<_>>().join(",");
    let versions = format!(
        "DELETE FROM versions WHERE table_id = $1 AND version IN ({})",
        list(&mut gone.iter().copied())
    );
    let files =
        format!("DELETE FROM files WHERE table_id = $1 AND id IN ({})", list(&mut dead.iter().map(|f| f.0)));
    let statements: Vec<String> = [(versions, gone.is_empty()), (files, dead.is_empty())]
        .into_iter()
        .filter(|(_, none)| !none)
        .map(|(q, _)| q)
        .collect();
    on!(catalog, p => {
        let mut tx = p.begin().await.ctx("catalog")?;
        for q in statements {
            sqlx::query(sqlx::AssertSqlSafe(q)).bind(t).execute(&mut *tx).await.ctx("catalog")?;
        }
        tx.commit().await.ctx("catalog")
    })
}

#[cfg(test)]
#[path = "tests/gc.rs"]
mod tests;
