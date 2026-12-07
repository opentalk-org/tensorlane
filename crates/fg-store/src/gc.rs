//! GC sweep and job drop: deletes unreferenced versions, files, manifests, deletion files, and marked packs.

use crate::blobs::{self, holds_blobs};
use crate::catalog::{Catalog, on};
use crate::objstore::Store;
use crate::tables::{self, file_path};
use crate::{Ctx, cellrun_io};
use arrow_array::{Array, cast::AsArray};
use fg_model::fleet::Pack;
use fg_model::ids::{FileId, JobId, Key, RowAddr, TableId};
use fg_model::record::{File, JobState::*, Table, TableKind, Version};
use fg_model::rpc::GcReport;
use fg_model::wire::PackFile;
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, future::try_join_all, stream};
use lance_table::io::deletion::deletion_file_path;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default)]
pub struct GcPlan {
    pub target: Option<String>,
    pub before: u64,
    pub pinned: Vec<JobId>,
    pub reading: Vec<(TableId, u64)>,
    pub grace: u64,
}
pub(crate) const MARK: &str = "gc.pack.";
const CHUNK: usize = 1 << 16;

async fn marks(c: &Catalog) -> Result<BTreeMap<u64, String>> {
    let q = "SELECT key, value FROM meta WHERE key LIKE 'gc.pack.%'";
    let rows: Vec<(String, String)> = on!(c, p => sqlx::query_as(q).fetch_all(p).await).ctx(&c.name)?;
    Ok(rows.into_iter().filter_map(|(k, v)| Some((k.strip_prefix(MARK)?.parse().ok()?, v))).collect())
}
fn remark(marked: &BTreeMap<u64, String>, unnamed: &[PackFile], dead: &[PackFile], now: u64) -> Vec<String> {
    let u: BTreeSet<u64> = unnamed.iter().map(|p| p.id.0).collect();
    let k = |id: &u64| format!("'{MARK}{id}'");
    let mut sql = vec![];
    for id in u.iter().filter(|id| !marked.contains_key(id)) {
        sql.push(format!(
            "INSERT INTO meta (key, value) VALUES ({},'{now}') ON CONFLICT (key) DO NOTHING",
            k(id)
        ));
    }
    let named: Vec<_> =
        marked.iter().filter(|(id, v)| *v != "gone" && !u.contains(id)).map(|(id, _)| k(id)).collect();
    if !named.is_empty() {
        sql.push(format!("DELETE FROM meta WHERE key IN ({})", named.join(",")));
    }
    if !dead.is_empty() {
        let (ids, keys): (Vec<u64>, Vec<String>) = dead.iter().map(|p| (p.id.0, k(&p.id.0))).unzip();
        sql.push(format!("DELETE FROM packs WHERE id IN ({})", list(ids.into_iter())));
        sql.push(format!("UPDATE meta SET value = 'gone' WHERE key IN ({})", keys.join(",")));
    }
    sql
}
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
fn list(ids: impl Iterator<Item = u64>) -> String {
    ids.map(|v| v.to_string()).collect::<Vec<_>>().join(",")
}
fn fname(f: &File) -> String {
    format!("{}{}", if f.id == f.fragment { "f" } else { "c" }, f.id.0)
}

pub async fn sweep(store: &Store, catalog: &Catalog, plan: &GcPlan) -> Result<GcReport> {
    let start = std::time::SystemTime::UNIX_EPOCH.elapsed().expect("after 1970").as_micros() as u64;
    let (marked, packs): (_, Vec<Pack>) = match plan.target {
        Some(_) => (BTreeMap::new(), vec![]),
        None => (
            marks(catalog).await?,
            on!(catalog, p => sqlx::query_as("SELECT * FROM packs").fetch_all(p).await).ctx(&catalog.name)?,
        ),
    };
    let tables: Vec<Table> =
        on!(catalog, p => sqlx::query_as("SELECT * FROM tables ORDER BY id").fetch_all(p).await)
            .ctx(&catalog.name)?;
    let (mut report, mut paths, mut forget) = (GcReport::default(), vec![], vec![]);
    for t in
        tables.iter().filter(|t| plan.target.as_ref().is_none_or(|n| *n == t.name && t.dropped.is_none()))
    {
        let versions = catalog.versions(t.id).await?;
        let gone = removable(t.id, &versions, plan, t.dropped.is_some());
        let kept: Vec<&Version> = versions.iter().filter(|v| !gone.contains(&v.version)).collect();
        let fs = files(catalog, Some(t.id)).await?;
        let cur: BTreeSet<String> = catalog.recipes(t.id).await?.into_iter().map(|r| r.column_name).collect();
        let cache = |f: &File| t.dropped.is_some() && f.id != f.fragment && f.retired.is_none();
        let drop = |f: &&File| {
            !cache(f) && f.id != f.fragment && f.column_name.as_ref().is_some_and(|c| !cur.contains(c))
        };
        if gone.is_empty() && !fs.iter().any(|f| drop(&f)) {
            continue;
        }
        let live = |f: &File, v: u64| f.version <= v && f.retired.is_none_or(|r| r as u64 > v);
        let unread = |f: &&File| !cache(f) && !kept.iter().any(|k| live(f, k.version));
        let mut dead: Vec<&File> = fs.iter().filter(|f| drop(f) || unread(f)).collect();
        let cols: BTreeSet<_> = fs.iter().filter(drop).filter_map(|f| f.column_name.as_deref()).collect();
        report.columns_dropped.extend(cols.into_iter().map(|c| format!("{}.{c}", t.name)));
        let held = referenced(store, catalog, &dead).await?;
        dead.retain(|f| !held.contains(&(f.table_id, f.id)));
        let lv = |v: &Version| if v.lance == 0 { v.version } else { v.lance };
        let lances: BTreeSet<u64> = kept.iter().map(|k| lv(k)).collect();
        let old: BTreeSet<u64> = versions
            .iter()
            .filter(|v| gone.contains(&v.version) && !lances.contains(&lv(v)))
            .map(lv)
            .collect();
        paths.extend(deletions(store, catalog, t.id, &old, &lances).await?);
        let del = |of: &str, w: String| format!("DELETE FROM {of} WHERE table_id = {} AND {w}", t.id.0);
        if !gone.is_empty() {
            forget.push(del("versions", format!("version IN ({})", list(gone.iter().copied()))));
        }
        if !dead.is_empty() {
            forget.push(del("files", format!("id IN ({})", list(dead.iter().map(|f| f.id.0)))));
        }
        report.versions_removed += gone.len() as u64;
        report.bytes_removed += dead.iter().map(|f| f.size).sum::<u64>();
        for f in dead.iter().filter(|f| !crate::ext_parquet::is_external(f)) {
            paths.push(file_path(store, t.id, &fname(f)));
        }
        let base = store.table_path(t.id);
        paths.extend(
            old.into_iter().map(|l| Path::from(format!("{base}/_versions/{}.manifest", u64::MAX - l))),
        );
    }
    transact(catalog, forget).await?;
    let unnamed = dead_packs(store, catalog, packs).await?;
    let expired = |p: &&PackFile| {
        marked.get(&p.id.0).and_then(|v| v.parse::<u64>().ok()).is_some_and(|t| t + plan.grace <= start)
    };
    let dead: Vec<PackFile> = unnamed.iter().filter(expired).cloned().collect();
    report.blobs_removed = try_join_all(dead.iter().map(|p| blobs::count(store, p))).await?.iter().sum();
    report.bytes_removed += dead.iter().map(|p| p.size).sum::<u64>();
    transact(catalog, remark(&marked, &unnamed, &dead, start)).await?;
    paths.extend(dead.iter().map(|p| blobs::pack_path(p.id)));
    store.delete(paths).await?;
    Ok(report)
}

pub async fn drop_job(store: &Store, catalog: &Catalog, job: JobId) -> Result<()> {
    let rec = catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("job {job}")))?;
    if matches!(rec.status, Queued | Running) {
        return Err(Error::Conflict(format!("job {job} is {:?}", rec.status)));
    }
    let mut history = vec![];
    for t in catalog.tables().await? {
        if t.kind == TableKind::System {
            history.push(t.id);
            continue;
        }
        let head = catalog.head(t.id).await?;
        let latest = catalog.versions(t.id).await?.into_iter().find(|v| Some(v.version) == head);
        let in_rec = catalog.recipes(t.id).await?.into_iter().any(|r| r.job == Some(job));
        if in_rec || latest.is_some_and(|v| v.job == Some(job)) {
            return Err(Error::Conflict(format!(
                "job {job} wrote the current version or recipe of table {}",
                t.name
            )));
        }
    }
    let jstr = job.to_string();
    for t in history {
        let (mut rows, mut deletes) = (tables::addressed(store, catalog, t).await?, vec![]);
        while let Some(b) = rows.try_next().await? {
            let (Some(jobs), Some(addrs)) = (b.column_by_name("job"), b.column_by_name("_rowaddr")) else {
                continue;
            };
            let (jobs, addrs) =
                (jobs.as_string::<i32>(), addrs.as_primitive::<arrow_array::types::UInt64Type>());
            let mine = (0..b.num_rows()).filter(|&i| jobs.is_valid(i) && jobs.value(i) == jstr.as_str());
            deletes.extend(mine.map(|i| RowAddr::new(FileId(addrs.value(i) >> 32), addrs.value(i) as u32)));
        }
        if !deletes.is_empty() {
            let ch = tables::Change { table: t, files: vec![], deletes, job: None };
            crate::commit::commit(store, catalog, &[ch]).await?;
        }
    }
    let stmts = vec![
        format!("DELETE FROM edges WHERE job = '{job}'"),
        format!("DELETE FROM jobs WHERE id = '{job}'"),
    ];
    transact(catalog, stmts).await
}

async fn files(c: &Catalog, t: Option<TableId>) -> Result<Vec<File>> {
    let q = t.map_or_else(
        || "SELECT * FROM files".into(),
        |t| format!("SELECT * FROM files WHERE table_id = {}", t.0),
    );
    on!(c, p => sqlx::query_as(sqlx::AssertSqlSafe(q)).fetch_all(p).await).ctx(&c.name)
}
pub(crate) fn deletion_counter(t: TableId) -> String {
    format!("deletions/{}", t.0)
}
pub(crate) fn names_deletion_files(m: &lance::table::format::Manifest) -> bool {
    m.fragments.iter().any(|f| f.deletion_file.as_ref().is_some_and(|d| d.inline.is_none()))
}
async fn deletions(
    s: &Store,
    c: &Catalog,
    t: TableId,
    old: &BTreeSet<u64>,
    kept: &BTreeSet<u64>,
) -> Result<Vec<Path>> {
    let below = crate::snapshot::counter(c, &deletion_counter(t)).await?;
    let old: Vec<u64> = old.range(..below).copied().collect();
    let near: BTreeSet<u64> = old
        .iter()
        .flat_map(|v| [kept.range(..v).next_back(), kept.range(v..).next()])
        .flatten()
        .copied()
        .collect();
    let base = Path::from(s.table_path(t));
    let named = |v: u64| {
        let base = base.clone();
        async move {
            let m = s.manifest(t, v).await?;
            let it = m.fragments.iter().filter_map(|f| Some((f.id, f.deletion_file.as_ref()?)));
            let out: Vec<String> = it
                .filter(|f| f.1.inline.is_none())
                .map(|f| deletion_file_path(&base, f.0, f.1).to_string())
                .collect();
            Ok::<_, Error>(out)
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

async fn dead_packs(s: &Store, c: &Catalog, packs: Vec<Pack>) -> Result<Vec<PackFile>> {
    if packs.is_empty() {
        return Ok(vec![]);
    }
    let pf = |p: Pack| PackFile { id: p.id, size: p.size, tail: p.tail_start..p.tail_end };
    let packs: Vec<PackFile> = packs.into_iter().map(pf).collect();
    let runs: Vec<_> = packs.iter().rev().map(blobs::run).collect();
    let (mut live, mut hashes) = (BTreeSet::new(), Vec::with_capacity(2 * CHUNK));
    let flush = async |live: &mut BTreeSet<FileId>, hashes: &mut Vec<Key>| {
        live.extend(blobs::locate(s, &runs, hashes).await?.into_iter().flatten().map(|x| x.pack));
        hashes.clear();
        Ok::<_, Error>(())
    };
    let fs = files(c, None).await?;
    let mut bf = stream::iter(fs.iter().map(|f| blob_cells(s, f)))
        .buffered(4)
        .try_filter_map(|b| async { Ok(b) })
        .boxed();
    while let Some(b) = bf.try_next().await? {
        b.columns().iter().try_for_each(|col| blobs::refs(col, &mut live, &mut hashes))?;
        if hashes.len() >= CHUNK {
            flush(&mut live, &mut hashes).await?;
        }
    }
    let named = "SELECT blob FROM \"values\" WHERE blob IS NOT NULL UNION SELECT state FROM links WHERE state IS NOT NULL UNION SELECT ir FROM jobs UNION SELECT bundle FROM jobs WHERE bundle IS NOT NULL";
    on!(c, p => {
        let mut rows = sqlx::query_scalar::<_, String>(named).fetch(p);
        while let Some(h) = rows.try_next().await.ctx("catalog")? {
            if h.len() == 64 {
                hashes.push(blobs::key(&h)?);
            }
            if hashes.len() >= CHUNK {
                flush(&mut live, &mut hashes).await?;
            }
        }
        Ok::<_, Error>(())
    })?;
    flush(&mut live, &mut hashes).await?;
    Ok(packs.into_iter().filter(|p| !live.contains(&p.id)).collect())
}
async fn blob_cells(s: &Store, f: &File) -> Result<Option<arrow_array::RecordBatch>> {
    let typed = |t: &str| crate::schema::field_of("", Some(t)).is_ok_and(|c| holds_blobs(c.data_type()));
    if f.id != f.fragment && !f.value_type.as_deref().is_some_and(typed) {
        return Ok(None);
    }
    let reader = tables::open(s, &file_path(s, f.table_id, &fname(f)), f.size).await?;
    let schema = arrow_schema::Schema::from(reader.schema().as_ref());
    let names: Vec<_> =
        schema.fields().iter().filter(|c| holds_blobs(c.data_type())).map(|c| c.name().as_str()).collect();
    if names.is_empty() { Ok(None) } else { tables::read_columns(&reader, &names).await.map(Some) }
}
async fn referenced(s: &Store, c: &Catalog, dead: &[&File]) -> Result<BTreeSet<(TableId, FileId)>> {
    let ops: BTreeSet<_> = dead.iter().filter_map(|f| f.op_key).collect();
    if ops.is_empty() {
        return Ok(BTreeSet::new());
    }
    let runs = c.cell_runs(&ops.into_iter().collect::<Vec<_>>()).await?;
    let gone: BTreeSet<_> = dead.iter().map(|f| (f.table_id, f.id)).collect();
    let live = runs.iter().filter(|f| f.column_name.is_some() && !gone.contains(&(f.table_id, f.id)));
    let refs = try_join_all(live.map(|f| cellrun_io::refs(s, f))).await?;
    Ok(refs.into_iter().flatten().filter(|r| gone.contains(r)).collect())
}
async fn transact(c: &Catalog, stmts: Vec<String>) -> Result<()> {
    if stmts.is_empty() {
        return Ok(());
    }
    on!(c, p => {
        let mut tx = p.begin().await.ctx("catalog")?;
        for q in stmts {
            sqlx::query(sqlx::AssertSqlSafe(q)).execute(&mut *tx).await.ctx("catalog")?;
        }
        tx.commit().await.ctx("catalog")
    })
}

#[cfg(test)]
#[path = "tests/gc.rs"]
mod tests;
