//! Reads across a table's Lance versions: the version under a catalog version, rows by address or
//! after a position, and changes between versions (deleted rows, added fragments, moved columns).

use crate::Ctx;
use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::overlay::{OverlayTable, PLAIN};
use arrow_array::{BooleanArray, RecordBatch, cast::AsArray};
use fg_model::ids::{FileId, JobId, Pos, RowAddr, TableId};
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use lance::deps::datafusion::prelude::SessionContext;
use lance_core::utils::deletion::DeletionVector;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The Lance version under catalog version `v` of `t` (O-D1; older versions are their own), and the
/// job of each version that committed a fragment live at `v` (`_job`).
pub(crate) async fn lance_version(catalog: &Catalog, t: TableId, v: u64) -> Result<(u64, Jobs)> {
    let sql = "SELECT version, lance, job FROM versions WHERE table_id = $1 AND (version = $2
        OR job IS NOT NULL AND version IN (SELECT version FROM files WHERE table_id = $1 AND id = fragment
        AND version <= $2 AND (retired IS NULL OR retired > $2)))";
    let rows = crate::catalog::on!(catalog, p => {
        sqlx::query_as::<_, (i64, i64, Option<JobId>)>(sql).bind(t).bind(v as i64).fetch_all(p).await
    });
    let rows = rows.ctx("catalog")?;
    let lance = rows.iter().find(|r| r.0 as u64 == v).map(|r| r.1 as u64).filter(|l| *l > 0);
    Ok((lance.unwrap_or(v), rows.into_iter().filter_map(|(v, _, job)| Some((v as u64, job?))).collect()))
}

/// The version `v` names among table `name`'s: a number, a job's last, or a call's read (its job's
/// input committed last by the call's start). `Err(gone)` names none: `gone` when it was collected.
pub(crate) async fn named(catalog: &Catalog, t: TableId, name: &str, v: &str) -> Result<Result<u64, bool>> {
    let mut call = v.strip_prefix("call-").unwrap_or_default().split('-');
    let (job, started) =
        match (v.parse::<u64>(), v.parse::<JobId>(), call.next().map(str::parse), call.nth(1)) {
            (Ok(n), ..) => {
                let sql = "SELECT (SELECT count(*) FROM versions WHERE table_id = $1 AND version = $2),
                    coalesce(max(version), 0) FROM versions WHERE table_id = $1";
                let (has, latest) = crate::catalog::on!(catalog, p => {
                    sqlx::query_as::<_, (i64, i64)>(sql).bind(t).bind(n as i64).fetch_one(p).await
                })
                .ctx("catalog")?;
                return Ok(if has > 0 { Ok(n) } else { Err((1..=latest as u64).contains(&n)) });
            }
            (_, Ok(job), ..) => {
                let sql = "SELECT max(version) FROM versions WHERE table_id = $1 AND job = $2";
                let got = crate::catalog::on!(catalog, p => {
                    sqlx::query_as::<_, (Option<i64>,)>(sql).bind(t).bind(job).fetch_one(p).await
                })
                .ctx("catalog")?;
                match got.0 {
                    Some(v) => return Ok(Ok(v as u64)),
                    None => (job, None),
                }
            }
            (.., Some(Ok(job)), Some(started)) => (JobId(job), started.parse::<i64>().ok()),
            _ => return Ok(Err(false)),
        };
    let Some(record) = catalog.job(job).await? else { return Ok(Err(true)) };
    let Some(started) = started else { return Ok(Err(false)) };
    let inputs: Vec<serde_json::Value> = serde_json::from_str(&record.inputs).unwrap_or_default();
    let read: Vec<u64> =
        inputs.iter().filter(|i| i["table"] == name).filter_map(|i| i["version"].as_u64()).collect();
    let versions = catalog.versions(t).await?;
    let at = |n: u64| versions.iter().any(|r| r.version == n).then_some(n);
    let by_start = |n: &&u64| versions.iter().any(|r| r.version == **n && r.committed.0 <= started);
    Ok(read.iter().filter(by_start).max().or(read.iter().min()).map_or(Err(false), |&n| at(n).ok_or(true)))
}

/// The job that committed each version, for the versions that have one.
pub(crate) type Jobs = std::collections::BTreeMap<u64, JobId>;

/// The visible rows of `t` at its head with `_rowaddr`, data columns, in fragment order (literal sync).
pub async fn addressed(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let Some(v) = catalog.head(t).await? else { return Ok(futures::stream::empty().boxed()) };
    let ds = store.dataset(t, lance_version(catalog, t, v).await?.0).await?;
    let rows = ds.scan().with_row_address().try_into_stream().await.ctx("scan")?;
    Ok(rows.map_err(|e| Error::Failed(format!("scan: {e}"))).boxed())
}

/// Rows of `t` by address at Lance version `v`, in order, data `columns` only (Z-set −1, `by=`).
pub async fn take(
    store: &Store,
    t: TableId,
    v: u64,
    rows: &[RowAddr],
    columns: &[&str],
) -> Result<RecordBatch> {
    let ds = store.dataset(t, v).await?;
    // Small files are read whole by one GET (`local::read_small`): a later reader here reuses them.
    let taken = ds.manifest.fragments.iter().filter(|f| rows.iter().any(|a| a.file().0 == f.id));
    for d in taken.flat_map(|f| f.files.iter()) {
        if d.file_size_bytes.get().is_some_and(|n| n.get() <= 1 << 20) {
            let path = format!("{}/data/{}", store.table_path(t), d.path);
            store.local.read_whole(&object_store::path::Path::from(path));
        }
    }
    let projection = ds.schema().project(columns).ctx("take")?;
    let addrs: Vec<u64> = rows.iter().map(|a| u64::from(*a)).collect();
    ds.take_rows(&addrs, projection).await.ctx("take")
}

/// The rows of `t` at Lance version `v` after `after` in `_pos` order, data `columns` (with `_pos`,
/// and `_rowaddr` when asked): what a feed replays.
pub async fn scan_after(
    store: &Store,
    t: TableId,
    v: u64,
    after: Option<&Pos>,
    columns: &[&str],
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let ctx = SessionContext::new();
    let table = OverlayTable::new(store, t, Some(v), vec![], vec![], PLAIN).await?.with_addr();
    let mut columns: Vec<_> = columns.iter().map(|c| lance::deps::datafusion::prelude::col(*c)).collect();
    if !columns.iter().any(|c| c.schema_name().to_string() == "_pos") {
        columns.push(lance::deps::datafusion::prelude::col("_pos"));
    }
    let df = ctx.read_table(Arc::new(table)).ctx("scan")?.select(columns).ctx("scan")?;
    let df = df.sort_by(vec![lance::deps::datafusion::prelude::col("_pos")]).ctx("scan")?;
    let rows = df.execute_stream().await.ctx("scan")?.map_err(|e| Error::Failed(e.to_string()));
    let after = after.cloned();
    let later = move |b: RecordBatch| {
        let Some(after) = &after else { return Ok(b) };
        let pos = Pos::from_arrow(b.column_by_name("_pos").expect("selected").as_list::<i32>())?;
        let keep = BooleanArray::from_iter(pos.iter().map(|p| Some(p > after)));
        Ok(filter_record_batch(&b, &keep)?)
    };
    Ok(rows.and_then(move |b| futures::future::ready(later(b))).boxed())
}

/// What changed between two Lance versions (F4): deleted rows with address and `_pos`, and added
/// fragments. Cell runs are named by the catalog `files` (O-D1).
#[derive(Debug, Default)]
pub struct VersionDiff {
    pub deleted: Vec<(RowAddr, Pos)>,
    pub added: Vec<FileId>,
    /// Kept fragments' columns whose values now come from another field or data file, sorted.
    pub moved: Vec<(FileId, String)>,
}

/// `from` 0: the table had no version yet, so every fragment of `to` is added.
pub async fn version_diff(store: &Store, t: TableId, from: u64, to: u64) -> Result<VersionDiff> {
    let ids = |ds: &lance::Dataset| ds.fragments().iter().map(|f| f.id).collect::<Vec<_>>();
    if from == 0 {
        let added = ids(&store.dataset(t, to).await?).into_iter().map(FileId).collect();
        return Ok(VersionDiff { added, ..Default::default() });
    }
    let (old, new) = futures::try_join!(store.dataset(t, from), store.dataset(t, to))?;
    let (before, now) = (ids(&old), ids(&new));
    let added = now.iter().filter(|f| !before.contains(f)).map(|f| FileId(*f)).collect();
    let deleted = |dv: Option<Arc<DeletionVector>>| {
        dv.map(|dv| dv.to_sorted_iter().collect::<Vec<u32>>()).unwrap_or_default()
    };
    let gone = old.get_fragments().into_iter().map(|f| {
        let new = new.get_fragment(f.id());
        async move {
            let before = deleted(f.get_deletion_vector().await.ctx("diff")?);
            let after = match new {
                Some(g) => deleted(g.get_deletion_vector().await.ctx("diff")?),
                None => (0..f.physical_rows().await.ctx("diff")? as u32).collect(),
            };
            let addr = move |o: u32| u64::from(RowAddr::new(FileId(f.id() as u64), o));
            Ok::<_, Error>(after.into_iter().filter(move |o| before.binary_search(o).is_err()).map(addr))
        }
    });
    let gone: Vec<u64> = futures::future::try_join_all(gone).await?.into_iter().flatten().collect();
    let mut diff = VersionDiff { added, moved: moved(&old, &new), ..Default::default() };
    if !gone.is_empty() {
        let projection = old.schema().project(&["_pos"]).ctx("diff")?;
        let batch = old.take_rows(&gone, projection).await.ctx("diff")?;
        let pos = Pos::from_arrow(batch.column(0).as_list::<i32>())?;
        let addrs = gone.into_iter().map(|a| RowAddr::new(FileId(a >> 32), a as u32));
        diff.deleted = addrs.zip(pos).collect();
    }
    Ok(diff)
}

/// Each column of each fragment both versions hold whose field id or data file differs.
fn moved(old: &lance::Dataset, new: &lance::Dataset) -> Vec<(FileId, String)> {
    let source = |ds: &lance::Dataset, f: &lance::table::format::Fragment, name: &str| {
        let field = ds.schema().field(name)?;
        let file = f.files.iter().find(|d| d.fields.contains(&field.id))?;
        Some((field.id, file.path.clone()))
    };
    let names = |ds: &lance::Dataset| ds.schema().fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
    let names: BTreeSet<String> = names(old).into_iter().chain(names(new)).collect();
    let mut out = vec![];
    for f in old.manifest().fragments.iter() {
        let Some(g) = new.manifest().fragments.iter().find(|g| g.id == f.id) else { continue };
        let differs = names.iter().filter(|n| source(old, f, n) != source(new, g, n));
        out.extend(differs.map(|n| (FileId(f.id), n.clone())));
    }
    out
}
