//! Lance version lookup, addressed scans, point takes, position-ordered replay, and version diffs.

use crate::Ctx;
use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::overlay::{OverlayTable, PLAIN};
use arrow_array::{BooleanArray, RecordBatch, cast::AsArray};
use fg_model::ids::{FileId, JobId, Pos, RowAddr, TableId};
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::deps::datafusion::arrow::compute::filter_record_batch;
use lance::deps::datafusion::prelude::{SessionContext, col};
use lance_core::utils::deletion::DeletionVector;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) async fn lance_version(
    catalog: &Catalog,
    t: TableId,
    v: u64,
    files: &[fg_model::record::File],
) -> Result<(u64, Jobs)> {
    let mut vs: BTreeSet<u64> = files.iter().filter(|f| f.id == f.fragment).map(|f| f.version).collect();
    vs.insert(v);
    let vs: Vec<i64> = vs.into_iter().map(|n| n as i64).collect();
    let mut rows = Vec::with_capacity(vs.len());
    for chunk in vs.chunks(500) {
        let ph = (2..2 + chunk.len()).map(|i| format!("${i}")).collect::<Vec<_>>().join(",");
        let sql =
            format!("SELECT version, lance, job FROM versions WHERE table_id = $1 AND version IN ({ph})");
        let got = crate::catalog::on!(catalog, p => {
            let q = sqlx::query_as::<_, (i64, i64, Option<JobId>)>(sqlx::AssertSqlSafe(sql.clone())).bind(t);
            chunk.iter().fold(q, |q, &n| q.bind(n)).fetch_all(p).await
        });
        rows.extend(got.ctx("catalog")?);
    }
    let lance = rows.iter().find(|r| r.0 as u64 == v).map(|r| r.1 as u64).filter(|l| *l > 0);
    Ok((lance.unwrap_or(v), rows.into_iter().filter_map(|(v, _, job)| Some((v as u64, job?))).collect()))
}

pub(crate) async fn named(catalog: &Catalog, t: TableId, name: &str, v: &str) -> Result<Result<u64, bool>> {
    let mut call = v.strip_prefix("call-").unwrap_or_default().split('-');
    let tagged = match (v.parse::<u64>(), v.parse::<JobId>()) {
        (Err(_), Err(_)) if !v.starts_with("call-") => catalog.tag_job(v).await?,
        _ => None,
    };
    let (job, started) =
        match (v.parse::<u64>(), v.parse::<JobId>(), tagged, call.next().map(str::parse), call.nth(1)) {
            (Ok(n), ..) => {
                let sql = "SELECT (SELECT count(*) FROM versions WHERE table_id = $1 AND version = $2),
                coalesce(max(version), 0) FROM versions WHERE table_id = $1";
                let (has, latest) = crate::catalog::on!(catalog, p => {
                    sqlx::query_as::<_, (i64, i64)>(sql).bind(t).bind(n as i64).fetch_one(p).await
                })
                .ctx("catalog")?;
                return Ok(if has > 0 { Ok(n) } else { Err((1..=latest as u64).contains(&n)) });
            }
            (_, Ok(job), ..) | (_, _, Some(job), ..) => {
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
    let Some(started) = started else {
        let wrote = record
            .ir
            .as_deref()
            .and_then(|ir| fg_logic::ir::GraphSpec::decode(ir.as_bytes()).ok())
            .is_some_and(|g| g.nodes.keys().any(|n| n.table() == Some(name)));
        return Ok(Err(wrote));
    };
    let inputs: Vec<serde_json::Value> = serde_json::from_str(&record.inputs).unwrap_or_default();
    let read: Vec<u64> =
        inputs.iter().filter(|i| i["table"] == name).filter_map(|i| i["version"].as_u64()).collect();
    let versions = catalog.versions(t).await?;
    let at = |n: u64| versions.iter().any(|r| r.version == n).then_some(n);
    let by_start = |n: &&u64| versions.iter().any(|r| r.version == **n && r.committed.0 <= started);
    Ok(read.iter().filter(by_start).max().or(read.iter().min()).map_or(Err(false), |&n| at(n).ok_or(true)))
}

pub(crate) type Jobs = BTreeMap<u64, JobId>;

pub async fn addressed(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let Some(v) = catalog.head(t).await? else { return Ok(futures::stream::empty().boxed()) };
    let ds = store.dataset(t, catalog.lance_version(t, v).await?.filter(|&l| l > 0).unwrap_or(v)).await?;
    let rows = ds.scan().with_row_address().try_into_stream().await.ctx("scan")?;
    Ok(rows.map_err(|e| Error::Failed(format!("scan: {e}"))).boxed())
}

pub async fn take(
    store: &Store,
    t: TableId,
    v: u64,
    rows: &[RowAddr],
    columns: &[&str],
) -> Result<RecordBatch> {
    let ds = store.dataset(t, v).await?;
    for d in ds
        .manifest
        .fragments
        .iter()
        .filter(|f| rows.iter().any(|a| a.file().0 == f.id))
        .flat_map(|f| f.files.iter())
    {
        if d.file_size_bytes.get().is_some_and(|n| n.get() <= 1 << 20) {
            let p = format!("{}/data/{}", store.table_path(t), d.path);
            store.local.read_whole(&object_store::path::Path::from(p));
        }
    }
    let projection = ds.schema().project(columns).ctx("take")?;
    let addrs: Vec<u64> = rows.iter().map(|a| u64::from(*a)).collect();
    ds.take_rows(&addrs, projection).await.ctx("take")
}

pub async fn scan_after(
    store: &Store,
    t: TableId,
    v: u64,
    after: Option<&Pos>,
    columns: &[&str],
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let table = OverlayTable::new(store, t, Some(v), vec![], vec![], PLAIN).await?.with_addr();
    let mut cols: Vec<_> = columns.iter().map(|c| col(*c)).collect();
    if !cols.iter().any(|c| c.schema_name().to_string() == "_pos") {
        cols.push(col("_pos"));
    }
    let df = SessionContext::new()
        .read_table(Arc::new(table))
        .ctx("scan")?
        .select(cols)
        .ctx("scan")?
        .sort_by(vec![col("_pos")])
        .ctx("scan")?;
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

#[derive(Debug, Default)]
pub struct VersionDiff {
    pub deleted: Vec<(RowAddr, Pos)>,
    pub added: Vec<FileId>,
    pub moved: Vec<(FileId, String)>,
}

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
        let batch = old.take_rows(&gone, old.schema().project(&["_pos"]).ctx("diff")?).await.ctx("diff")?;
        let pos = Pos::from_arrow(batch.column(0).as_list::<i32>())?;
        diff.deleted = gone.into_iter().map(|a| RowAddr::new(FileId(a >> 32), a as u32)).zip(pos).collect();
    }
    Ok(diff)
}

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
        out.extend(
            names
                .iter()
                .filter(|n| source(old, f, n) != source(new, g, n))
                .map(|n| (FileId(f.id), n.clone())),
        );
    }
    out
}
