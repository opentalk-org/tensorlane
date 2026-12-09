//! Value-Edge GC, compaction, keep-reads, index helpers, placement, and snapshot log adapters.

use crate::catalog::Catalog;
use crate::catalog_put::CatalogEdit;
use crate::tables::{FileRef, Reinsert, file_edge_path, file_group_key, ref_group_key, write_indexed};
use arrow_schema::DataType;
use fg_model::fleet::Op;
use fg_model::formats::Loc;
use fg_model::ids::{FileId, JobId, Key, RowAddr, TableId};
use fg_model::record::{File, Query, Recipe};
use fg_model::rpc::GcReport;
use fg_model::{Error, Result};
use fg_store::compact as store_compact;
use fg_store::objstore::Store;
#[cfg(test)]
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::ops::Range;

// -- Index helpers -----------------------------------------------------------

pub(crate) mod index {
    use super::*;

    pub(crate) fn indexable(dt: &DataType) -> Result<()> {
        match dt {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Boolean => Ok(()),
            _ => Err(Error::Invalid(format!("column type {dt} is not indexable"))),
        }
    }

    pub(crate) fn has_run(file: &File, col: &str) -> bool {
        let Ok(runs) = serde_json::from_str::<Vec<fg_model::wire::TailRun>>(&file.extra) else {
            return false;
        };
        runs.iter().any(|r| matches!(&r.map, fg_model::part::MapKind::Index { column, .. } if column == col))
    }
}

// -- Keep helpers ------------------------------------------------------------

pub(crate) mod keep {
    use super::*;

    pub(crate) fn reads(col: &str, fragment: FileId, recipes: &[Recipe], files: &[File]) -> String {
        let args = recipes.iter().find(|r| r.column_name == col).map(|r| &r.args.0[..]).unwrap_or(&[]);
        if !args.iter().any(|a| recipes.iter().any(|r| r.column_name == *a)) {
            return format!("f{}", fragment.0);
        }
        let mut parts = vec![format!("f{}", fragment.0)];
        let mut cells: Vec<u64> = files
            .iter()
            .filter(|f| {
                f.fragment == fragment
                    && f.id != f.fragment
                    && f.retired.is_none()
                    && f.column_name.as_deref().is_some_and(|c| args.iter().any(|a| a == c))
            })
            .filter(|f| {
                let c = f.column_name.as_deref().unwrap();
                recipes.iter().find(|r| r.column_name == c).is_none_or(|r| Some(r.op_key) == f.op_key)
            })
            .map(|f| f.id.0)
            .collect();
        cells.sort_unstable();
        cells.dedup();
        parts.extend(cells.into_iter().map(|id| format!("c{id}")));
        parts.join(",")
    }

    pub(crate) async fn declared(catalog: &Catalog, recipes: &[Recipe]) -> Result<Vec<(String, String)>> {
        if recipes.is_empty() {
            return Ok(vec![]);
        }
        let ops = catalog.rows::<Op>(Query::default()).await?;
        let by_key: BTreeMap<Key, String> =
            ops.into_iter().filter_map(|o| Some((o.op_key, o.returns?))).collect();
        let mut out = Vec::new();
        for r in recipes {
            if let Some(ret) = by_key.get(&r.op_key) {
                out.push((r.column_name.clone(), ret.clone()));
            }
        }
        Ok(out)
    }
}

// -- Compaction helpers ------------------------------------------------------

pub(crate) mod compact {
    use super::*;
    use arrow_array::Array;

    #[derive(Clone, Debug, Default)]
    pub(crate) struct Moves {
        pub(crate) map: BTreeMap<RowAddr, RowAddr>,
    }

    impl Moves {
        pub(crate) fn locs(&self, rows: &[Loc]) -> Vec<Loc> {
            rows.iter()
                .map(|l| {
                    let from = RowAddr::new(l.file, l.row);
                    match self.map.get(&from) {
                        Some(&to) => Loc { file: to.file(), row: u64::from(to) as u32, n: l.n },
                        None => *l,
                    }
                })
                .collect()
        }
    }

    pub(crate) fn plan(files: &[File], min_rows: u64) -> Vec<Vec<FileId>> {
        let small: Vec<FileId> = files
            .iter()
            .filter(|f| f.id == f.fragment && f.retired.is_none() && (min_rows == 0 || f.rows < min_rows))
            .map(|f| f.id)
            .collect();
        if small.len() < 2 { vec![] } else { vec![small] }
    }

    #[cfg(test)]
    #[derive(Default)]
    pub(crate) struct Compacted {
        pub(crate) written: Vec<FileRef>,
    }

    #[cfg(test)]
    pub(crate) async fn compact(
        store: &Store,
        table: TableId,
        _v: u64,
        files: &[File],
        mut ids: Range<u64>,
        index: &[String],
    ) -> Result<Compacted> {
        let frags: Vec<&File> = files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).collect();
        if frags.is_empty() {
            return Ok(Compacted::default());
        }
        let mut bs = Vec::with_capacity(frags.len());
        for f in frags {
            bs.push(crate::tables::read_fragment_file(store, f).await?);
        }
        let merged = concat_batches(&bs[0].schema(), &bs)?;
        let id =
            FileId(ids.next().ok_or_else(|| Error::Invalid("compaction needs an output file id".into()))?);
        Ok(Compacted { written: vec![write_indexed(store, table, id, &merged, index).await?] })
    }

    pub(crate) async fn reinsert_files(
        store: &Store,
        _catalog: &Catalog,
        mut edit: Reinsert,
    ) -> Result<Vec<FileRef>> {
        const CHUNK: usize = 50_000;
        if edit.rows.num_rows() <= CHUNK {
            let id =
                FileId(edit.ids.next().ok_or_else(|| Error::Invalid("reinsert out of file ids".into()))?);
            return Ok(vec![write_indexed(store, edit.table, id, &edit.rows, &edit.index).await?]);
        }
        let mut out = Vec::with_capacity(edit.rows.num_rows().div_ceil(CHUNK));
        for offset in (0..edit.rows.num_rows()).step_by(CHUNK) {
            let len = CHUNK.min(edit.rows.num_rows() - offset);
            let slice = edit.rows.slice(offset, len);
            let id =
                FileId(edit.ids.next().ok_or_else(|| Error::Invalid("reinsert out of file ids".into()))?);
            out.push(write_indexed(store, edit.table, id, &slice, &edit.index).await?);
        }
        Ok(out)
    }

    pub(crate) async fn moved(
        store: &Store,
        catalog: &Catalog,
        t: TableId,
        _v: u64,
        replaced: &[FileId],
        written: &[FileRef],
    ) -> Result<Moves> {
        let head = catalog.head(t).await?.unwrap_or(0);
        let cur = catalog.files(t, head).await.unwrap_or_default();
        let mut by_id: BTreeMap<String, RowAddr> = BTreeMap::new();
        for &fid in replaced {
            let g = cur
                .iter()
                .find(|f| f.id == fid)
                .map(file_group_key)
                .unwrap_or_else(|| crate::tables::group_key(t, fid));
            let Ok(bs) = fg_store::store::read_group(store, g).await else { continue };
            let Ok(b) = crate::tables::one_batch(bs) else { continue };
            let Some(ids) =
                b.column_by_name("_id").and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
            else {
                continue;
            };
            for i in 0..ids.len() {
                if !ids.is_null(i) {
                    by_id.insert(ids.value(i).to_owned(), RowAddr::new(fid, i as u32));
                }
            }
        }
        let mut map = BTreeMap::new();
        for f in written {
            let Ok(bs) = fg_store::store::read_group(store, ref_group_key(t, f)).await else { continue };
            let Ok(b) = crate::tables::one_batch(bs) else { continue };
            let Some(ids) =
                b.column_by_name("_id").and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
            else {
                continue;
            };
            for i in 0..ids.len() {
                if !ids.is_null(i)
                    && let Some(&old) = by_id.get(ids.value(i))
                {
                    map.insert(old, RowAddr::new(f.id, i as u32));
                }
            }
        }
        Ok(Moves { map })
    }

    pub(crate) async fn rebased(
        store: &Store,
        catalog: &Catalog,
        t: TableId,
        moves: &Moves,
    ) -> Result<Vec<RowAddr>> {
        if moves.map.is_empty() {
            return Ok(vec![]);
        }
        let old_files: BTreeSet<FileId> = moves.map.keys().map(|a| a.file()).collect();
        let del = crate::scan::deleted(store, catalog, t, &old_files).await?;
        Ok(moves.map.iter().filter(|(old, _)| del(**old)).map(|(_, new)| *new).collect())
    }
}

// -- GC helpers --------------------------------------------------------------

#[allow(clippy::module_inception)]
pub(crate) mod gc {
    use super::*;

    #[derive(Clone, Debug, Default)]
    #[allow(dead_code)]
    pub(crate) struct GcPlan {
        pub(crate) target: Option<String>,
        pub(crate) before: u64,
        pub(crate) pinned: BTreeSet<JobId>,
        pub(crate) reading: Vec<(TableId, u64)>,
        pub(crate) grace: u64,
    }

    pub(crate) async fn drop_job(_store: &Store, catalog: &Catalog, job: JobId) -> Result<()> {
        let j = catalog.job(job).await?.ok_or_else(|| Error::NotFound(format!("job {job}")))?;
        if j.pinned {
            return Err(Error::Invalid(format!("job {job} is pinned")));
        }
        let q = Query {
            filter: Some("id = ?".into()),
            binds: vec![job.to_string().into()],
            ..Default::default()
        };
        catalog.delete::<fg_model::record::Job>(q).await.map(drop)
    }

    pub(crate) async fn sweep(store: &Store, catalog: &Catalog, plan: &GcPlan) -> Result<GcReport> {
        let now_ms = crate::jobs::now().0 / 1000;
        let ret_ms = (plan.grace / 1000) as i64;
        let mut live = catalog.ve().all_live_containers_with_store(store).await?;
        let mut owned_map: BTreeMap<String, i64> = live.iter().map(|c| (c.clone(), 0)).collect();
        let err = |w| move |e: sqlx::Error| Error::Failed(format!("gc {w}: {e}"));
        let q_live = "SELECT DISTINCT f.table_id FROM files f JOIN tables t ON t.id = f.table_id \
             WHERE f.retired IS NULL AND t.dropped IS NULL AND f.value_type LIKE '%\"at\"%' \
             UNION SELECT DISTINCT c.table_id FROM chains c JOIN links l ON l.call_key = c.call_key \
             JOIN tables t ON t.id = c.table_id WHERE t.dropped IS NULL AND l.state_at IS NOT NULL";
        let tids = |rs: Vec<i64>| rs.into_iter().map(|id| TableId(id as u64)).collect::<BTreeSet<_>>();
        let live_tables = tids(sqlx::query_scalar(q_live).fetch_all(&catalog.pool).await.map_err(err("lt"))?);
        let active_tables = tids(
            sqlx::query_scalar("SELECT id FROM tables WHERE dropped IS NULL")
                .fetch_all(&catalog.pool)
                .await
                .map_err(err("at"))?,
        );
        let val_packs: BTreeSet<u64> =
            sqlx::query_scalar::<_, String>("SELECT blob FROM \"values\" WHERE blob IS NOT NULL")
                .fetch_all(&catalog.pool)
                .await
                .map_err(err("vb"))?
                .into_iter()
                .filter_map(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                .filter_map(|v| v.get("pack").and_then(|x| x.as_u64()).filter(|&p| p > 0))
                .collect();
        for f in catalog.rows::<File>(Query::default()).await? {
            let p = if f.id == f.fragment {
                fg_model::edge::group_path(crate::tables::file_group_key(&f))
            } else {
                file_edge_path(&f).to_string()
            };
            owned_map.entry(p.clone()).or_insert(0);
            if f.retired.is_none() && active_tables.contains(&f.table_id) {
                live.insert(p);
            }
        }
        let packs = catalog.rows::<fg_model::fleet::Pack>(Query::default()).await?;
        for p in &packs {
            let path = fg_store::store::blob_pack_path(p.id.0);
            owned_map.entry(path.clone()).or_insert(0);
            if p.table_id.is_none_or(|t| live_tables.contains(&t)) || val_packs.contains(&p.id.0) {
                live.insert(path);
            }
        }
        for (path, ts) in catalog.ve().tombstones().await? {
            owned_map.entry(path).or_insert(ts);
        }
        let owned: Vec<(String, i64)> = owned_map.into_iter().collect();
        let rep =
            store_compact::execute_fenced_gc(store, catalog.ve(), &owned, &live, now_ms, ret_ms, None, false)
                .await?;
        let mut tombstones = Vec::new();
        for p in &packs {
            let path = fg_store::store::blob_pack_path(p.id.0);
            if p.table_id.is_some_and(|t| !live_tables.contains(&t))
                && !live.contains(&path)
                && !catalog.ve().is_tombstoned(&path).await?
            {
                tombstones.push(fg_model::edge::CommitOp::Tombstone {
                    container_ref: path,
                    tombstoned_at_ms: now_ms,
                });
            }
        }
        if !tombstones.is_empty() {
            catalog.ve().commit(store, tombstones, now_ms).await?;
        }
        let mut versions_removed = rep.deleted.len() as u64;
        if let Some(target) = &plan.target
            && let Some(t) = catalog.table_id(target).await?
            && let Some(head) = catalog.head(t).await?
        {
            let reading: BTreeSet<u64> =
                plan.reading.iter().filter(|(tid, _)| *tid == t).map(|(_, v)| *v).collect();
            for v in catalog.versions(t).await? {
                if v.version < head && !reading.contains(&v.version) {
                    let q = Query {
                        filter: Some("table_id = ? AND version = ?".into()),
                        binds: vec![t.0.into(), v.version.into()],
                        ..Default::default()
                    };
                    versions_removed += catalog.delete::<fg_model::record::Version>(q).await?;
                }
            }
        }
        Ok(GcReport { versions_removed, ..Default::default() })
    }
}

// -- Placement & Snapshot helpers --------------------------------------------

pub(crate) mod placement {
    use super::*;

    pub(crate) async fn load(_store: &Store, _catalog: &Catalog) -> Result<()> {
        Ok(())
    }
    pub(crate) async fn open(location: &str) -> Result<Store> {
        Store::connect(location, &[])
    }
    pub(crate) async fn placed(catalog: &Catalog, t: TableId) -> Result<Option<String>> {
        Ok(catalog.table_row(t).await.ok().and_then(|r| r.store))
    }
    pub(crate) async fn place(_store: &Store, catalog: &Catalog, t: TableId, location: &str) -> Result<()> {
        let mut row = catalog.table_row(t).await?;
        row.store = Some(location.into());
        catalog.put(&[row]).await
    }
    pub(crate) async fn probe(store: &Store) -> Result<()> {
        store.head(&object_store::path::Path::from("_commits/000000000001.cbor")).await.map(drop)
    }
}

pub(crate) mod snapshot {
    use super::*;
    pub(crate) async fn log(_store: &Store, _round: u64, _edits: &[(TableId, CatalogEdit)]) -> Result<()> {
        Ok(())
    }
}
