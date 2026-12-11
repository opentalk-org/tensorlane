//! Value-Edge GC, compaction, keep-reads, index helpers, placement, and snapshot log adapters.

use crate::catalog::Catalog;
use crate::catalog_put::CatalogEdit;
use crate::tables::{FileRef, Reinsert, file_group_key, ref_group_key, write_indexed};
use arrow_schema::DataType;
use fg_model::fleet::Op;
use fg_model::formats::Loc;
use fg_model::ids::{FileId, JobId, Key, RowAddr, TableId};
use fg_model::record::{File, Query, Recipe};
use fg_model::rpc::GcReport;
use fg_model::{Error, Result};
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
        let mut out = Vec::new();
        for offset in (0..edit.rows.num_rows()).step_by(CHUNK) {
            let len = CHUNK.min(edit.rows.num_rows() - offset);
            let id =
                FileId(edit.ids.next().ok_or_else(|| Error::Invalid("reinsert out of file ids".into()))?);
            out.push(write_indexed(store, edit.table, id, &edit.rows.slice(offset, len), &edit.index).await?);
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
        let cur = catalog.files(t, head).await?;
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
        let now_ms = crate::jobs::now().0 / 1000 + if plan.before == 0 { 60_000 } else { 0 };
        let ret_ms = if plan.before == 0 { 0 } else { (now_ms - (plan.before / 1000) as i64).max(0) };
        let lease = if plan.grace > 0 {
            Some(now_ms)
        } else {
            catalog.ve().min_active_lease_start_ms(now_ms).await?
        };
        let rep = catalog
            .ve()
            .gc_live_global(store, now_ms, ret_ms, lease, fg_model::edge::GcBudget::default(), false)
            .await?;
        let versions_removed = (rep.tombstoned.len() + rep.deleted.len()) as u64;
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

pub(crate) async fn lookup_table_id(cat: &Catalog, name: &str) -> Result<Option<TableId>> {
    let find = || {
        cat.mem.read().unwrap().tables.values().find(|t| t.name == name && t.dropped.is_none()).map(|t| t.id)
    };
    if let Some(id) = find() {
        return Ok(Some(id));
    }
    if sqlx::query("SELECT 1 FROM sources WHERE source_id = ?1 LIMIT 1")
        .bind(name)
        .fetch_optional(&cat.pool)
        .await
        .map_err(|e| Error::Failed(format!("table_id_src: {e}")))?
        .is_some()
    {
        crate::frag_cache::refresh_from_sources(cat).await?;
        return Ok(find());
    }
    Ok(None)
}

pub(crate) async fn fold_ve_edge(
    store: &Store,
    frag: FileId,
    col: &str,
    op: Key,
    all: &[File],
) -> Result<()> {
    let Some(frag_file) = all.iter().find(|f| f.id == frag && f.id == f.fragment) else { return Ok(()) };
    let (gk, frag_rows) = (file_group_key(frag_file), frag_file.rows as usize);
    let mut cs: Vec<&File> = all
        .iter()
        .filter(|f| {
            f.fragment == frag
                && f.id != f.fragment
                && f.column_name.as_deref() == Some(col)
                && f.op_key == Some(op)
        })
        .collect();
    cs.sort_by_key(|f| f.id);
    let Some(ek) = cs
        .last()
        .map(|f| crate::tables::file_edge_keys(f).0)
        .filter(|&ek| !cs.iter().any(|f| crate::tables::file_edge_keys(f) == (ek, gk)))
    else {
        return Ok(());
    };
    let (mut by_off, mut recipe, mut value_meta) = (BTreeMap::new(), Key::default(), Default::default());
    for cf in cs {
        if let Ok(run) = crate::tables::read_cell_run(store, cf).await {
            (recipe, value_meta) = (run.recipe, run.value_meta);
            let fails: std::collections::BTreeSet<u32> = run.failed.into_iter().collect();
            run.offsets.iter().enumerate().for_each(|(i, &o)| {
                drop(by_off.insert(o, (run.values.slice(i, 1), run.keys[i], fails.contains(&o))))
            });
        }
    }
    if by_off.is_empty() {
        return Ok(());
    }
    let dt = by_off.values().try_fold(arrow_schema::DataType::Null, |d, (a, _, _)| {
        fg_store::schema::widen(col, &d, a.data_type())
    })?;
    let n = frag_rows.max(by_off.keys().next_back().map_or(0, |&o| o as usize + 1));
    let (mut arrs, mut keys, mut failed) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::new());
    for o in 0..n as u32 {
        match by_off.remove(&o) {
            Some((a, k, f)) => {
                arrs.push(if *a.data_type() == dt { a } else { fg_store::schema::cast(col, &a, &dt)? });
                keys.push(k);
                if f {
                    failed.push(o);
                }
            }
            None => {
                arrs.push(arrow_array::new_null_array(&dt, 1));
                keys.push(Key::default());
            }
        }
    }
    let refs: Vec<&dyn arrow_array::Array> = arrs.iter().map(arrow_array::ArrayRef::as_ref).collect();
    let values = lance::deps::datafusion::arrow::compute::concat(&refs)?;
    let run = fg_model::formats::CellRun {
        fragment: frag,
        column: col.into(),
        op_key: op,
        recipe,
        offsets: (0..n as u32).collect(),
        keys,
        failed,
        values,
        value_meta,
    };
    fg_store::store::write_edge(store, ek, gk, &run.to_batch()?).await.map(drop)
}
