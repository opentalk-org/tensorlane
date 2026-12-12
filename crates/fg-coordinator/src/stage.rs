//! Pure Value-Edge round staging (`Base`, `Staged`, `Change`, `stage`) committing `_commits/<seq:012>.cbor`
//! via `StoreCatalog::commit` with pipelined per-table staging manifests.

use crate::{
    catalog::{Advance, Catalog, RoundRecord},
    tables::{FileKind, FileRef},
};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use fg_model::{
    Error, Result,
    edge::{CommitOp, CommitRecord},
    ids::*,
    record::*,
};
use fg_store::{commit::put_commit, objstore::Store};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

#[derive(Clone, Debug)]
pub struct Change {
    pub table: TableId,
    pub files: Vec<FileRef>,
    pub deletes: Vec<RowAddr>,
    pub job: Option<JobId>,
}

#[derive(Clone, Debug)]
pub struct Base {
    pub head: Head,
    pub files: Vec<File>,
}

pub type Bases = BTreeMap<TableId, Base>;

pub struct Staged {
    pub record: RoundRecord,
    pub next: Bases,
    commit: Option<(CommitRecord, BTreeMap<Key, u32>)>,
}

impl Staged {
    pub async fn bases(&self, _catalog: &Catalog, _bases: &Bases) -> Result<Bases> {
        Ok(self.next.clone())
    }

    pub async fn record(&self, store: &Store, catalog: &Catalog) -> Result<()> {
        let ve = self.commit.as_ref().map(|(rec, spilled)| (store, rec, spilled));
        catalog.commit_with_ve(&self.record, ve).await
    }

    pub async fn land(&self, store: &Store) -> Result<()> {
        if let Some((rec, _)) = &self.commit {
            put_commit(store, rec).await?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct Carry {
    pub from: RowAddr,
    pub to: u32,
    pub column: String,
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct Reinsert {
    pub table: TableId,
    pub delete: Vec<RowAddr>,
    pub rows: RecordBatch,
    pub carry: Vec<Carry>,
    pub ids: Range<u64>,
    pub index: Vec<String>,
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub enum Reshape<'a> {
    Cast(&'a str, &'a DataType),
    Recompute(&'a [String]),
}

/// Stages table `changes` into Value-Edge `CommitOp`s and catalog `Advance`s for atomic commit.
pub(crate) async fn stage(
    store: &Store,
    catalog: &Catalog,
    changes: &[Change],
    mut record: RoundRecord,
    bases: &Bases,
) -> Result<Staged> {
    let mut next = Bases::new();
    let mut ops = Vec::new();
    let mut cell_only_tables = BTreeSet::new();
    for c in changes {
        let base = bases.get(&c.table);
        let head = match base {
            Some(b) => Some(b.head.clone()),
            None => catalog.head_row(c.table).await?,
        };
        let from = head.as_ref().map(|h| h.version);
        let to = from.map_or(1, |v| v + 1);
        let cell_only = c.deletes.is_empty()
            && !c.files.is_empty()
            && c.files.iter().all(|f| matches!(f.kind, FileKind::Cells { .. }));
        if cell_only && head.is_some() {
            cell_only_tables.insert(c.table);
        }
        let lance = match (&head, cell_only) {
            (Some(h), true) => h.lance,
            (Some(h), false) => {
                if h.lance == 0 {
                    h.version + 1
                } else {
                    h.lance + 1
                }
            }
            (None, _) => 1,
        };
        let src = catalog.source_id(c.table);
        let mut files = Vec::with_capacity(c.files.len());
        let mut rows = 0u64;
        for f in &c.files {
            let (fragment, column_name, op_key, value_type) = match &f.kind {
                FileKind::Fragment => {
                    rows += f.rows;
                    if !catalog.has_source_seq(&src, f.id.0).await? {
                        ops.push(CommitOp::AppendSource {
                            source_id: src.clone(),
                            seq: f.id.0,
                            group: crate::tables::ref_group_key(c.table, f),
                        });
                    }
                    (f.id, None, None, serde_json::to_string(f.schema.as_ref()).ok())
                }
                FileKind::Cells { fragment, column, op_key, .. } => {
                    let vt = f
                        .schema
                        .field_with_name(column)
                        .or_else(|_| f.schema.field_with_name("value"))
                        .ok()
                        .or_else(|| f.schema.fields().first().map(std::sync::Arc::as_ref))
                        .map(fg_store::schema::field_text);
                    (*fragment, Some(column.clone()), Some(*op_key), vt)
                }
            };
            let span = f.span.as_ref().and_then(|s| serde_json::to_string(s).ok()).unwrap_or_default();
            let extra = serde_json::to_string(&f.extra).unwrap_or_else(|_| "[]".into());
            files.push(File {
                table_id: c.table,
                id: f.id,
                fragment,
                column_name,
                op_key,
                value_type,
                version: to,
                rows: f.rows,
                tail_start: f.tail.start,
                tail_end: f.tail.end,
                size: f.size,
                retired: None,
                extra,
                span,
            });
        }
        let mut by_file: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        for a in &c.deletes {
            by_file.entry(a.file()).or_default().push(u64::from(*a) as u32);
        }
        for (fid, mut offs) in by_file {
            offs.sort_unstable();
            offs.dedup();
            ops.push(CommitOp::DeleteRows {
                source_id: src.clone(),
                seq: fid.0,
                del_seq: to,
                added_offsets: offs,
                spilled_hash: None,
            });
        }
        let kind = match c.job {
            Some(_) => VersionKind::Job,
            None => VersionKind::Edit,
        };
        let mut coverage = Vec::new();
        let has_cells = c.files.iter().any(|f| matches!(f.kind, FileKind::Cells { .. }));
        let mut all_files = if has_cells {
            match (base, from) {
                (Some(b), _) => b.files.clone(),
                (None, Some(v)) => {
                    let fids: BTreeSet<_> = c
                        .files
                        .iter()
                        .filter_map(|f| match f.kind {
                            FileKind::Cells { fragment, .. } => Some(fragment),
                            _ => None,
                        })
                        .collect();
                    catalog.files_for_fragments(c.table, v, &fids).await?
                }
                (None, None) => vec![],
            }
        } else {
            vec![]
        };
        if has_cells {
            all_files.extend(files.iter().cloned());
            let recipes = catalog.recipes(c.table).await?;
            for f in &c.files {
                if let FileKind::Cells { fragment, column, op_key, failed, whole, recipe } = &f.kind {
                    crate::tables::fold_ve_edge(store, *fragment, column, *op_key, &all_files).await?;
                    if *failed == 0 && *whole {
                        let rec_key = recipe.unwrap_or_else(|| {
                            recipes
                                .iter()
                                .rev()
                                .find(|r| r.column_name == *column)
                                .map_or(*op_key, |r| r.recipe)
                        });
                        let files_read = crate::gc::keep::reads(column, *fragment, &recipes, &all_files);
                        coverage.push(Coverage {
                            table_id: c.table,
                            fragment: *fragment,
                            column_name: column.clone(),
                            op_key: *op_key,
                            files_read,
                            sample: None,
                            recipe: rec_key,
                        });
                    }
                }
            }
        }
        next.insert(c.table, Base { head: Head { table_id: c.table, version: to, lance }, files: all_files });
        let stats: Vec<_> = c
            .files
            .iter()
            .flat_map(|f| {
                let fid = match f.kind {
                    FileKind::Fragment => f.id,
                    FileKind::Cells { fragment, .. } => fragment,
                };
                f.stats.iter().map(move |(col, lo, hi)| (fid, col.clone(), *lo, *hi))
            })
            .collect();
        record.advances.push(Advance {
            table: c.table,
            from,
            to,
            lance: Some(lance),
            kind,
            rows,
            job: c.job,
            files,
            coverage,
            stats,
        });
    }
    crate::placement::stage_run_snapshots(store, catalog, &record.advances, &mut ops).await?;
    let commit = if ops.is_empty() {
        None
    } else {
        let now_ms = crate::jobs::now().0 / 1000;
        Some(catalog.ve().stage_commit(store, ops, now_ms).await?)
    };
    let seq = match &commit {
        Some((rec, _)) => rec.seq,
        None => catalog.ve().last_commit_seq().await?,
    };
    for a in &mut record.advances {
        if !cell_only_tables.contains(&a.table) {
            a.lance = Some(seq);
        }
    }
    for (tid, b) in &mut next {
        if !cell_only_tables.contains(tid) {
            b.head.lance = seq;
        }
    }
    Ok(Staged { record, next, commit })
}

pub(crate) async fn rewrite_all<F, Fut>(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    reshape: &Reshape<'_>,
    mut alloc_ids: F,
) -> Result<()>
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<Range<u64>>>,
{
    let Some(h) = catalog.head(t).await? else { return Ok(()) };
    let frags: Vec<File> = catalog
        .files(t, h)
        .await?
        .into_iter()
        .filter(|f| f.id == f.fragment && f.retired.is_none())
        .collect();
    if frags.is_empty() {
        return Ok(());
    }
    let (mut ids, mut new_files, mut retired) =
        (alloc_ids(frags.len() as u64).await?, Vec::new(), Vec::new());
    for f in frags {
        let raw = crate::tables::read_fragment_file(store, &f).await?;
        let b = crate::scan::filter_deleted(store, catalog, t, f.id, raw).await?;
        if b.num_rows() == 0 {
            retired.push((t, f.id));
            continue;
        }
        let next = match reshape {
            Reshape::Cast(col, dt) if b.schema().index_of(col).is_ok() => {
                let idx = b.schema().index_of(col).unwrap();
                let cast = fg_store::schema::cast(col, b.column(idx).as_ref(), dt)?;
                let (mut fs, mut cs) =
                    (b.schema().fields().iter().cloned().collect::<Vec<_>>(), b.columns().to_vec());
                (fs[idx], cs[idx]) =
                    (std::sync::Arc::new(fs[idx].as_ref().clone().with_data_type((*dt).clone())), cast);
                RecordBatch::try_new(std::sync::Arc::new(arrow_schema::Schema::new(fs)), cs)?
            }
            Reshape::Recompute(_) if b.schema().index_of("__fg_h").is_ok() => {
                let (idx, seed) = (b.schema().index_of("__fg_h").unwrap(), crate::jobs::now().0);
                let arr = arrow_array::FixedSizeBinaryArray::try_from_iter(
                    (0..b.num_rows()).map(|i| fg_logic::keys::row_stamp(seed, i as u64).0),
                )?;
                let mut cs = b.columns().to_vec();
                cs[idx] = std::sync::Arc::new(arr);
                RecordBatch::try_new(b.schema(), cs)?
            }
            _ => b,
        };
        let nid = FileId(ids.next().ok_or_else(|| Error::Invalid("rewrite out of file ids".into()))?);
        new_files.push(crate::tables::write_indexed(store, t, nid, &next, &[]).await?);
        retired.push((t, f.id));
    }
    let ch = [Change { table: t, files: new_files, deletes: vec![], job: None }];
    let staged =
        stage(store, catalog, &ch, RoundRecord { retired, ..Default::default() }, &Default::default())
            .await?;
    staged.land(store).await?;
    staged.record(store, catalog).await
}
pub(crate) fn empty_provider()
-> fg_model::Result<std::sync::Arc<dyn lance::deps::datafusion::catalog::TableProvider>> {
    use arrow_schema::{DataType, Field, Schema};
    let sc = std::sync::Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8, false)]));
    let st: std::sync::Arc<dyn lance::deps::datafusion::physical_plan::streaming::PartitionStream> =
        std::sync::Arc::new(crate::sql_tbl::BatchStream(
            sc.clone(),
            vec![arrow_array::RecordBatch::new_empty(sc.clone())],
        ));
    Ok(std::sync::Arc::new(
        lance::deps::datafusion::catalog::streaming::StreamingTable::try_new(sc, vec![st])
            .map_err(|e| fg_model::Error::Failed(e.to_string()))?,
    ))
}

pub(crate) async fn describe_job(
    catalog: &Catalog,
    id: fg_model::ids::JobId,
    submit: &fg_model::rpc::Submit,
    plan: &crate::facts::Plan,
    names: &[&fg_logic::ir::Name],
) -> fg_model::record::Job {
    let mut record = crate::facts::describe(id, submit, plan, names);
    let mut opts = serde_json::from_str::<fg_model::rpc::RunOptions>(&record.options).unwrap_or_default();
    if opts.parent_job.is_none() {
        let b = opts
            .branch
            .as_deref()
            .map(|s| s.trim().trim_start_matches("refs/heads/"))
            .filter(|s| !s.is_empty())
            .unwrap_or("main");
        let ve = catalog.ve();
        let parent = match ve.resolve_ref(&format!("refs/heads/{b}")).await.ok().flatten() {
            Some(run_id) => Some(run_id),
            None if b != "main" => ve.resolve_ref("refs/heads/main").await.ok().flatten(),
            None => None,
        };
        if let Some(p) = parent.filter(|p| p != &id.to_string()) {
            opts.parent_job = Some(p);
            if let Ok(s) = serde_json::to_string(&opts) {
                record.options = s;
            }
        }
    }
    record
}
