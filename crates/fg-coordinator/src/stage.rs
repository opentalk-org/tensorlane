//! Pure Value-Edge round staging (`Base`, `Staged`, `Change`, `stage`) committing `_commits/<seq:012>.cbor`
//! via `StoreCatalog::commit` with pipelined per-table staging manifests.

use crate::catalog::{Advance, Catalog, RoundRecord};
use crate::tables::{FileKind, FileRef, group_key};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use fg_model::edge::{CommitOp, CommitRecord};
use fg_model::ids::{FileId, JobId, Key, RowAddr, TableId};
use fg_model::record::{Coverage, File, Head, VersionKind};
use fg_model::{Error, Result};
use fg_store::commit::{StoreCatalog, put_commit};
use fg_store::objstore::Store;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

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
    ve: StoreCatalog,
    commit: Option<(CommitRecord, BTreeMap<Key, u32>)>,
}

impl Staged {
    pub async fn bases(&self, _catalog: &Catalog, _bases: &Bases) -> Result<Bases> {
        Ok(self.next.clone())
    }

    pub async fn record(&self, store: &Store, catalog: &Catalog) -> Result<()> {
        if let Some((rec, spilled)) = &self.commit {
            self.ve.apply_staged(store, rec, spilled).await?;
        }
        catalog.commit(&self.record).await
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
        let src = format!("t{}", c.table.0);
        let mut files = Vec::with_capacity(c.files.len());
        let mut rows = 0u64;
        for f in &c.files {
            let (fragment, column_name, op_key, value_type) = match &f.kind {
                FileKind::Fragment => {
                    rows += f.rows;
                    if !catalog.has_source_seq(&src, f.id.0).await {
                        ops.push(CommitOp::AppendSource {
                            source_id: src.clone(),
                            seq: f.id.0,
                            group: group_key(c.table, f.id),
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
        let has_cells =
            c.files.iter().any(|f| matches!(f.kind, FileKind::Cells { whole: true, failed: 0, .. }));
        let mut all_files = if has_cells || changes.len() > 1 {
            match (base, from) {
                (Some(b), _) => b.files.clone(),
                (None, Some(v)) if changes.len() == 1 => {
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
                (None, Some(v)) => catalog.files(c.table, v).await?,
                (None, None) => vec![],
            }
        } else {
            vec![]
        };
        if has_cells || changes.len() > 1 {
            all_files.extend(files.iter().cloned());
        }
        if has_cells {
            let recipes = catalog.recipes(c.table).await?;
            for f in &c.files {
                if let FileKind::Cells { fragment, column, op_key, failed: 0, whole: true, recipe } = &f.kind
                {
                    let rec_key = recipe.unwrap_or_else(|| {
                        recipes.iter().rev().find(|r| r.column_name == *column).map_or(*op_key, |r| r.recipe)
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
        next.insert(c.table, Base { head: Head { table_id: c.table, version: to, lance }, files: all_files });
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
        });
    }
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
    Ok(Staged { record, next, ve: catalog.ve().clone(), commit })
}

async fn put_rewritten(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    mut f: File,
    next: &RecordBatch,
) -> Result<()> {
    let wf = crate::tables::write_indexed(store, t, f.id, next, &[]).await?;
    f.value_type = serde_json::to_string(wf.schema.as_ref()).ok();
    (f.tail_start, f.tail_end, f.size) = (wf.tail.start, wf.tail.end, wf.size);
    catalog.put(&[f]).await
}

pub(crate) async fn rename_field(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    lance: u64,
    from: &str,
    to: Option<&str>,
) -> Result<u64> {
    let Some(h) = catalog.head(t).await? else { return Ok(lance) };
    for f in catalog.files(t, h).await?.into_iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
        let b = crate::tables::read_fragment(store, t, f.id).await?;
        if b.schema().index_of(from).is_err() {
            continue;
        }
        let (mut fields, mut cols) = (Vec::new(), Vec::new());
        for (i, field) in b.schema().fields().iter().enumerate() {
            if field.name() == from {
                if let Some(new_name) = to {
                    fields.push(std::sync::Arc::new((**field).clone().with_name(new_name)));
                    cols.push(b.column(i).clone());
                }
            } else {
                fields.push(field.clone());
                cols.push(b.column(i).clone());
            }
        }
        let next = RecordBatch::try_new(std::sync::Arc::new(arrow_schema::Schema::new(fields)), cols)?;
        put_rewritten(store, catalog, t, f, &next).await?;
    }
    Ok(lance + 1)
}

pub(crate) async fn retype(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    lance: u64,
    col: &str,
    field: &arrow_schema::Field,
) -> Result<u64> {
    let Some(h) = catalog.head(t).await? else { return Ok(lance) };
    for f in catalog.files(t, h).await?.into_iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
        let b = crate::tables::read_fragment(store, t, f.id).await?;
        let Ok(idx) = b.schema().index_of(col) else { continue };
        let cast = fg_store::schema::cast(col, b.column(idx).as_ref(), field.data_type())?;
        let (mut fields, mut cols) =
            (b.schema().fields().iter().cloned().collect::<Vec<_>>(), b.columns().to_vec());
        (fields[idx], cols[idx]) = (std::sync::Arc::new(field.clone()), cast);
        let next = RecordBatch::try_new(std::sync::Arc::new(arrow_schema::Schema::new(fields)), cols)?;
        put_rewritten(store, catalog, t, f, &next).await?;
    }
    Ok(lance + 1)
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
    let mut ids = alloc_ids(frags.len() as u64).await?;
    let (mut new_files, mut retired) = (Vec::new(), Vec::new());
    for f in frags {
        let raw = crate::tables::read_fragment(store, t, f.id).await?;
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
                let mut builder =
                    arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(b.num_rows(), 16);
                for i in 0..b.num_rows() {
                    builder.append_value(fg_logic::keys::row_stamp(seed, i as u64).0)?;
                }
                let mut cs = b.columns().to_vec();
                cs[idx] = std::sync::Arc::new(builder.finish());
                RecordBatch::try_new(b.schema(), cs)?
            }
            _ => b,
        };
        let nid = FileId(ids.next().ok_or_else(|| Error::Invalid("rewrite out of file ids".into()))?);
        new_files.push(crate::tables::write_indexed(store, t, nid, &next, &[]).await?);
        retired.push((t, f.id));
    }
    let change = Change { table: t, files: new_files, deletes: vec![], job: None };
    let staged =
        stage(store, catalog, &[change], RoundRecord { retired, ..Default::default() }, &Default::default())
            .await?;
    staged.land(store).await?;
    staged.record(store, catalog).await
}
