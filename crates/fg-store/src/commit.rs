//! Commit round: builds Lance manifests (inline deletions, O-D1 skips cell-only manifests) and catalog advances.

use crate::Ctx;
use crate::catalog::{Advance, Catalog, RoundRecord, on};
use crate::objstore::Store;
use crate::reconcile::CatalogEdit;
use crate::stage::{Base, Bases, Built, Tags, build_manifest, stage};
use crate::tables::{FileKind, FileRef, VERSION, deletions};
use crate::{cellrun_io, keep};
use fg_model::ids::{FileId, JobId, RowAddr, TableId};
use fg_model::record::{File, Head, Recipe, VersionKind};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use lance::dataset::transaction::{Operation, RewriteGroup, Transaction};
use lance::datatypes::Schema;
use lance::table::format::{DataFile, Fragment, Manifest};
use lance_core::utils::deletion::DeletionVector;
use lance_table::io::deletion::write_deletion_file;
use object_store::path::Path;
use std::collections::{BTreeMap, HashSet};
use std::num::NonZero;
use std::sync::Arc;

const INLINE_DELETIONS: usize = 64 << 10;

#[derive(Clone, Debug)]
pub struct Change {
    pub table: TableId,
    pub files: Vec<FileRef>,
    pub deletes: Vec<RowAddr>,
    pub job: Option<JobId>,
}

pub async fn commit(store: &Store, catalog: &Catalog, round: &[Change]) -> Result<()> {
    commit_with(store, catalog, round, RoundRecord::default()).await
}

pub async fn commit_with(
    store: &Store,
    catalog: &Catalog,
    round: &[Change],
    record: RoundRecord,
) -> Result<()> {
    let mut staged = stage(store, catalog, round, record, &Bases::new()).await?;
    staged.land(store).await?;
    staged.record(store, catalog).await
}

pub(crate) async fn retired_packs(catalog: &Catalog, record: &RoundRecord) -> Result<()> {
    if record.packs.is_empty() {
        return Ok(());
    }
    let keys: Vec<String> = record.packs.iter().map(|p| format!("'{}{}'", crate::gc::MARK, p.id.0)).collect();
    let sql = format!("SELECT key FROM meta WHERE key IN ({})", keys.join(","));
    let marked: Vec<String> =
        on!(catalog, p => sqlx::query_scalar(sqlx::AssertSqlSafe(sql)).fetch_all(p).await)
            .ctx(&catalog.name)?;
    match marked.first() {
        Some(k) => Err(Error::Transient(format!("{k}: retired by GC; upload its blobs again"))),
        None => Ok(()),
    }
}

async fn void_new(store: &Store, c: &Change, read: u64, new: &mut Vec<Fragment>) -> Result<Vec<RowAddr>> {
    let (mut own, mut rest): (BTreeMap<u64, Vec<u32>>, Vec<RowAddr>) = (BTreeMap::new(), vec![]);
    for a in &c.deletes {
        match new.iter().any(|f| f.id == a.file().0) {
            true => own.entry(a.file().0).or_default().push(a.offset()),
            false => rest.push(*a),
        }
    }
    let base = Path::from(store.table_path(c.table));
    for f in new.iter_mut() {
        let Some(offsets) = own.remove(&f.id) else { continue };
        let dv: DeletionVector = offsets.into_iter().collect();
        f.deletion_file = write_deletion_file(&base, f.id, read, &dv, store.lance(), INLINE_DELETIONS)
            .await
            .ctx("deletions")?;
    }
    new.retain(|f| f.deletion_file.as_ref().and_then(|d| d.num_deleted_rows) != f.physical_rows);
    Ok(rest)
}

async fn operation(
    store: &Store,
    c: &Change,
    old: &Manifest,
    new: Vec<Fragment>,
    replaced: &[FileId],
    deletes: &[RowAddr],
) -> Result<Operation> {
    let old_fragments: Vec<Fragment> =
        old.fragments.iter().filter(|f| replaced.contains(&FileId(f.id))).cloned().collect();
    if !old_fragments.is_empty() {
        if !deletes.is_empty() {
            return Err(Error::Invalid("a round that replaces fragments deletes no rows".into()));
        }
        let groups = vec![RewriteGroup { old_fragments, new_fragments: new }];
        return Ok(Operation::Rewrite { groups, rewritten_indices: vec![], frag_reuse_index: None });
    }
    let mut by: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    deletes.iter().for_each(|a| by.entry(a.file().0).or_default().push(a.offset()));
    let base = Path::from(store.table_path(c.table));
    let vectors = by.into_iter().map(|(id, offsets)| {
        let base = base.clone();
        async move {
            let mut meta = old
                .fragments
                .iter()
                .find(|f| f.id == id)
                .ok_or_else(|| Error::NotFound(format!("fragment {id}")))?
                .clone();
            let had = deletions(store, c.table, &meta).await?;
            let dv: DeletionVector = had.iter().flat_map(|dv| dv.to_sorted_iter()).chain(offsets).collect();
            if Some(dv.len()) == meta.physical_rows {
                return Ok::<_, Error>(Err(id));
            }
            meta.deletion_file =
                write_deletion_file(&base, id, old.version, &dv, store.lance(), INLINE_DELETIONS)
                    .await
                    .ctx("deletions")?;
            Ok(Ok(meta))
        }
    });
    let (updated, removed): (Vec<_>, Vec<_>) =
        try_join_all(vectors).await?.into_iter().partition(|v| v.is_ok());
    let (updated, removed): (Vec<Fragment>, Vec<u64>) =
        (updated.into_iter().flatten().collect(), removed.into_iter().filter_map(|r| r.err()).collect());
    Ok(match updated.is_empty() && removed.is_empty() {
        true => Operation::Append { fragments: new },
        false => Operation::Update {
            removed_fragment_ids: removed,
            updated_fragments: updated,
            new_fragments: new,
            fields_modified: vec![],
            compacted_sstables: vec![],
            mem_wal_dir_id: None,
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: None,
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        },
    })
}

pub(crate) async fn step(
    store: &Store,
    catalog: &Catalog,
    c: &Change,
    replaced: Vec<FileId>,
    (tags, mut edits): (Tags, Vec<(TableId, CatalogEdit)>),
    on: Option<&Base>,
) -> Result<Step> {
    let head =
        async { if let Some(b) = on { Ok(Some(b.head.clone())) } else { catalog.head_row(c.table).await } };
    let (head, recipes) = futures::try_join!(head, catalog.recipes(c.table))?;
    let old_at = async |v: u64| {
        if let Some(b) = on { Ok(b.manifest.clone()) } else { store.manifest(c.table, v).await }
    };
    let fragments: Vec<&FileRef> = c.files.iter().filter(|f| f.kind == FileKind::Fragment).collect();
    let cells_only = fragments.is_empty() && c.deletes.is_empty();
    let mut widening = None;
    let mut ext_files: Vec<fg_model::record::File> = vec![];
    let (old, manifest) = match head {
        Some(Head { version, lance, .. }) if cells_only && edits.is_empty() => {
            let cur_files = catalog.files(c.table, version).await?;
            if cur_files.iter().any(crate::ext_parquet::is_external) {
                ext_files = cur_files;
                (None, None)
            } else {
                (Some(old_at(if lance == 0 { version } else { lance }).await?), None)
            }
        }
        Some(Head { version, lance, .. }) if cells_only => {
            let cur_files = catalog.files(c.table, version).await?;
            if cur_files.iter().any(crate::ext_parquet::is_external) {
                ext_files = cur_files;
                (None, None)
            } else {
                let old = old_at(if lance == 0 { version } else { lance }).await?;
                let op = Operation::Project { schema: old.schema.clone(), preserves_nullability: true };
                (
                    Some(old.clone()),
                    Some(build_manifest(Transaction::new(old.version, op, None), Some(&old), tags, &edits)?),
                )
            }
        }
        Some(Head { version, lance, .. }) => {
            let old = old_at(if lance == 0 { version } else { lance }).await?;
            let (old, wider) = widened(old, &fragments, &replaced)?;
            widening = wider;
            let mut new = fragments.iter().map(|f| data_file(&old.schema, f)).collect::<Result<Vec<_>>>()?;
            let rest = void_new(store, c, old.version, &mut new).await?;
            let op = match cells_only {
                true => Operation::Project { schema: old.schema.clone(), preserves_nullability: true },
                false => operation(store, c, &old, new, &replaced, &rest).await?,
            };
            (
                Some(old.clone()),
                Some(build_manifest(Transaction::new(old.version, op, None), Some(&old), tags, &edits)?),
            )
        }
        None => {
            let made = edits
                .iter()
                .position(|e| e.0 == c.table && matches!(e.1, CatalogEdit::Table(_)))
                .map(|i| edits.remove(i).1);
            let created = creation(catalog, c.table, made, &recipes).await?;
            edits.splice(0..0, created.into_iter().map(|e| (c.table, e)));
            let first =
                fragments.first().ok_or_else(|| Error::Invalid("a new table needs a fragment".into()))?;
            let mut schema = Schema::try_from(first.schema.as_ref()).ctx("schema")?;
            for f in &fragments[1..] {
                schema = schema.merge(&extra(&schema, f)).ctx("schema")?;
                for col in f.schema.fields() {
                    schema = crate::schema::retyped(schema, col, &[])?;
                }
            }
            relax(&mut schema, &fragments);
            schema.set_field_id(None);
            let mut fragments =
                fragments.iter().map(|f| data_file(&schema, f)).collect::<Result<Vec<_>>>()?;
            if !void_new(store, c, 0, &mut fragments).await?.is_empty() {
                return Err(Error::Invalid("a table's first commit deletes only rows it writes".into()));
            }
            let op =
                Operation::Overwrite { fragments, schema, config_upsert_values: None, initial_bases: None };
            (None, Some(build_manifest(Transaction::new(0, op, None), None, tags, &edits)?))
        }
    };
    let to = if let Some(h) = &head { h.version + 1 } else { catalog.first_version(c.table).await? };
    let lance_head = manifest.as_ref().map(|m| &m.0).or(old.as_deref());
    let rows_of = |id: FileId| match lance_head {
        Some(m) => m.fragments.iter().rev().find(|f| f.id == id.0).and_then(|f| f.physical_rows),
        None => ext_files.iter().find(|f| f.id == id && f.fragment == id).map(|f| f.rows as usize),
    };
    let (mut files, mut coverage, mut parts) = (vec![], vec![], vec![]);
    for f in &c.files {
        files.push(file_row(c.table, f, to)?);
        let cur = recipes
            .iter()
            .find(|r| Some(&r.column_name) == f.column().as_ref() && Some(r.op_key) == f.op_key());
        let recipe = cur.map(|r| r.recipe).or(f.op_key());
        let rows = rows_of(f.fragment()).map(|r| r as u64);
        let covered = rows.zip(recipe).and_then(|(rows, r)| cellrun_io::coverage(c.table, f, rows, r, None));
        let part = covered.is_none() && matches!(f.kind, FileKind::Cells { failed: 0, .. });
        parts.extend(rows.zip(recipe).filter(|_| part).map(|(n, r)| (f, n, r)));
        coverage.extend(covered);
    }
    if !coverage.is_empty() || !parts.is_empty() {
        let before = match (on, &head) {
            (Some(b), _) => b.files.clone(),
            (None, Some(h)) => catalog.files(c.table, h.version).await?,
            (None, None) => vec![],
        };
        let live: Vec<_> =
            before.into_iter().chain(files.clone()).filter(|f| !replaced.contains(&f.fragment)).collect();
        for (f, rows, recipe) in parts {
            let had = coverage
                .iter()
                .any(|v| v.fragment == f.fragment() && Some(&v.column_name) == f.column().as_ref());
            if !had && keep::together(store, f, &live, rows).await? {
                let mut last = f.clone();
                if let FileKind::Cells { whole, .. } = &mut last.kind {
                    *whole = true;
                }
                coverage.extend(cellrun_io::coverage(c.table, &last, rows, recipe, None));
            }
        }
        coverage
            .iter_mut()
            .for_each(|v| v.files_read = keep::reads(&v.column_name, v.fragment, &recipes, &live));
    }
    let (kind, rows) = match (replaced.is_empty(), c.job) {
        (false, _) => (VersionKind::System, 0),
        (true, None) if cells_only && c.files.is_empty() => (VersionKind::System, 0),
        (true, Some(_)) => (VersionKind::Job, fragments.iter().map(|f| f.rows).sum()),
        (true, None) => (VersionKind::Edit, fragments.iter().map(|f| f.rows).sum()),
    };
    let (from, lance) = (head.map(|h| h.version), manifest.as_ref().map(|m| m.0.version));
    let advance = Advance { table: c.table, from, to, lance, kind, rows, job: c.job, files, coverage };
    let gone = if c.deletes.is_empty() {
        vec![]
    } else {
        let kept: HashSet<u64> = manifest.iter().flat_map(|m| m.0.fragments.iter().map(|f| f.id)).collect();
        let rep: HashSet<FileId> = replaced.iter().copied().collect();
        old.iter()
            .flat_map(|o| o.fragments.iter().map(|f| f.id))
            .chain(fragments.iter().map(|f| f.id.0))
            .filter(|id| manifest.is_some() && !kept.contains(id))
            .map(FileId)
            .filter(|id| !rep.contains(id))
            .collect()
    };
    Ok((advance, old, [widening, manifest], gone))
}

pub(crate) type Step = (Advance, Option<Arc<Manifest>>, [Option<Built>; 2], Vec<FileId>);

pub(crate) fn file_row(t: TableId, f: &FileRef, version: u64) -> Result<File> {
    let column = f.column();
    let value_type = column.as_ref().map(|c| f.schema.field_with_name(c).map(crate::schema::field_text));
    Ok(File {
        table_id: t,
        id: f.id,
        fragment: f.fragment(),
        op_key: f.op_key(),
        column_name: column,
        value_type: value_type.transpose()?,
        version,
        rows: f.rows,
        tail_start: f.tail.start,
        tail_end: f.tail.end,
        size: f.size,
        retired: None,
        extra: serde_json::to_string(&f.extra).expect("tail runs serialize"),
        span: f
            .span
            .as_ref()
            .map_or_else(String::new, |s| serde_json::to_string(s).expect("positions serialize")),
    })
}

fn extra(table: &Schema, f: &FileRef) -> arrow_schema::Schema {
    let new = f.schema.fields().iter().filter(|c| table.field(c.name()).is_none());
    arrow_schema::Schema::new(new.map(|c| c.as_ref().clone().with_nullable(true)).collect::<Vec<_>>())
}

fn relax(schema: &mut Schema, fragments: &[&FileRef]) {
    for c in &mut schema.fields {
        c.nullable |= fragments.iter().any(|f| f.schema.field_with_name(&c.name).is_err());
    }
}

fn widened(
    old: Arc<Manifest>,
    fragments: &[&FileRef],
    replaced: &[FileId],
) -> Result<(Arc<Manifest>, Option<Built>)> {
    let mut schema = old.schema.clone();
    for f in fragments {
        schema = schema.merge(&extra(&schema, f)).ctx("schema")?;
        for c in f.schema.fields() {
            schema = crate::schema::retyped(schema, c, replaced)?;
        }
    }
    relax(&mut schema, fragments);
    if schema == old.schema {
        return Ok((old, None));
    }
    schema.try_set_field_id(Some(old.max_field_id())).ctx("schema")?;
    let op = Operation::Project { schema, preserves_nullability: true };
    let built = build_manifest(Transaction::new(old.version, op, None), Some(&old), None, &[])?;
    Ok((Arc::new(built.0.clone()), Some(built)))
}

fn data_file(table: &Schema, f: &FileRef) -> Result<Fragment> {
    let names: Vec<&str> = f.schema.fields().iter().map(|c| c.name().as_str()).collect();
    let mut table = table.project(&names).ctx("schema")?;
    table.fields.sort_by_key(|c| names.iter().position(|n| *n == c.name));
    let (fields, columns) = lance_file::versions::data_file_columns(VERSION, &table);
    let name = f.path.filename().expect("file paths have names");
    let mut fragment = Fragment::new(f.id.0);
    fragment.files = vec![DataFile::new(name, fields, columns, VERSION, NonZero::new(f.size), None)];
    fragment.physical_rows = Some(f.rows as usize);
    Ok(fragment)
}

async fn creation(
    cat: &Catalog,
    t: TableId,
    made: Option<CatalogEdit>,
    recipes: &[Recipe],
) -> Result<Vec<CatalogEdit>> {
    let row = match made {
        Some(row) => row,
        None => CatalogEdit::Table(cat.table_row(t).await?),
    };
    let mut edits = vec![row];
    for r in recipes {
        edits.extend(cat.op(r.op_key).await?.map(CatalogEdit::Op));
        edits.push(CatalogEdit::Recipe(r.clone()));
    }
    Ok(edits)
}
