//! The commit round. For each table, one Lance manifest is built from the head this store knows
//! (Lance keeps the assigned fragment ids and resolves no conflicts: the coordinator is the only
//! committer) and written by plain PUT, with no transaction file; deletions are inline in the
//! manifest. A table whose change is only cell runs gets no manifest (O-D1): its catalog version
//! moves and its Lance version stays. The manifests go out in parallel, then one catalog
//! transaction moves every head, so a round whose PUTs do not all land is never visible, and its
//! retry overwrites the manifests that did land.

use crate::Ctx;
use crate::catalog::{Advance, Catalog, RoundRecord, on};
use crate::objstore::Store;
use crate::reconcile::CatalogEdit;
use crate::tables::{FileKind, FileRef, VERSION, deletions};
use crate::{cellrun_io, keep};
use fg_model::ids::{FileId, JobId, RowAddr, TableId};
use fg_model::record::{File, Head, VersionKind};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use lance::dataset::transaction::{Operation, RewriteGroup, Transaction};
use lance::datatypes::Schema;
use lance::table::format::{DataFile, Fragment, Manifest};
use lance_core::utils::deletion::DeletionVector;
use lance_table::io::deletion::write_deletion_file;
use object_store::path::Path;
use std::collections::BTreeMap;
use std::num::NonZero;
use std::sync::Arc;

/// Deletion vectors up to this size live in the manifest, so they cost no PUT.
const INLINE_DELETIONS: usize = 64 << 10;

/// One table's part of a round: new files and deleted rows.
#[derive(Clone, Debug)]
pub struct Change {
    pub table: TableId,
    pub files: Vec<FileRef>,
    pub deletes: Vec<RowAddr>,
    /// The job whose output this is; `None` for edits.
    pub job: Option<JobId>,
}

/// Commits every change of the round in one catalog transaction. The manifests build on the heads
/// this store knows, so a commit reads none back.
pub async fn commit(store: &Store, catalog: &Catalog, round: &[Change]) -> Result<()> {
    commit_with(store, catalog, round, RoundRecord::default()).await
}

/// `commit`, with the round's other catalog rows (`record`: chains, links, values, packs, run
/// swaps, retired files) in the same transaction; the advances are added here.
pub async fn commit_with(
    store: &Store,
    catalog: &Catalog,
    round: &[Change],
    record: RoundRecord,
) -> Result<()> {
    retired_packs(catalog, &record).await?;
    let retired =
        |t: TableId| record.retired.iter().filter(move |r| r.0 == t).map(|r| r.1).collect::<Vec<_>>();
    // A table the round only edits in the catalog gets a metadata-only version, once it has data.
    let mut round = round.to_vec();
    for t in record.edits.iter().map(|e| e.0).collect::<std::collections::BTreeSet<_>>() {
        if !round.iter().any(|c| c.table == t) && catalog.head_row(t).await?.is_some() {
            round.push(Change { table: t, files: vec![], deletes: vec![], job: None });
        }
    }
    // The edits of a table the round changes only by cell runs ride a manifest the round writes
    // anyway (O-D1), so that table keeps its Lance version.
    let data = |c: &Change| c.files.iter().any(|f| f.kind == FileKind::Fragment) || !c.deletes.is_empty();
    let mut fresh = std::collections::BTreeSet::new();
    for c in &round {
        if catalog.head_row(c.table).await?.is_none() {
            fresh.insert(c.table);
        }
    }
    let host = round.iter().find(|c| data(c) || fresh.contains(&c.table)).map(|c| c.table);
    let rides = |t: TableId| {
        host.is_some_and(|h| h != t) && round.iter().any(|c| c.table == t && !data(c)) && !fresh.contains(&t)
    };
    let edits = |t: TableId| {
        let held = |e: &&(TableId, CatalogEdit)| match host == Some(t) {
            true => e.0 == t || rides(e.0),
            false => e.0 == t && !rides(t),
        };
        record.edits.iter().filter(held).cloned().collect::<Vec<_>>()
    };
    let writes = |c: &Change| data(c) || fresh.contains(&c.table) || !edits(c.table).is_empty();
    let tags = |c: &Change| Some((record.round, c.job, round.iter().filter(|c| writes(c)).count()));
    let steps = round.iter().map(|c| step(store, catalog, c, retired(c.table), tags(c), edits(c.table)));
    let steps = try_join_all(steps).await?;
    let (mut advances, mut heads, mut record) = (vec![], vec![], record);
    for (advance, head, gone) in steps {
        record.retired.extend(gone.into_iter().map(|f| (advance.table, f)));
        advances.push(advance);
        heads.push(head);
    }
    catalog.commit(&RoundRecord { advances: [record.advances.clone(), advances].concat(), ..record }).await?;
    for (c, m) in round.iter().zip(heads) {
        m.into_iter().for_each(|m| store.committed(c.table, m));
    }
    Ok(())
}

/// Fails (retryably) when the round names a pack that a GC sweep marked: the sweep may delete it
/// once no round can still name it, so the writer uploads the blobs again.
async fn retired_packs(catalog: &Catalog, record: &RoundRecord) -> Result<()> {
    if record.packs.is_empty() {
        return Ok(());
    }
    let keys: Vec<String> = record.packs.iter().map(|p| format!("'{}{}'", crate::gc::MARK, p.id.0)).collect();
    let sql = format!("SELECT key FROM meta WHERE key IN ({})", keys.join(","));
    let marked: Vec<String> =
        on!(catalog, p => sqlx::query_scalar(sqlx::AssertSqlSafe(sql)).fetch_all(p).await).ctx("catalog")?;
    match marked.first() {
        Some(k) => Err(Error::Transient(format!("{k}: retired by GC; upload its blobs again"))),
        None => Ok(()),
    }
}

/// Applies the deletes of `c` that name fragments it adds (a writer voiding rows it wrote earlier
/// in the same part) to their deletion vectors, read at Lance version `read`; returns the others.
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
        let file = write_deletion_file(&base, f.id, read, &dv, store.lance(), INLINE_DELETIONS).await;
        f.deletion_file = file.ctx("deletions")?;
    }
    // One the round writes and wholly deletes (a view's row replaced at once) is never added.
    new.retain(|f| f.deletion_file.as_ref().and_then(|d| d.num_deleted_rows) != f.physical_rows);
    Ok(rest)
}

/// The Lance operation of `c` over `old`: a rewrite when it replaces fragments (`replaced`, a
/// compaction), else an append, or an update when it deletes rows (vectors read and written in
/// parallel; inline ones cost no request).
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
    for a in deletes {
        by.entry(a.file().0).or_default().push(a.offset());
    }
    let base = Path::from(store.table_path(c.table));
    let vectors = by.into_iter().map(|(id, offsets)| {
        let base = base.clone();
        async move {
            let fragment = old.fragments.iter().find(|f| f.id == id);
            let mut meta = fragment.ok_or_else(|| Error::NotFound(format!("fragment {id}")))?.clone();
            let had = deletions(store, c.table, &meta).await?;
            let dv: DeletionVector = had.iter().flat_map(|dv| dv.to_sorted_iter()).chain(offsets).collect();
            if Some(dv.len()) == meta.physical_rows {
                return Ok::<_, Error>(Err(id));
            }
            let file =
                write_deletion_file(&base, id, old.version, &dv, store.lance(), INLINE_DELETIONS).await;
            meta.deletion_file = file.ctx("deletions")?;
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

/// Writes the manifest of `c` unless it holds only cell runs, and returns its catalog step and
/// the new Lance head.
async fn step(
    store: &Store,
    catalog: &Catalog,
    c: &Change,
    replaced: Vec<FileId>,
    tags: crate::lancefile::Tags,
    mut edits: Vec<(TableId, CatalogEdit)>,
) -> Result<(Advance, Option<Arc<Manifest>>, Vec<FileId>)> {
    let (head, recipes) = futures::try_join!(catalog.head_row(c.table), catalog.recipes(c.table))?;
    let base = Path::from(store.table_path(c.table));
    let fragments: Vec<&FileRef> = c.files.iter().filter(|f| f.kind == FileKind::Fragment).collect();
    let cells_only = fragments.is_empty() && c.deletes.is_empty();
    let (old, manifest) = match head {
        Some(Head { version, lance, .. }) if cells_only && edits.is_empty() => {
            (Some(store.manifest(c.table, if lance == 0 { version } else { lance }).await?), None)
        }
        Some(Head { version, lance, .. }) => {
            let old = store.manifest(c.table, if lance == 0 { version } else { lance }).await?;
            let old = widened(store, &base, old, &fragments, &replaced).await?;
            let mut new = fragments.iter().map(|f| data_file(&old.schema, f)).collect::<Result<Vec<_>>>()?;
            let rest = void_new(store, c, old.version, &mut new).await?;
            let op = match cells_only {
                // Only catalog edits: the same data under a new version that records them.
                true => Operation::Project { schema: old.schema.clone(), preserves_nullability: true },
                false => operation(store, c, &old, new, &replaced, &rest).await?,
            };
            let tx = Transaction::new(old.version, op, None);
            let m = crate::lancefile::put_manifest(store, &base, tx, Some(&old), tags, &edits).await?;
            (Some(old), Some(Arc::new(m)))
        }
        None => {
            let created = crate::reconcile::creation(catalog, c.table, &recipes).await?;
            edits.splice(0..0, created.into_iter().map(|e| (c.table, e)));
            let first =
                fragments.first().ok_or_else(|| Error::Invalid("a new table needs a fragment".into()))?;
            let mut schema = Schema::try_from(first.schema.as_ref()).ctx("schema")?;
            for f in &fragments[1..] {
                schema = schema.merge(&extra(&schema, f)).ctx("schema")?;
            }
            relax(&mut schema, &fragments);
            schema.set_field_id(None);
            let mut fragments =
                fragments.iter().map(|f| data_file(&schema, f)).collect::<Result<Vec<_>>>()?;
            if !void_new(store, c, 0, &mut fragments).await?.is_empty() {
                return Err(Error::Invalid("a table's first commit deletes only rows it writes".into()));
            }
            let (config_upsert_values, initial_bases) = (None, None);
            let op = Operation::Overwrite { fragments, schema, config_upsert_values, initial_bases };
            (
                None,
                Some(Arc::new(
                    crate::lancefile::put_manifest(
                        store,
                        &base,
                        Transaction::new(0, op, None),
                        None,
                        tags,
                        &edits,
                    )
                    .await?,
                )),
            )
        }
    };
    let to = if let Some(h) = &head { h.version + 1 } else { catalog.first_version(c.table).await? };
    let lance_head = manifest.as_ref().or(old.as_ref()).expect("a table with a head has a manifest");
    let rows_of =
        |id: FileId| lance_head.fragments.iter().find(|f| f.id == id.0).and_then(|f| f.physical_rows);
    let (mut files, mut coverage) = (vec![], vec![]);
    for f in &c.files {
        files.push(file_row(c.table, f, to)?);
        // Cells of an op key that is no current recipe's still cover under that key.
        let current = recipes
            .iter()
            .find(|r| Some(&r.column_name) == f.column().as_ref() && Some(r.op_key) == f.op_key());
        let recipe = current.map(|r| r.recipe).or(f.op_key());
        let rows = rows_of(f.fragment()).map(|r| r as u64);
        let covered = rows.zip(recipe).and_then(|(rows, r)| cellrun_io::coverage(c.table, f, rows, r, None));
        coverage.extend(covered);
    }
    if !coverage.is_empty() {
        let before = if let Some(h) = &head { catalog.files(c.table, h.version).await? } else { vec![] };
        let live = before.into_iter().chain(files.clone()).filter(|f| !replaced.contains(&f.fragment));
        let live: Vec<_> = live.collect();
        for v in &mut coverage {
            v.files_read = keep::reads(&v.column_name, v.fragment, &recipes, &live);
        }
    }
    // A version that replaces files (compaction) is a system one and adds no rows.
    let (kind, rows) = match (replaced.is_empty(), c.job) {
        (false, _) => (VersionKind::System, 0),
        (true, None) if cells_only && c.files.is_empty() => (VersionKind::System, 0),
        (true, Some(_)) => (VersionKind::Job, fragments.iter().map(|f| f.rows).sum()),
        (true, None) => (VersionKind::Edit, fragments.iter().map(|f| f.rows).sum()),
    };
    let (from, lance) = (head.map(|h| h.version), manifest.as_ref().map(|m| m.version));
    let advance = Advance { table: c.table, from, to, lance, kind, rows, job: c.job, files, coverage };
    // A fragment whose every row is deleted leaves the Lance version, so it leaves the live files:
    // an older one, or one this round writes and deletes.
    let kept = |id: &u64| manifest.as_ref().is_none_or(|m| m.fragments.iter().any(|f| f.id == *id));
    let old_ids = old.iter().flat_map(|o| o.fragments.iter().map(|f| f.id));
    let ids = old_ids.chain(fragments.iter().map(|f| f.id.0));
    let gone = ids.filter(|id| !kept(id)).map(FileId).filter(|id| !replaced.contains(id)).collect();
    Ok((advance, manifest, gone))
}

/// The catalog row of written file `f` of `t`, committed at `version`.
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
    })
}

/// The Lance fragment of a written data file, its fields mapped to the table's field ids.
/// The fields of `f` that `table` lacks, nullable: the table's other fragments lack them.
fn extra(table: &Schema, f: &FileRef) -> arrow_schema::Schema {
    let new = f.schema.fields().iter().filter(|c| table.field(c.name()).is_none());
    arrow_schema::Schema::new(new.map(|c| c.as_ref().clone().with_nullable(true)).collect::<Vec<_>>())
}

/// Makes nullable each column some of `fragments` lack: those rows read it as null.
fn relax(schema: &mut Schema, fragments: &[&FileRef]) {
    for c in &mut schema.fields {
        c.nullable |= fragments.iter().any(|f| f.schema.field_with_name(&c.name).is_err());
    }
}

/// `old`, or a version of it whose schema also has the columns `fragments` bring (a writer
/// yielding records of several types): the new fields read null in the older fragments.
async fn widened(
    store: &Store,
    base: &Path,
    old: Arc<Manifest>,
    fragments: &[&FileRef],
    replaced: &[FileId],
) -> Result<Arc<Manifest>> {
    let mut schema = old.schema.clone();
    for f in fragments {
        schema = schema.merge(&extra(&schema, f)).ctx("schema")?;
        for c in f.schema.fields() {
            schema = crate::schema::retyped(schema, c, replaced)?;
        }
    }
    relax(&mut schema, fragments);
    if schema == old.schema {
        return Ok(old);
    }
    schema.try_set_field_id(Some(old.max_field_id())).ctx("schema")?;
    let op = Operation::Project { schema, preserves_nullability: true };
    let tx = Transaction::new(old.version, op, None);
    Ok(Arc::new(crate::lancefile::put_manifest(store, base, tx, Some(&old), None, &[]).await?))
}

fn data_file(table: &Schema, f: &FileRef) -> Result<Fragment> {
    // The file's own columns, in its order, under the table's field ids: a fragment may hold a
    // subset of the table's (the others read null, as Lance reads a field no data file covers),
    // and a column it holds untyped (all null) maps to no field, so it reads null in any type.
    let mut own = Schema::try_from(f.schema.as_ref()).ctx("schema")?;
    for c in &mut own.fields {
        let t = table.field(&c.name).ok_or_else(|| Error::Invalid(format!("no field {}", c.name)))?;
        match c.data_type() {
            arrow_schema::DataType::Null => c.id = -2,
            _ => crate::schema::keep_ids(c, t, &mut 0),
        }
    }
    let (fields, columns) = lance_file::versions::data_file_columns(VERSION, &own);
    let name = f.path.filename().expect("file paths have names");
    let data = DataFile::new(name, fields, columns, VERSION, NonZero::new(f.size), None);
    let mut fragment = Fragment::new(f.id.0);
    fragment.files = vec![data];
    fragment.physical_rows = Some(f.rows as usize);
    Ok(fragment)
}
