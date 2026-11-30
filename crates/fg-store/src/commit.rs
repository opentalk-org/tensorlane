//! The commit round. For each table, one Lance manifest is built from the catalog head (Lance keeps
//! the assigned fragment ids and resolves no conflicts: the coordinator is the only committer) and
//! written by plain PUT, with no transaction file; deletions are inline in the manifest. The
//! manifests go out in parallel, then one catalog transaction moves every head, so a round whose
//! PUTs do not all land is never visible, and its retry overwrites the manifests that did land.

use crate::Ctx;
use crate::catalog::{Advance, Catalog};
use crate::cellrun_io;
use crate::objstore::Store;
use crate::tables::{FileKind, FileRef, VERSION, deletions, write_fragment};
use arrow_array::RecordBatch;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, JobId, RowAddr, TableId};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use lance::dataset::transaction::{Operation, Transaction};
use lance::datatypes::Schema;
use lance::table::format::{DataFile, Fragment, Manifest, ManifestBuildConfig};
use lance_core::utils::deletion::DeletionVector;
use lance_table::io::commit::write_manifest_file_to_path;
use lance_table::io::commit::{CommitHandler, ManifestNamingScheme, UnsafeCommitHandler};
use lance_table::io::deletion::write_deletion_file;
use object_store::path::Path;
use std::collections::BTreeMap;
use std::num::NonZero;
use std::ops::Range;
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
    let steps = try_join_all(round.iter().map(|c| manifest(store, catalog, c))).await?;
    let (advances, heads): (Vec<Advance>, Vec<Arc<Manifest>>) = steps.into_iter().unzip();
    catalog.commit(&advances).await?;
    round.iter().zip(heads).for_each(|(c, m)| store.committed(c.table, m));
    Ok(())
}

async fn put_manifest(
    store: &Store,
    base: &Path,
    tx: Transaction,
    current: Option<&Manifest>,
) -> Result<Manifest> {
    let config = ManifestBuildConfig::new().with_disable_transaction_file(true);
    let (mut manifest, indices) = tx.build_manifest(current, vec![], "", &config).ctx("manifest")?;
    let put = UnsafeCommitHandler.commit(
        &mut manifest,
        Some(indices),
        base,
        store.lance(),
        write_manifest_file_to_path,
        ManifestNamingScheme::V2,
        None,
    );
    put.await.map_err(|e| Error::Failed(format!("manifest: {e:?}")))?;
    Ok(manifest)
}

/// Writes the manifest of `c` and returns its catalog step and the new head.
async fn manifest(store: &Store, catalog: &Catalog, c: &Change) -> Result<(Advance, Arc<Manifest>)> {
    let head = catalog.head(c.table).await?;
    let base = Path::from(store.table_path(c.table));
    let fragments = c.files.iter().filter(|f| f.kind == FileKind::Fragment);
    let old = match head {
        Some(v) => store.manifest(c.table, v).await?,
        None => {
            let first = fragments
                .clone()
                .next()
                .ok_or_else(|| Error::Invalid("a new table needs a fragment".into()))?;
            let schema = Schema::try_from(first.schema.as_ref()).ctx("schema")?;
            let op = Operation::Overwrite {
                fragments: vec![],
                schema,
                config_upsert_values: None,
                initial_bases: None,
            };
            Arc::new(put_manifest(store, &base, Transaction::new(0, op, None), None).await?)
        }
    };
    let (read, fragment) = (old.version, |id: u64| old.fragments.iter().find(|f| f.id == id));
    let new = fragments.map(|f| data_file(&old.schema, f)).collect::<Result<Vec<_>>>()?;
    let mut deletes: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    for a in &c.deletes {
        deletes.entry(a.file().0).or_default().push(a.offset());
    }
    let (mut updated, mut removed) = (vec![], vec![]);
    for (id, offsets) in deletes {
        let mut meta = fragment(id).ok_or_else(|| Error::NotFound(format!("fragment {id}")))?.clone();
        let old = deletions(store, c.table, &meta).await?;
        let dv: DeletionVector = old.iter().flat_map(|dv| dv.to_sorted_iter()).chain(offsets).collect();
        if Some(dv.len()) == meta.physical_rows {
            removed.push(id);
            continue;
        }
        let file = write_deletion_file(&base, id, read, &dv, store.lance(), INLINE_DELETIONS).await;
        meta.deletion_file = file.ctx("deletions")?;
        updated.push(meta);
    }
    let op = match (updated.is_empty() && removed.is_empty(), new.clone()) {
        (true, fragments) => Operation::Append { fragments },
        (false, new_fragments) => Operation::Update {
            removed_fragment_ids: removed,
            updated_fragments: updated,
            new_fragments,
            fields_modified: vec![],
            compacted_sstables: vec![],
            mem_wal_dir_id: None,
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: None,
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        },
    };
    let head_manifest = put_manifest(store, &base, Transaction::new(read, op, None), Some(&old)).await?;
    let to = head_manifest.version;
    let rows_of = |id: FileId| {
        let new = new.iter().find(|f| f.id == id.0).and_then(|f| f.physical_rows);
        new.or_else(|| fragment(id.0).and_then(|f| f.physical_rows))
    };
    let mut files = vec![];
    let mut coverage = vec![];
    for f in &c.files {
        let (column, op_key) = match &f.kind {
            FileKind::Fragment => (None, None),
            FileKind::Cells { column, op_key, .. } => (Some(column.clone()), Some(*op_key)),
        };
        let value_type =
            column.as_ref().map(|c| f.schema.field_with_name(c).map(|f| f.data_type().to_string()));
        files.push(File {
            table_id: c.table,
            id: f.id,
            fragment: f.fragment(),
            column_name: column,
            op_key,
            value_type: value_type.transpose()?,
            version: to,
            rows: f.rows,
            tail_start: f.tail.start,
            tail_end: f.tail.end,
        });
        let rows = rows_of(f.fragment()).map(|r| r as u64);
        coverage.extend(rows.and_then(|rows| cellrun_io::coverage(c.table, f, rows, None)));
    }
    let rows = new.iter().filter_map(|f| f.physical_rows).sum::<usize>() as u64;
    let advance = Advance { table: c.table, from: head, to, rows, job: c.job, files, coverage };
    Ok((advance, Arc::new(head_manifest)))
}

/// The Lance fragment of a written data file, its fields mapped to the table's field ids.
fn data_file(table: &Schema, f: &FileRef) -> Result<Fragment> {
    let schema = Schema::try_from(f.schema.as_ref()).ctx("schema")?;
    let names = |s: &Schema| s.fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>();
    if names(&schema) != names(table) {
        let (have, want) = (names(&schema), names(table));
        return Err(Error::Invalid(format!("fragment columns {have:?}, table columns {want:?}")));
    }
    let (fields, columns) = lance_file::versions::data_file_columns(VERSION, table);
    let name = f.path.filename().expect("file paths have names");
    let data = DataFile::new(name, fields, columns, VERSION, NonZero::new(f.size), None);
    let mut fragment = Fragment::new(f.id.0);
    fragment.files = vec![data];
    fragment.physical_rows = Some(f.rows as usize);
    Ok(fragment)
}

/// Moves one cell of `column` from the deleted row `from` to row `to` of the re-inserted rows.
#[derive(Clone, Debug)]
pub struct Carry {
    pub from: RowAddr,
    pub to: u32,
    pub column: String,
}

/// Deletes `delete` and re-inserts `rows` as a new fragment, with the carried cells as one run per
/// column on it, in one version. `ids` are file ids to use.
#[derive(Clone, Debug)]
pub struct Reinsert {
    pub table: TableId,
    pub delete: Vec<RowAddr>,
    pub rows: RecordBatch,
    pub carry: Vec<Carry>,
    pub ids: Range<u64>,
}

/// Returns the written files: the fragment, then one cell run per carried column.
pub async fn reinsert(store: &Store, catalog: &Catalog, e: Reinsert) -> Result<Vec<FileRef>> {
    let t = e.table;
    let mut ids = e.ids.map(FileId);
    let mut next = || ids.next().ok_or_else(|| Error::Invalid("re-insert: out of file ids".into()));
    let fragment = next()?;
    let mut written = vec![write_fragment(store, t, fragment, &e.rows).await?];
    let head = catalog.head(t).await?.ok_or_else(|| Error::NotFound(format!("table {}", t.0)))?;
    let (recipes, files) = (catalog.recipes(t).await?, catalog.files(t, head).await?);
    let mut columns: BTreeMap<&str, Vec<&Carry>> = BTreeMap::new();
    for c in &e.carry {
        columns.entry(&c.column).or_default().push(c);
    }
    for (column, mut carry) in columns {
        let recipe = recipes.iter().find(|r| r.column_name == column);
        let op_key = recipe.ok_or_else(|| Error::Invalid(format!("no recipe for {column}")))?.op_key;
        carry.sort_by_key(|c| c.to);
        let sources: Vec<FileId> = carry.iter().map(|c| c.from.file()).collect();
        let runs = files.iter().filter(|f| sources.contains(&f.fragment) && f.id != f.fragment);
        let runs = runs.filter(|f| f.column_name.as_deref() == Some(column) && f.op_key == Some(op_key));
        let runs: Vec<CellRun> = try_join_all(runs.map(|f| cellrun_io::read(store, f))).await?;
        let picked = carry.iter().map(|c| (c.to, cellrun_io::cell(&runs, c.from, op_key)));
        let picked: Vec<_> = picked.filter_map(|(to, cell)| Some((to, cell?))).collect();
        if picked.is_empty() {
            continue;
        }
        let run = cellrun_io::gather(fragment, column, op_key, &runs, &picked)?;
        written.push(cellrun_io::write(store, t, next()?, &run).await?);
    }
    let change = Change { table: t, files: written.clone(), deletes: e.delete, job: None };
    commit(store, catalog, &[change]).await?;
    Ok(written)
}
