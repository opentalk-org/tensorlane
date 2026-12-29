//! Files that clients upload, and edits whose rows refer to them.
use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch};
use arrow_schema::{DataType, Schema as ArrowSchema};
use bytes::Bytes;
use tl_api::Permission;
use tl_columns::{StoredFile, has_blob_descriptors, visible_blobs};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_objects::ByteStream;
use tl_run::Caller;
use tl_storage::Storage;
use tl_tables::{BlobRefs, EditOp, TableStore, WriteContext, blob_len};
use tl_types::{BlobExtent, BlobLocation, Commit, RawHash, TableRoot};

use crate::access;
use crate::engine::LocalEngine;
use crate::plan::{Resolved, SCOPE};
use crate::rows::hex;

/// Longest time that an uploaded file waits for a row.
const MAX_WAIT_S: u64 = 7 * 24 * 3600;

/// The rows of a decoded edit with the descriptors of `files` in the cells that name them. A page holds its files
/// in one layout, so rows with other files start a new page.
pub fn with_files(batch: &RecordBatch, files: &[StoredFile]) -> Result<Vec<RecordBatch>> {
    if files.is_empty() {
        return Ok(vec![batch.clone()]);
    }
    let mut cells = Map::<usize, Map<usize, [u8; 52]>>::new();
    for file in files {
        let column = batch.schema().index_of(&file.field).map_err(|e| Error::Schema(e.to_string()))?;
        if cells.entry(file.row).or_default().insert(column, file.descriptor).is_some() {
            return Err(invalid(format!("two files for {} of row {}", file.field, file.row)));
        }
    }
    if cells.last_key_value().is_some_and(|(row, _)| *row >= batch.num_rows()) {
        return Err(invalid("a file belongs to no row"));
    }
    // Rows of one layout, without those between them that name no file.
    let mut pages = Vec::<Range<usize>>::new();
    let mut end = 0;
    for (&row, named) in &cells {
        match pages.last_mut().filter(|page| page.end == row && cells[&page.start].keys().eq(named.keys())) {
            Some(page) => page.end += 1,
            None => {
                pages.extend((end < row).then_some(end..row));
                pages.push(row..row + 1);
            }
        }
        end = row + 1;
    }
    pages.extend((end < batch.num_rows()).then_some(end..batch.num_rows()));
    let page = |rows: Range<usize>| {
        let page = batch.slice(rows.start, rows.len());
        let (mut fields, mut columns) = (page.schema().fields().to_vec(), page.columns().to_vec());
        for column in cells.get(&rows.start).into_iter().flat_map(Map::keys) {
            let descriptors = rows.clone().map(|row| cells[&row][column]);
            let descriptors = FixedSizeBinaryArray::try_from_iter(descriptors).map_err(runtime)?;
            let layout = DataType::FixedSizeBinary(52);
            fields[*column] = Arc::new(fields[*column].as_ref().clone().with_data_type(layout));
            columns[*column] = Arc::new(descriptors) as ArrayRef;
        }
        let schema = ArrowSchema::new_with_metadata(fields, page.schema().metadata().clone());
        RecordBatch::try_new(Arc::new(schema), columns).map_err(runtime)
    };
    pages.into_iter().map(page).collect()
}

fn batch_of(op: &EditOp) -> Option<&RecordBatch> {
    match op {
        EditOp::Append(batch) | EditOp::Upsert { batch, .. } | EditOp::UpsertId { batch, .. } => Some(batch),
        EditOp::DeleteKeys { .. } | EditOp::DeleteId { .. } => None,
    }
}

fn batch_mut(op: &mut EditOp) -> Option<&mut RecordBatch> {
    match op {
        EditOp::Append(batch) | EditOp::Upsert { batch, .. } | EditOp::UpsertId { batch, .. } => Some(batch),
        EditOp::DeleteKeys { .. } | EditOp::DeleteId { .. } => None,
    }
}

/// The hashes of `wanted` that `found` lacks.
fn missing(wanted: &Map<RawHash, u64>, found: &BlobRefs) -> Set<RawHash> {
    let found: Set<_> = found.keys().map(|key| key.blake3).collect();
    wanted.keys().filter(|hash| !found.contains(*hash)).copied().collect()
}

impl LocalEngine {
    /// Store a file, and keep it for `ttl_s` seconds without a row that refers to it. Returns its descriptor.
    pub(crate) async fn put_blob(&self, caller: &Caller, data: Bytes, ttl_s: u64) -> Result<[u8; 52]> {
        access::enter(&self.config().store_id, caller, Permission::Edit)?;
        if !(1..=MAX_WAIT_S).contains(&ttl_s) {
            return Err(invalid(format!("a file can wait for its row for 1 to {MAX_WAIT_S} seconds")));
        }
        self.stores().tables().hold_blob(SCOPE, data, ttl_s * 1000).await
    }

    /// Bytes of a file that some table of a version refers to, which the caller may read.
    pub(crate) async fn read_blob(
        &self,
        caller: &Caller,
        reference: &str,
        descriptor: &[u8; 52],
        range: Option<Range<u64>>,
    ) -> Result<ByteStream> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let len = blob_len(descriptor);
        if range.as_ref().is_some_and(|range| range.start > range.end || range.end > len) {
            return Err(invalid(format!("the range is outside of a file of {len} bytes")));
        }
        let Resolved { commit, .. } = self.resolve_for(&access, reference).await?;
        let tables = self.tables_of(&commit);
        let cell = cell(descriptor)?;
        for (root, column) in self.files_of(&access, &commit).await? {
            if !tables.shown_blobs(root, column, &cell).await?.is_empty() {
                let extent = tables.resolve_blob(root, column, descriptor).await?;
                if extent.len == len {
                    return tables.storage().read_stream(&extent, range).await;
                }
            }
        }
        Err(absent(&descriptor[..32]))
    }

    /// Columns with files that the caller may read.
    async fn files_of<'c>(
        &self,
        access: &access::Access<'_>,
        commit: &'c Commit,
    ) -> Result<Vec<(&'c TableRoot, usize)>> {
        let mut found = Set::new();
        for (name, view) in self.views(commit).await? {
            if access.sees(&name) {
                let files = view.columns.into_iter().filter(|(field, ..)| field.ty.contains_blob());
                found.extend(files.map(|(_, target, column)| (target, column)));
            }
        }
        let root = |(target, column)| Some((commit.tables.get(&target)?, column));
        Ok(found.into_iter().filter_map(root).collect())
    }

    /// Find the files that the rows of an edit refer to: in the edited table, among the uploads, or in another
    /// table that the caller may read. Anything else does not exist for them.
    pub(crate) async fn locate_files<'o>(
        &self,
        caller: &Caller,
        (commit, tables): (&Commit, &TableStore),
        root: &TableRoot,
        ops: &'o [EditOp],
    ) -> Result<(Cow<'o, [EditOp]>, WriteContext)> {
        let mut context = WriteContext::default();
        for column in ops.iter().filter_map(batch_of).flat_map(|batch| batch.columns().iter().enumerate()) {
            if has_blob_descriptors(column.1.data_type()) {
                context.blobs.entry(column.0).or_default();
            }
        }
        if context.blobs.is_empty() {
            return Ok((Cow::Borrowed(ops), context));
        }
        let mut others = None;
        for (&column, refs) in &mut context.blobs {
            let mut wanted = Map::new();
            let arrays: Vec<_> =
                ops.iter().filter_map(batch_of).filter_map(|b| b.columns().get(column)).collect();
            for descriptor in arrays.iter().flat_map(|array| visible_blobs(array)) {
                let descriptor: &[u8; 52] = descriptor.try_into().map_err(runtime)?;
                let hash = *descriptor.first_chunk().ok_or_else(|| runtime("a file without a hash"))?;
                if wanted.insert(hash, blob_len(descriptor)).is_some_and(|len| len != blob_len(descriptor)) {
                    return Err(absent(&hash));
                }
            }
            for array in &arrays {
                refs.extend(tables.shown_blobs(root, column, array).await?);
            }
            for hash in missing(&wanted, refs) {
                refs.extend(tables.held_blob(&hash).await?);
            }
            if !missing(&wanted, refs).is_empty() {
                if others.is_none() {
                    // A token that only edits has nothing to take files from.
                    others = Some(match access::enter(&self.config().store_id, caller, Permission::Read) {
                        Ok(access) => self.files_of(&access, commit).await?,
                        Err(_) => Vec::new(),
                    });
                }
                for (root, other) in others.iter().flatten() {
                    for array in &arrays {
                        refs.extend(tables.shown_blobs(root, *other, array).await?);
                    }
                    if missing(&wanted, refs).is_empty() {
                        break;
                    }
                }
            }
            if let Some(hash) = missing(&wanted, refs).first() {
                return Err(absent(hash));
            }
            if let Some((key, _)) = refs.iter().find(|(key, blob)| wanted[&key.blake3] != stored_len(blob)) {
                return Err(absent(&key.blake3));
            }
        }
        let mut ops = ops.to_vec();
        for batch in ops.iter_mut().filter_map(batch_mut) {
            *batch = tables.outline(SCOPE, batch, &mut context.blobs).await?;
        }
        Ok((Cow::Owned(ops), context))
    }
}

fn stored_len(blob: &BlobExtent) -> u64 {
    match blob.location {
        BlobLocation::Packed { len, .. } | BlobLocation::Standalone { len, .. } => len,
    }
}

fn cell(descriptor: &[u8; 52]) -> Result<ArrayRef> {
    let cell = FixedSizeBinaryArray::try_from_iter(std::iter::once(descriptor)).map_err(runtime)?;
    Ok(Arc::new(cell))
}

fn absent(hash: &[u8]) -> Error {
    let hash = hash.try_into().map(|hash: RawHash| hex(&hash)).unwrap_or_default();
    Error::NotFound(format!("no stored file {hash}"))
}
