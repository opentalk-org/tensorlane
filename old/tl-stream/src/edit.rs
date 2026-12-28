//! Joined edit decoding and shared selected-block merge. Raw SDK bytes
//! can only enter as inline values, never as storage descriptors.
pub(crate) mod changes;
pub(crate) mod files;
pub(crate) mod merge;
pub(crate) use changes::{EditChanges, changed_fields};
pub(crate) use merge::EditBlock;

use crate::block::BlockInfo;
use arrow_array::{Array, RecordBatch, StringArray, UInt64Array};
use arrow_select::take::take_record_batch;
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_columns::primary_keys;
use tl_core::{Error, Hash, Result, invalid};
use tl_graph::{Field, Schema, TypeSpec};
use tl_pack::{ReadGrant, WorkerBlobs};

/// One staged edit page as the node that parses it receives it.
#[derive(Serialize, Deserialize)]
pub struct EditInput {
    pub groupings: Vec<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub patch_fields: Vec<usize>,
    pub files: Vec<Attachment>,
    pub schema: Schema,
    pub by_id: bool,
    pub delete: bool,
    pub read: ReadGrant,
}
#[derive(Serialize, Deserialize)]
pub struct Attachment {
    pub column: usize,
    pub row: usize,
    pub parts: Vec<ReadGrant>,
}

/// The fields of rows selected by `_id`, after any replaced values.
pub fn edit_fields(schema: &Schema, delete: bool) -> Schema {
    let mut fields = if delete { Vec::new() } else { schema.clone() };
    fields.push(Field::new("_id", TypeSpec::Str));
    fields
}

/// Split the `_id` selector column off edited rows.
pub fn take_row_selectors(rows: &mut RecordBatch, schema: &Schema, delete: bool) -> Result<Vec<String>> {
    let n = if delete { 0 } else { schema.len() };
    let invalid_id = || invalid("expected an _id selector");
    if rows.num_columns() != n + 1 || rows.schema_ref().field(n).name() != "_id" {
        return Err(invalid_id());
    }
    let ids = rows
        .column(n)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(invalid_id)?
        .iter()
        .map(|s| s.map(str::to_owned).ok_or_else(invalid_id))
        .collect::<Result<_>>()?;
    if !delete {
        rows.remove_column(n);
    }
    Ok(ids)
}

impl EditInput {
    pub fn fields(&self) -> Schema {
        if self.by_id {
            return edit_fields(&self.schema, self.delete);
        }
        self.schema.iter().filter(|f| !self.delete || f.key).cloned().collect()
    }
    pub async fn decode(
        &self,
        schema: arrow_schema::SchemaRef,
        blobs: &mut WorkerBlobs<'_>,
    ) -> Result<(RecordBatch, Vec<Hash>, Vec<Hash>, Vec<(Hash, u64)>)> {
        let (mut rows, stored) =
            tl_columns::decode_json_batch(tl_columns::inline_schema(schema), &self.read.download().await?)?;
        let ids = self.by_id.then(|| take_row_selectors(&mut rows, &self.schema, self.delete)).transpose()?;
        let fields = if self.delete { self.fields() } else { self.schema.clone() };
        let (rows, hashes) = self.verify_files(rows, &stored, blobs).await?;
        let rows = tl_pack::upload_blobs(&mut *blobs, &fields, rows, false).await?;
        blobs.flush().await?;
        tl_columns::validate_batch(&fields, &rows)?;
        let keys = match ids {
            Some(ids) => ids,
            None => primary_keys(&fields, &rows)?,
        };
        let stored = stored.iter().map(|file| (file.hash(), file.len())).collect();
        Ok((rows, keys, hashes, stored))
    }

    pub async fn apply(
        &self,
        rows: &RecordBatch,
        part: EditBlock,
        blobs: &mut WorkerBlobs<'_>,
    ) -> Result<(EditChanges, Option<(BlockInfo, bytes::Bytes)>)> {
        let mut old = Vec::new();
        let (inline, batch) = if part.columns.is_empty() {
            (
                vec![],
                take_record_batch(rows, &UInt64Array::from(part.indices.clone()))
                    .map_err(tl_core::runtime)?,
            )
        } else {
            part.merge_inner(&self.schema, (!self.delete).then_some(rows), Some(&mut *blobs), Some(&mut old))
                .await?
        };
        blobs.flush().await?;
        let changes = self.compare(&old, &batch, &part.indices, inline)?;
        drop(old);
        if batch.num_rows() == 0 {
            return Ok((changes, None));
        }
        let pack = BlockInfo::encode(&self.schema, None, stream::iter([Ok(batch)]))
            .try_next()
            .await?
            .ok_or(Error::PlanStale)?;
        Ok((changes, Some(pack)))
    }

    async fn verify_files(
        &self,
        rows: RecordBatch,
        stored: &[tl_columns::StoredFile],
        blobs: &mut WorkerBlobs<'_>,
    ) -> Result<(RecordBatch, Vec<Hash>)> {
        let mut values = files::Attachments::new();
        if self.delete && !stored.is_empty() {
            return Err(Error::PlanStale);
        }
        files::place_files(&rows, &self.schema, stored, &mut values)?;
        let mut hashes = Vec::new();
        for file in &self.files {
            if self.delete || file.parts.is_empty() {
                return Err(Error::PlanStale);
            }
            files::check_attachment_cell(&rows, &self.schema, file.column, file.row)?;
            let mut digest = blake3::Hasher::new();
            let mut len = 0u64;
            let mut chunks = stream::iter(&file.parts).map(ReadGrant::download).buffered(4);
            while let Some(bytes) = chunks.try_next().await? {
                digest.update(&bytes);
                len = len.checked_add(bytes.len() as u64).ok_or(Error::PlanStale)?;
            }
            let hash = digest.finalize();
            let value = files::attachment_descriptor(hash.as_bytes(), len);
            if values.entry(file.column).or_default().insert(file.row, value).is_some() {
                return Err(Error::PlanStale);
            }
            hashes.push(hash.to_hex().to_string());
        }
        Ok((files::apply_attachments(rows, values, blobs).await?, hashes))
    }
}
