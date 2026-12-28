//! One encoded output block. The worker builds it, the owner validates it
//! before granting an upload and records it once the upload is verified.
pub(crate) mod ports;

use crate::{
    edit::{EditBlock, changed_fields},
    inputs::RemoteInputs,
};
use arrow_array::RecordBatch;
use bytes::Bytes;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use serde::{Deserialize, Serialize};
use tl_catalog::TableRoot;
use tl_columns::{filter_ordinals, primary_keys, take_joined};
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::Schema;
use tl_pack::{ColumnBounds, References};
use tl_run::ArtifactId;

/// A merged block's inline columns and, per changed field, its changed positions.
type Replacement = (Vec<usize>, Map<usize, Vec<u64>>);

#[derive(Clone, Serialize, Deserialize)]
pub struct BlockInfo {
    pub schema: Hash,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bounds: Vec<ColumnBounds>,
    pub rows: u64,
    pub columns: Vec<(ArtifactId, u64, [u8; 32])>,
    pub keys: Vec<Hash>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inline: Vec<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<(usize, Vec<(ArtifactId, u64)>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub positions: Vec<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<Replacement>,
    /// This block's bytes precede the next block's in one uploaded object.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared: bool,
}

impl BlockInfo {
    /// Uploads this block's bytes together with the block sent after it.
    pub fn share(&mut self, shared: bool) {
        self.shared = shared;
    }

    pub fn is_shared(&self) -> bool {
        self.shared
    }

    pub fn ranges(&self) -> impl Iterator<Item = (Hash, std::ops::Range<usize>)> + '_ {
        let mut start = 0;
        self.columns.iter().map(move |(_, len, digest)| {
            let from = start;
            start += *len as usize;
            (blake3::Hash::from(*digest).to_hex().to_string(), from..start)
        })
    }

    pub fn encode<'a>(
        schema: &'a Schema,
        assignment: Option<(&'a RemoteInputs, tl_pack::WorkerBlobs<'a>)>,
        batches: impl Stream<Item = Result<RecordBatch>> + Send + 'a,
    ) -> BoxStream<'a, Result<(Self, Bytes)>> {
        let (inputs, blobs) = assignment.unzip();
        let widths = inputs.map_or(&[][..], |i| i.widths.as_slice());
        let merges = inputs.and_then(|i| i.selected.as_ref()).and_then(|s| s.merge.get(""));
        let state = (batches.boxed().fuse(), None::<RecordBatch>, widths.iter(), blobs);
        stream::try_unfold(state, move |(mut batches, mut pending, mut sizes, mut blobs)| async move {
            let index = widths.len() - sizes.len();
            let width = sizes.next().copied().unwrap_or(TableRoot::BLOCK_ROWS);
            if width > TableRoot::BLOCK_ROWS
                || width == 0 && merges.and_then(|m| m.get(index)).is_none_or(|p| p.original.is_empty())
            {
                return Err(invalid("invalid alignment width"));
            }
            let mut rows = 0;
            let mut parts = Vec::new();
            let mut memory = 64usize << 20;
            // Descriptors registered for this block start empty; values
            // promoted below belong to it.
            if let Some(sink) = blobs.as_mut() {
                sink.reset();
            }
            while rows < width {
                let frame = if let Some(rest) = pending.take() {
                    rest
                } else if let Some(batch) = batches.try_next().await? {
                    if batch.num_columns() > schema.len() {
                        filter_ordinals(&batch, schema.len())?;
                        tl_columns::validate_prefix(schema, &batch)?;
                    } else {
                        tl_columns::validate_batch(schema, &batch)?;
                    }
                    // Store values above the inline limit before they count
                    // against the block: 2048 large values never fit in memory.
                    // A temporary block keeps fingerprints only: its values were
                    // delivered to consumers and never reach object storage.
                    match blobs.as_mut() {
                        Some(sink) => {
                            let transient = sink.is_temp();
                            tl_pack::upload_blobs(&mut *sink, schema, batch, transient).await?
                        }
                        None => batch,
                    }
                } else {
                    break;
                };
                if frame.num_rows() == 0 {
                    continue;
                }
                let take = frame.num_rows().min(width - rows);
                memory = memory
                    .checked_sub(frame.get_array_memory_size())
                    .ok_or_else(|| invalid("joined output block exceeds 64 MiB"))?;
                if take < frame.num_rows() {
                    pending = Some(frame.slice(take, frame.num_rows() - take));
                }
                parts.push(frame.slice(0, take));
                rows += take;
            }
            if rows == 0 && width != 0 {
                return Ok(None);
            }
            let selected = merges.map(|m| m.get(index).ok_or(Error::PlanStale)).transpose()?;
            if selected.is_some() && rows != width {
                return Err(invalid("incomplete selected block"));
            }
            let block = Self::pack(schema, parts, selected, blobs.as_mut()).await?;
            Ok(Some((block, (batches, pending, sizes, blobs))))
        })
        .boxed()
    }

    pub async fn port(
        schema: &Schema,
        inputs: &RemoteInputs,
        port: &str,
        index: usize,
        parts: Vec<RecordBatch>,
        mut blobs: tl_pack::WorkerBlobs<'_>,
    ) -> Result<(Self, Bytes)> {
        for part in &parts {
            tl_columns::validate_batch(schema, part)?;
        }
        let merge = inputs
            .selected
            .as_ref()
            .and_then(|s| s.merge.get(port))
            .map(|m| m.get(index).ok_or(Error::PlanStale))
            .transpose()?;
        if let Some(width) = inputs.widths.get(index)
            && parts.iter().map(RecordBatch::num_rows).sum::<usize>() != *width
        {
            return Err(invalid("invalid port block width"));
        }
        blobs.reset();
        Self::pack(schema, parts, merge, Some(&mut blobs)).await
    }

    async fn pack(
        schema: &Schema,
        mut parts: Vec<RecordBatch>,
        merge: Option<&EditBlock>,
        mut blobs: Option<&mut tl_pack::WorkerBlobs<'_>>,
    ) -> Result<(Self, Bytes)> {
        if let Some(sink) = blobs.as_deref_mut() {
            tl_pack::unify_blob_layout(sink, schema, &mut parts, false).await?;
        }
        let mut replacement = None;
        let mut batch = if let Some(part) = merge {
            let computed = if parts.is_empty() { None } else { Some(take_joined(&mut parts)?) };
            let mut old = Vec::new();
            let (inline, batch) =
                part.merge_inner(schema, computed.as_ref(), blobs.as_deref_mut(), Some(&mut old)).await?;
            let fields = changed_fields(schema, &old, &batch, &part.indices)?;
            replacement = Some((inline, fields));
            batch
        } else {
            take_joined(&mut parts)?
        };
        if let Some(sink) = blobs {
            sink.flush().await?;
        }
        let rows = batch.num_rows();
        let positions = if batch.num_columns() > schema.len() {
            let values = filter_ordinals(&batch, schema.len())?.values().to_vec();
            batch.remove_column(schema.len());
            values
        } else {
            Vec::new()
        };
        let mut inline = Vec::new();
        let mut links = Vec::new();
        let mut remaining = 8192usize;
        for i in stored_columns(schema) {
            if tl_columns::has_blob_descriptors(batch.column(i).data_type()) {
                let mut refs = References::default();
                for d in tl_columns::visible_blobs(batch.column(i)) {
                    if refs.insert_descriptor(d)? >= remaining {
                        return Err(invalid("too many blob references"));
                    }
                }
                remaining -= refs.entries.len();
                links.push((i, refs.entries));
            } else if schema[i].ty.contains_blob() {
                inline.push(i);
            }
        }
        let keys = primary_keys(schema, &batch)?;
        let mut columns = Vec::new();
        let mut data = Vec::new();
        for array in batch.columns() {
            let item = tl_columns::encode_column(array.clone()).await?;
            if data.len() + item.len() > 64 << 20 {
                return Err(invalid("encoded output exceeds 64 MiB"));
            }
            columns.push((tl_columns::column_id(array)?, item.len() as u64, *blake3::hash(&item).as_bytes()));
            if data.is_empty() {
                data = item.into();
            } else {
                data.extend_from_slice(&item);
            }
        }
        let info = Self {
            schema: tl_graph::schema_hash(schema),
            rows: rows as u64,
            bounds: ColumnBounds::collect(&batch, columns.iter().map(|c| &c.0)),
            columns,
            keys,
            inline,
            links,
            positions,
            replacement,
            shared: false,
        };
        Ok((info, data.into()))
    }
}

/// Columns whose values may be stored descriptors (blobs and byte values).
fn stored_columns(schema: &Schema) -> impl Iterator<Item = usize> {
    schema.iter().enumerate().filter_map(|(i, f)| f.ty.holds_descriptors().then_some(i))
}

/// Blob columns, whose inline blocks are counted in table metadata. An inline
/// byte column is the default layout and is never counted.
pub fn inline_columns(schema: &Schema) -> impl Iterator<Item = usize> {
    schema.iter().enumerate().filter_map(|(i, f)| f.ty.contains_blob().then_some(i))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};
    use std::sync::Arc;
    use tl_graph::{Field, TypeSpec};

    // Captured before the owner's authorization flag left this type.
    const BLOCK: &str = r#"{"schema":"847c5f7198505e38b9013a0822233a682655e9f47505e9e756976be4fd93a833","bounds":[[0,"ef8570a1ef17de2b8d4a71ed23eaa25cdfc5bd84e63b20a1fff6d1710e99468c",5,6]],"rows":2,"columns":[["ef8570a1ef17de2b8d4a71ed23eaa25cdfc5bd84e63b20a1fff6d1710e99468c",242,[5,77,103,155,168,34,157,85,161,26,210,61,30,226,149,64,209,49,88,77,229,171,115,83,154,110,103,55,166,172,53,76]]],"keys":[]}"#;

    #[tokio::test]
    async fn blocks_keep_their_wire_bytes() {
        let schema = vec![Field::new("v", TypeSpec::Int)];
        let values: ArrayRef = Arc::new(Int64Array::from(vec![5, 6]));
        let batch = RecordBatch::try_from_iter([("v", values)]).unwrap();
        let mut blocks = BlockInfo::encode(&schema, None, stream::iter([Ok(batch)]));
        let (mut info, _) = blocks.try_next().await.unwrap().unwrap();
        assert_eq!(serde_json::to_string(&info).unwrap(), BLOCK);
        info.links = vec![(0, vec![(ArtifactId("x".into()), 4)])];
        info.shared = true;
        let linked = BLOCK.replace("}", r#","links":[[0,[["x",4]]]],"shared":true}"#);
        assert_eq!(serde_json::to_string(&info).unwrap(), linked);
    }
}
