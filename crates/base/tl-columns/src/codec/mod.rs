//! One Arrow column as a self-described Lance file.
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray, new_empty_array};
use arrow_schema::{DataType as D, Field, Schema, TimeUnit};
use bytes::Bytes;
use lance_core::datatypes::Schema as LanceSchema;
use lance_encoding::{
    decoder::{DecoderPlugins, EncodedBatchLayout, FilterExpression, decode_batch},
    encoder::{EncodedBatch, EncodingOptions, encode_batch},
};
use lance_file::{reader::EncodedBatchReaderExt, versions::v2_1};
use std::{collections::HashMap, sync::Arc};
use tl_core::{Error, Result, invalid};
use tl_graph::TypeSpec;

pub(crate) mod check;
mod dense;
mod hash;
// The record tests check type compatibility directly.
#[cfg(test)]
use check::compatible;
pub(crate) use check::tensor_type;
pub use hash::{column_id, hash_rows, mark_changes};

#[cfg(test)]
#[path = "../tests/records.rs"]
mod records;

fn failure(e: impl std::fmt::Display) -> Error {
    Error::Runtime(format!("column codec {e}"))
}

// Lance's in-memory batch encoder concatenates buffers. Structural files
// require 64-byte starts for every page buffer and the trailing schema.
// Move the freshly encoded payload backwards so no unread bytes are overwritten.
pub(crate) fn align(batch: &mut EncodedBatch) -> Result<()> {
    let owned = || failure("unexpected shared encoder state");
    let mut ranges: Vec<&mut (u64, u64)> = Vec::new();
    for column in &mut batch.page_table {
        let column = Arc::get_mut(column).ok_or_else(owned)?;
        ranges.extend(Arc::make_mut(&mut column.buffer_offsets_and_sizes));
        for page in Arc::get_mut(&mut column.page_infos).ok_or_else(owned)? {
            ranges.extend(Arc::make_mut(&mut page.buffer_offsets_and_sizes));
        }
    }
    ranges.sort_unstable_by_key(|r| **r);
    let mut size = 0;
    let mut padding = 0;
    for range in &ranges {
        let (offset, len) = **range;
        if offset != size {
            return Err(failure("unexpected structural buffer order"));
        }
        size += len;
        padding += len.next_multiple_of(64) - len;
    }
    if size != batch.data.len() as u64 {
        return Err(failure("unmapped structural data"));
    }
    if padding == 0 {
        return Ok(());
    }
    let mut bytes = Vec::from(std::mem::take(&mut batch.data));
    bytes.reserve_exact(padding as usize);
    let mut end = bytes.len() + padding as usize;
    bytes.resize(end, 0);
    for (offset, len) in ranges.into_iter().rev() {
        let len = *len as usize;
        let old = *offset as usize;
        let start = end - len.next_multiple_of(64);
        bytes.copy_within(old..old + len, start);
        bytes[start + len..end].fill(0);
        *offset = start as u64;
        end = start;
    }
    batch.data = bytes.into();
    Ok(())
}

pub async fn encode_column(array: ArrayRef) -> Result<Bytes> {
    // Lance decodes every nested child as nullable. Record the declared
    // flags so a stored tensor or list keeps its canonical, hashed type.
    let mut flags = String::new();
    nullability(array.data_type(), &mut flags);
    // Lance moves the nulls of a tensor row out of the array, and then rejects
    // null elements they were hiding in a non-null child. Relax only when needed.
    let array = if flags.contains('0') {
        let relaxed = restore(array.data_type(), &mut "1".repeat(flags.len()).chars())
            .ok_or_else(|| failure("invalid nested type"))?;
        retype(&array, &relaxed)?
    } else {
        array
    };
    let mut metadata = HashMap::from([(NULLABILITY.to_owned(), flags)]);
    if dense::is_dense(&array) {
        metadata.extend(dense::RAW.map(|(key, value)| (key.to_owned(), value.to_owned())));
    }
    let field = Field::new("v", array.data_type().clone(), true).with_metadata(metadata);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).map_err(failure)?;
    let schema = Arc::new(LanceSchema::try_from(batch.schema().as_ref()).map_err(failure)?);
    let strategy = v2_1::encoding_strategy(Default::default());
    let mut encoded = encode_batch(&batch, schema, strategy.as_ref(), &EncodingOptions::default())
        .await
        .map_err(failure)?;
    align(&mut encoded)?;
    v2_1::encode_self_described_batch(&encoded).map_err(failure)
}

async fn lance_batch(encoded: &EncodedBatch) -> Result<RecordBatch> {
    // Columns written before every column moved to v2.1 use the v2.0 layout.
    let layout = if encoded.page_table.is_empty() || encoded.page_table.iter().any(|c| c.is_structural()) {
        EncodedBatchLayout::Structural
    } else {
        EncodedBatchLayout::Array
    };
    let plugins = Arc::<DecoderPlugins>::default();
    decode_batch(encoded, &FilterExpression::no_filter(), plugins, true, layout, None).await.map_err(failure)
}

pub async fn decode_column(bytes: Bytes) -> Result<ArrayRef> {
    let encoded = EncodedBatch::try_from_self_described_lance(bytes).map_err(failure)?;
    let schema = Schema::from(encoded.schema.as_ref());
    let [field] = schema.fields().as_ref() else { return Err(invalid("expected one Lance column")) };
    let array = if encoded.num_rows == 0 {
        // Lance panics when asked for zero rows.
        new_empty_array(field.data_type())
    } else if let Some(array) = dense::decode(&encoded, field.data_type())? {
        array
    } else {
        lance_batch(&encoded).await?.column(0).clone()
    };
    let Some(flags) = field.metadata().get(NULLABILITY) else { return Ok(array) };
    let mut flags = flags.chars();
    let declared =
        restore(array.data_type(), &mut flags).ok_or_else(|| invalid("invalid stored nullability"))?;
    if flags.next().is_some() {
        return Err(invalid("invalid stored nullability"));
    }
    if &declared == array.data_type() {
        return Ok(array);
    }
    retype(&array, &declared)
}

// Nested arrays carry their own child types, so rebuild bottom-up with the declared fields.
fn retype(array: &ArrayRef, ty: &D) -> Result<ArrayRef> {
    use arrow_array::{FixedSizeListArray, LargeListArray, ListArray, StructArray};
    Ok(match ty {
        D::List(f) => {
            let list = array.as_list::<i32>();
            let values = retype(list.values(), f.data_type())?;
            Arc::new(
                ListArray::try_new(f.clone(), list.offsets().clone(), values, list.nulls().cloned())
                    .map_err(failure)?,
            )
        }
        D::LargeList(f) => {
            let list = array.as_list::<i64>();
            let values = retype(list.values(), f.data_type())?;
            Arc::new(
                LargeListArray::try_new(f.clone(), list.offsets().clone(), values, list.nulls().cloned())
                    .map_err(failure)?,
            )
        }
        D::FixedSizeList(f, n) => {
            let list = array.as_fixed_size_list();
            let values = retype(list.values(), f.data_type())?;
            Arc::new(
                FixedSizeListArray::try_new_with_length(
                    f.clone(),
                    *n,
                    values,
                    list.nulls().cloned(),
                    list.len(),
                )
                .map_err(failure)?,
            )
        }
        D::Struct(fields) => {
            let record = array.as_struct();
            let columns = record.columns().iter().zip(fields.iter());
            let columns = columns.map(|(c, f)| retype(c, f.data_type())).collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(fields.clone(), columns, record.nulls().cloned()).map_err(failure)?)
        }
        _ => array.clone(),
    })
}

const NULLABILITY: &str = "tl.nullability";

// Pre-order flags of every nested child field: '1' nullable, '0' not.
fn nullability(ty: &D, out: &mut String) {
    let mut child = |f: &Field| {
        out.push(if f.is_nullable() { '1' } else { '0' });
        nullability(f.data_type(), out);
    };
    match ty {
        D::List(f) | D::LargeList(f) | D::FixedSizeList(f, _) => child(f),
        D::Struct(fields) => fields.iter().for_each(|f| child(f)),
        _ => (),
    }
}

fn restore(ty: &D, flags: &mut std::str::Chars<'_>) -> Option<D> {
    let mut child = |f: &Arc<Field>| -> Option<Arc<Field>> {
        let nullable = match flags.next()? {
            '1' => true,
            '0' => false,
            _ => return None,
        };
        let inner = restore(f.data_type(), flags)?;
        Some(Arc::new(f.as_ref().clone().with_nullable(nullable).with_data_type(inner)))
    };
    Some(match ty {
        D::List(f) => D::List(child(f)?),
        D::LargeList(f) => D::LargeList(child(f)?),
        D::FixedSizeList(f, n) => D::FixedSizeList(child(f)?, *n),
        D::Struct(fields) => D::Struct(fields.iter().map(&mut child).collect::<Option<Vec<_>>>()?.into()),
        other => other.clone(),
    })
}

#[cfg(test)]
#[path = "../tests/tensors.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/storage.rs"]
mod storage;

#[cfg(test)]
#[path = "../tests/identity.rs"]
mod identity;

#[cfg(test)]
#[path = "../tests/speed.rs"]
mod speed;
