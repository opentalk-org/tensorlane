use crate::descriptors::{Descriptors, logical};
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, cast::AsArray, types::Float64Type};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType as D, Field, Schema, TimeUnit};
use bytes::Bytes;
use lance_core::datatypes::Schema as LanceSchema;
use lance_encoding::{
    decoder::{DecoderPlugins, EncodedBatchLayout, FilterExpression, decode_batch},
    encoder::{EncodedBatch, EncodingOptions, encode_batch},
};
use lance_file::{
    reader::EncodedBatchReaderExt,
    versions::{v2_0, v2_1},
};
use std::sync::Arc;
use tl_core::{Digest, Error, Hash, Result, invalid};
use tl_graph::TypeSpec;
use tl_run::ArtifactId;

#[cfg(test)]
#[path = "../tests/records.rs"]
mod records;

pub(crate) mod check;
// The record tests check type compatibility directly.
#[cfg(test)]
use check::compatible;
pub(crate) use check::tensor_type;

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
    // Lance 2.0 stores struct children but cannot represent a null struct.
    // Structural pages retain the definition levels of every enclosing value.
    let mut ty = array.data_type();
    while let D::List(item) = ty {
        ty = item.data_type();
    }
    let structural = matches!(ty, D::Struct(_));
    // Lance decodes every nested child as nullable. Record the declared
    // flags so a stored tensor or list keeps its canonical, hashed type.
    let mut flags = String::new();
    nullability(array.data_type(), &mut flags);
    let field = Field::new("v", array.data_type().clone(), true)
        .with_metadata([(NULLABILITY.to_owned(), flags)].into());
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).map_err(failure)?;
    let schema = Arc::new(LanceSchema::try_from(batch.schema().as_ref()).map_err(failure)?);
    let strategy =
        if structural { v2_1::encoding_strategy(Default::default()) } else { v2_0::encoding_strategy() };
    let mut encoded = encode_batch(&batch, schema, strategy.as_ref(), &EncodingOptions::default())
        .await
        .map_err(failure)?;
    if structural {
        align(&mut encoded)?;
        v2_1::encode_self_described_batch(&encoded)
    } else {
        v2_0::encode_self_described_batch(&encoded)
    }
    .map_err(failure)
}
async fn lance_batch(bytes: Bytes) -> Result<RecordBatch> {
    let encoded = EncodedBatch::try_from_self_described_lance(bytes).map_err(failure)?;
    decode_batch(
        &encoded,
        &FilterExpression::no_filter(),
        Arc::<DecoderPlugins>::default(),
        true,
        if encoded.page_table.first().is_some_and(|c| c.is_structural()) {
            EncodedBatchLayout::Structural
        } else {
            EncodedBatchLayout::Array
        },
        None,
    )
    .await
    .map_err(failure)
}

pub async fn decode_column(bytes: Bytes) -> Result<ArrayRef> {
    let batch = lance_batch(bytes).await?;
    if batch.num_columns() != 1 {
        return Err(invalid("expected one Lance column"));
    }
    let array = batch.column(0).clone();
    let Some(flags) = batch.schema().field(0).metadata().get(NULLABILITY).cloned() else { return Ok(array) };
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
                FixedSizeListArray::try_new(f.clone(), *n, values, list.nulls().cloned()).map_err(failure)?,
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

// Version the canonical typed row encoding separately from the Lance encoding.
// Numeric zeros are normalized only when hashing grouping/primary keys.
pub fn column_id(array: &ArrayRef) -> Result<ArtifactId> {
    if let Some(descriptors) = Descriptors::from(array) {
        return Ok(descriptors.column());
    }
    let normalized = logical(array);
    let array = normalized.as_ref().unwrap_or(array);
    let mut digest = Digest::new("column-arrow-row-59");
    digest.add(format!("{:?}", array.data_type()).as_bytes());
    let converter = RowConverter::new(vec![SortField::new(array.data_type().clone())]).map_err(failure)?;
    let rows = converter.convert_columns(std::slice::from_ref(array)).map_err(failure)?;
    for row in rows.iter() {
        digest.add(row.as_ref())
    }
    Ok(ArtifactId(digest.finish()))
}
pub fn hash_rows(arrays: &[ArrayRef]) -> Result<Vec<Hash>> {
    if arrays.is_empty() {
        return Ok(vec![]);
    }
    let mut cols = Vec::new();
    for a in arrays {
        if a.null_count() > 0 {
            return Err(invalid("null key"));
        }
        if a.data_type() != &D::Float64 {
            cols.push(a.clone());
            continue;
        }
        let vals = a.as_primitive::<Float64Type>().values();
        if vals.iter().any(|v| !v.is_finite()) {
            return Err(invalid("non-finite key"));
        }
        cols.push(Arc::new(Float64Array::from_iter_values(
            vals.iter().map(|&v| if v == 0. { 0. } else { v }),
        )));
    }
    let fields = cols.iter().map(|a| SortField::new(a.data_type().clone())).collect();
    let converter = RowConverter::new(fields).map_err(failure)?;
    let rows = converter.convert_columns(&cols).map_err(failure)?;
    let mut key = String::new();
    for c in cols {
        // Stored timestamps have no zone and worker output names UTC. Both
        // are the same instants, so they must be the same keys.
        let ty = match c.data_type() {
            D::Timestamp(unit, _) => D::Timestamp(*unit, None),
            ty => ty.clone(),
        };
        key.push_str(&format!("{ty:?};"))
    }
    Ok(rows.iter().map(|r| tl_core::digest("key-arrow-row-59", [key.as_bytes(), r.as_ref()])).collect())
}

/// Compare logical values at the selected positions. Preserve float bits,
/// compare nulls by validity and ignore replaceable blob location hints.
pub fn mark_changes(old: &ArrayRef, new: &ArrayRef, positions: &[u64], changed: &mut [bool]) -> bool {
    let descriptors = Descriptors::from(old).zip(Descriptors::from(new));
    let data = |array: &ArrayRef| {
        let normalized = if descriptors.is_none() { logical(array) } else { None };
        normalized.as_ref().unwrap_or(array).to_data()
    };
    let left = data(old);
    let right = data(new);
    let mut any = false;
    for (n, &pos) in positions.iter().enumerate() {
        let i = pos as usize;
        let differs = match descriptors {
            Some((a, b)) => !a.same(i, b, n),
            _ => left.slice(i, 1) != right.slice(n, 1),
        };
        changed[n] |= differs;
        any |= differs;
    }
    any
}

#[cfg(test)]
#[path = "../tests/tensors.rs"]
mod tests;
