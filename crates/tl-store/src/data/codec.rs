use super::descriptors::Descriptors;
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, cast::AsArray, types::Float64Type};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType as D, Field, Schema, TimeUnit};
use bytes::Bytes;
use lance_core::datatypes::Schema as LanceSchema;
use lance_encoding::{
    decoder::{DecoderPlugins, EncodedBatchLayout, FilterExpression, decode_batch},
    encoder::{EncodedBatch, EncodingOptions, encode_batch},
};
use lance_file::{reader::EncodedBatchReaderExt, versions::v2_0};
use std::sync::Arc;
use tl_core::{Digest, Error, Hash, Result, invalid};
use tl_graph::TypeSpec;
use tl_run::ArtifactId;

fn failure(e: impl std::fmt::Display) -> Error {
    Error::Runtime(format!("column codec {e}"))
}
pub fn compatible(ty: &TypeSpec, d: &D) -> bool {
    match (ty, d) {
        (TypeSpec::Nullable(t), d) => compatible(t, d),
        (TypeSpec::Int, D::Int64)
        | (TypeSpec::Float, D::Float64)
        | (TypeSpec::Str, D::Utf8)
        | (TypeSpec::Bool, D::Boolean)
        | (TypeSpec::Bytes, D::Binary)
        | (TypeSpec::Blob, D::Binary | D::FixedSizeBinary(52))
        | (TypeSpec::Timestamp, D::Timestamp(TimeUnit::Microsecond, _)) => true,
        (TypeSpec::List(t), D::List(f)) => compatible(t, f.data_type()),
        (TypeSpec::Tensor(args), D::FixedSizeList(field, width)) if !args.is_empty() => {
            let item = match field.data_type() {
                D::Float16 => "f16",
                D::Float32 => "f32",
                D::Float64 => "f64",
                D::Int8 => "i8",
                D::Int16 => "i16",
                D::Int32 => "i32",
                D::Int64 => "i64",
                D::UInt8 => "u8",
                D::UInt16 => "u16",
                D::UInt32 => "u32",
                D::UInt64 => "u64",
                D::Boolean => "bool",
                _ => return false,
            };
            args[0] == item
                && args[1..].iter().try_fold(1i32, |n, s| n.checked_mul(s.parse().ok()?).filter(|w| *w > 0))
                    == Some(*width)
        }
        _ => false,
    }
}
pub(super) fn validate_values(ty: &TypeSpec, arr: &ArrayRef) -> Result<()> {
    if !compatible(ty, arr.data_type()) || (!matches!(ty, TypeSpec::Nullable(_)) && arr.null_count() > 0) {
        return Err(Error::Schema(format!("column incompatible with {ty:?}")));
    }
    let ty = match ty {
        TypeSpec::Nullable(t) => t.as_ref(),
        _ => ty,
    };
    match ty {
        TypeSpec::List(item) => {
            let list = arr.as_list::<i32>();
            if list.null_count() == 0 {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                validate_values(item, &list.values().slice(start, end - start))?;
            } else {
                for child in list.iter().flatten() {
                    validate_values(item, &child)?;
                }
            }
        }
        TypeSpec::Blob
            if arr.data_type() == &D::Binary
                && arr
                    .as_binary::<i32>()
                    .value_offsets()
                    .windows(2)
                    .enumerate()
                    .any(|(i, p)| arr.is_valid(i) && p[1] - p[0] > 65536) =>
        {
            return Err(Error::Schema("inline blob exceeds 64 KiB, use Store::blobs".into()));
        }
        _ => {}
    }
    Ok(())
}
pub fn validate(schema: &tl_graph::Schema, batch: &RecordBatch) -> Result<()> {
    if schema.is_empty() || schema.len() != batch.num_columns() {
        return Err(invalid("wrong column count"));
    }
    validate_prefix(schema, batch)
}
pub(super) fn validate_prefix(schema: &tl_graph::Schema, batch: &RecordBatch) -> Result<()> {
    for (column, (field, arr)) in schema.iter().zip(batch.columns()).enumerate() {
        if field.name != batch.schema().field(column).name().as_str() {
            return Err(invalid("wrong column order or name"));
        }
        validate_values(&field.ty, arr).map_err(|e| Error::Schema(format!("column {}: {e}", field.name)))?;
    }
    Ok(())
}

pub async fn encode(array: ArrayRef) -> Result<Bytes> {
    let field = Field::new("v", array.data_type().clone(), true);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).map_err(failure)?;
    let schema = Arc::new(LanceSchema::try_from(batch.schema().as_ref()).map_err(failure)?);
    let encoded =
        encode_batch(&batch, schema, v2_0::encoding_strategy().as_ref(), &EncodingOptions::default())
            .await
            .map_err(failure)?;
    v2_0::encode_self_described_batch(&encoded).map_err(failure)
}
pub async fn decode(bytes: Bytes) -> Result<ArrayRef> {
    let encoded = EncodedBatch::try_from_self_described_lance(bytes).map_err(failure)?;
    let batch = decode_batch(
        &encoded,
        &FilterExpression::no_filter(),
        Arc::<DecoderPlugins>::default(),
        true,
        EncodedBatchLayout::Array,
        None,
    )
    .await
    .map_err(failure)?;
    if batch.num_columns() != 1 {
        return Err(invalid("expected one Lance column"));
    }
    Ok(batch.column(0).clone())
}

// Version the canonical typed row encoding separately from the Lance encoding.
// Numeric zeros are normalized only when hashing grouping/primary keys.
pub fn column(array: &ArrayRef) -> Result<ArtifactId> {
    if let Some(descriptors) = Descriptors::from(array) {
        return Ok(descriptors.column());
    }
    let mut digest = Digest::new("column-arrow-row-59");
    digest.add(format!("{:?}", array.data_type()).as_bytes());
    let converter = RowConverter::new(vec![SortField::new(array.data_type().clone())]).map_err(failure)?;
    let rows = converter.convert_columns(std::slice::from_ref(array)).map_err(failure)?;
    for row in rows.iter() {
        digest.add(row.as_ref())
    }
    Ok(ArtifactId(digest.finish()))
}
pub fn keys(arrays: &[ArrayRef]) -> Result<Vec<Hash>> {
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
        key.push_str(&format!("{:?};", c.data_type()))
    }
    Ok(rows.iter().map(|r| tl_core::digest("key-arrow-row-59", [key.as_bytes(), r.as_ref()])).collect())
}

/// Compare logical values at the selected positions. Preserve float bits,
/// compare nulls by validity and ignore replaceable blob location hints.
pub(super) fn mark_changes(old: &ArrayRef, new: &ArrayRef, positions: &[u64], changed: &mut [bool]) -> bool {
    let descriptors = Descriptors::from(old).zip(Descriptors::from(new));
    let left = old.to_data();
    let right = new.to_data();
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
