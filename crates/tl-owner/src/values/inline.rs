//! Results of at most 32 bytes live in the catalog segment record itself, so
//! a hit on them needs no object read (docs/storage.md, "Value reuse").
//!
//! A one-row batch is encoded per column: a presence byte, then the value in
//! little-endian (fixed-width types) or as a length byte and bytes (strings,
//! binary). The schema is stored once per segment as Arrow IPC.
use arrow_array::{Array, PrimitiveArray, cast::AsArray};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, RecordBatch, StringArray,
    types::{
        Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
        UInt32Type, UInt64Type,
    },
};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Schema, SchemaRef};
use std::sync::Arc;

pub(super) const INLINE: usize = 32;

/// The canonical inline encoding, or `None` when the row does not fit.
pub(super) fn encode(batch: &RecordBatch) -> Option<Vec<u8>> {
    if batch.num_rows() != 1 {
        return None;
    }
    let mut out = Vec::new();
    for column in batch.columns() {
        if column.is_null(0) {
            out.push(0);
            continue;
        }
        out.push(1);
        macro_rules! fixed {
            ($t:ty) => {
                out.extend_from_slice(&column.as_primitive::<$t>().value(0).to_le_bytes())
            };
        }
        match column.data_type() {
            DataType::Boolean => out.push(column.as_boolean().value(0) as u8),
            DataType::Int8 => fixed!(Int8Type),
            DataType::Int16 => fixed!(Int16Type),
            DataType::Int32 => fixed!(Int32Type),
            DataType::Int64 => fixed!(Int64Type),
            DataType::UInt8 => fixed!(UInt8Type),
            DataType::UInt16 => fixed!(UInt16Type),
            DataType::UInt32 => fixed!(UInt32Type),
            DataType::UInt64 => fixed!(UInt64Type),
            // Raw bits: an observable value keeps its exact payload.
            DataType::Float32 => {
                out.extend_from_slice(&column.as_primitive::<Float32Type>().value(0).to_bits().to_le_bytes())
            }
            DataType::Float64 => {
                out.extend_from_slice(&column.as_primitive::<Float64Type>().value(0).to_bits().to_le_bytes())
            }
            DataType::Utf8 => bytes(&mut out, column.as_string::<i32>().value(0).as_bytes())?,
            DataType::Binary => bytes(&mut out, column.as_binary::<i32>().value(0))?,
            _ => return None,
        }
        if out.len() > INLINE {
            return None;
        }
    }
    Some(out)
}

fn bytes(out: &mut Vec<u8>, value: &[u8]) -> Option<()> {
    out.push(u8::try_from(value.len()).ok()?);
    out.extend_from_slice(value);
    Some(())
}

/// Rebuild the one-row batch. Any inconsistency is a miss, never an error.
pub(super) fn decode(schema: &SchemaRef, mut data: &[u8]) -> Option<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let (&present, rest) = data.split_first()?;
        data = rest;
        let present = present == 1;
        macro_rules! fixed {
            ($t:ty, $n:literal, $native:ty) => {{
                let value = if present {
                    let (head, rest) = data.split_at_checked($n)?;
                    data = rest;
                    Some(<$native>::from_le_bytes(head.try_into().ok()?))
                } else {
                    None
                };
                Arc::new(PrimitiveArray::<$t>::from(vec![value])) as ArrayRef
            }};
        }
        macro_rules! float {
            ($t:ty, $n:literal, $bits:ty, $native:ty) => {{
                let value = if present {
                    let (head, rest) = data.split_at_checked($n)?;
                    data = rest;
                    Some(<$native>::from_bits(<$bits>::from_le_bytes(head.try_into().ok()?)))
                } else {
                    None
                };
                Arc::new(PrimitiveArray::<$t>::from(vec![value])) as ArrayRef
            }};
        }
        let take = |data: &mut &[u8]| -> Option<Vec<u8>> {
            let (&len, rest) = data.split_first()?;
            let (value, rest) = rest.split_at_checked(len as usize)?;
            *data = rest;
            Some(value.to_vec())
        };
        let column: ArrayRef = match field.data_type() {
            DataType::Boolean => {
                let value = if present {
                    let (&b, rest) = data.split_first()?;
                    data = rest;
                    Some(b == 1)
                } else {
                    None
                };
                Arc::new(BooleanArray::from(vec![value]))
            }
            DataType::Int8 => fixed!(Int8Type, 1, i8),
            DataType::Int16 => fixed!(Int16Type, 2, i16),
            DataType::Int32 => fixed!(Int32Type, 4, i32),
            DataType::Int64 => fixed!(Int64Type, 8, i64),
            DataType::UInt8 => fixed!(UInt8Type, 1, u8),
            DataType::UInt16 => fixed!(UInt16Type, 2, u16),
            DataType::UInt32 => fixed!(UInt32Type, 4, u32),
            DataType::UInt64 => fixed!(UInt64Type, 8, u64),
            DataType::Float32 => float!(Float32Type, 4, u32, f32),
            DataType::Float64 => float!(Float64Type, 8, u64, f64),
            DataType::Utf8 => {
                let value = if present { Some(String::from_utf8(take(&mut data)?).ok()?) } else { None };
                Arc::new(StringArray::from(vec![value]))
            }
            DataType::Binary => {
                let value = if present { Some(take(&mut data)?) } else { None };
                Arc::new(BinaryArray::from(vec![value.as_deref()]))
            }
            _ => return None,
        };
        if !present && !field.is_nullable() {
            return None;
        }
        columns.push(column);
    }
    if !data.is_empty() {
        return None;
    }
    RecordBatch::try_new(schema.clone(), columns).ok()
}

pub(super) fn schema_bytes(schema: &Schema) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, schema).ok()?;
    writer.finish().ok()?;
    drop(writer);
    Some(buf)
}

pub(super) fn schema(bytes: &[u8]) -> Option<SchemaRef> {
    StreamReader::try_new(bytes, None).ok().map(|r| r.schema())
}
