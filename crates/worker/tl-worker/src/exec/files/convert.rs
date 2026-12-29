//! Give the values of a Parquet file the layout of their declared types. Only conversions that keep every value
//! are made.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeListArray, ListArray, StringArray, StructArray, UInt32Array,
    make_array, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{ArrowError, DataType as D, Field, FieldRef, TimeUnit};
use tl_core::{Error, Result};

use super::size::{fits, fixed_bytes};

fn refused(error: impl std::fmt::Display) -> Error {
    Error::Schema(error.to_string())
}

/// The values of `array` as `to` declares them. Rows that `hidden` masks belong to records that are null.
/// Null values that the file does not store may take at most `most` bytes in each column.
pub(super) fn convert(
    array: &ArrayRef,
    to: &Field,
    hidden: Option<&NullBuffer>,
    most: u64,
) -> Result<ArrayRef> {
    if let Some(nulls) = array.nulls().filter(|nulls| !to.is_nullable() && nulls.null_count() > 0)
        && !hidden.is_some_and(|hidden| hidden.contains(nulls))
    {
        return Err(refused("the file has nulls here, which only a type with `?` allows"));
    }
    if array.data_type() == to.data_type() {
        return Ok(array.clone());
    }
    let nulls = array.nulls().cloned();
    Ok(match (array.data_type(), to.data_type()) {
        (D::List(_), D::List(item)) => {
            let list = array.as_list::<i32>();
            let values = convert(list.values(), item, None, most)?;
            Arc::new(
                ListArray::try_new(item.clone(), list.offsets().clone(), values, nulls).map_err(refused)?,
            )
        }
        (D::List(_), D::FixedSizeList(item, width)) => {
            let list = array.as_list::<i32>();
            let values = convert(list.values(), item, None, most)?;
            fits("a tensor column", fixed_bytes(list.len(), to.data_type()), most)?;
            fixed(list, values, item, *width, hidden)?
        }
        (D::Struct(_), D::Struct(fields)) => {
            let record = array.as_struct();
            // Whatever a null record holds is hidden, on every level below it.
            let hidden = NullBuffer::union(hidden, record.nulls());
            let mut columns = Vec::with_capacity(fields.len());
            for field in fields {
                let known = record.fields().iter().zip(record.columns());
                let mut same = known.filter(|(known, _)| known.name() == field.name());
                let column = match (same.next(), same.next()) {
                    (Some((_, column)), None) => convert(column, field, hidden.as_ref(), most)
                        .map_err(|error| error.context(&format!("field {}", field.name())))?,
                    (Some(_), Some(_)) => {
                        return Err(refused(format!("the file has several fields {}", field.name())));
                    }
                    (None, _) if field.is_nullable() => missing(field, record.len(), most)?,
                    (None, _) => return Err(refused(format!("the file has no field {}", field.name()))),
                };
                columns.push(column);
            }
            Arc::new(StructArray::try_new(fields.clone(), columns, hidden).map_err(refused)?)
        }
        // Some writers do not mark their text as such.
        (D::Binary, D::Utf8) => {
            let text = StringArray::try_from_binary(array.as_binary().clone());
            Arc::new(text.map_err(|_| refused("the file has bytes here that are no UTF-8 text"))?)
        }
        (D::FixedSizeBinary(width), D::Binary) => Arc::new(binary(array, *width)?),
        (D::Timestamp(unit, _), D::Timestamp(TimeUnit::Microsecond, zone)) => {
            let instants = microseconds(array, *unit).map_err(refused)?;
            Arc::new(instants.with_timezone_opt(zone.clone()))
        }
        (from, D::Int64) => integers(array).ok_or_else(|| mismatch(from, to))?.map_err(refused)?,
        (from, D::Float64) => floats(array).ok_or_else(|| mismatch(from, to))?.map_err(refused)?,
        (from, _) => return Err(mismatch(from, to)),
    })
}

fn mismatch(from: &D, to: &Field) -> Error {
    refused(format!("the file has {from} values here, which cannot be read as {}", to.data_type()))
}

/// A column that the file does not have.
pub(super) fn missing(field: &Field, len: usize, most: u64) -> Result<ArrayRef> {
    fits(format!("the absent column {}", field.name()), fixed_bytes(len, field.data_type()), most)?;
    Ok(new_null_array(field.data_type(), len))
}

fn binary(array: &ArrayRef, width: i32) -> Result<BinaryArray> {
    let values = array.as_fixed_size_binary();
    // Offsets have 32 bits, and Arrow panics if they overflow.
    let bytes = i32::try_from(values.len()).ok().and_then(|len| len.checked_mul(width));
    bytes.ok_or_else(|| refused(format!("{} values of {width} bytes exceed a batch", values.len())))?;
    if values.null_count() > 0 {
        return Ok(values.iter().collect());
    }
    let offsets = OffsetBuffer::from_repeated_length(width as usize, values.len());
    BinaryArray::try_new(offsets, values.values().clone(), None).map_err(refused)
}

/// Values of another primitive type, each converted by `$as`.
macro_rules! widened {
    ($array:expr, $from:ty => $to:ty, $as:expr) => {
        Arc::new($array.as_primitive::<$from>().unary::<_, $to>($as))
    };
}

/// An unsigned value as an `int`, which is what every integer is in a pipeline.
fn exact(value: u64) -> std::result::Result<i64, ArrowError> {
    let failure = |_| ArrowError::ComputeError(format!("{value} does not fit in an int"));
    i64::try_from(value).map_err(failure)
}

type Converted = std::result::Result<ArrayRef, ArrowError>;

fn integers(array: &ArrayRef) -> Option<Converted> {
    Some(Ok(match array.data_type() {
        D::Int8 => widened!(array, Int8Type => Int64Type, i64::from),
        D::Int16 => widened!(array, Int16Type => Int64Type, i64::from),
        D::Int32 => widened!(array, Int32Type => Int64Type, i64::from),
        D::UInt8 => widened!(array, UInt8Type => Int64Type, i64::from),
        D::UInt16 => widened!(array, UInt16Type => Int64Type, i64::from),
        D::UInt32 => widened!(array, UInt32Type => Int64Type, i64::from),
        D::UInt64 => {
            let values = array.as_primitive::<UInt64Type>().try_unary::<_, Int64Type, _>(exact);
            return Some(values.map(|values| Arc::new(values) as ArrayRef));
        }
        _ => return None,
    }))
}

/// Integers become floats as in every other place where a `float` accepts an `int`.
fn floats(array: &ArrayRef) -> Option<Converted> {
    Some(Ok(match array.data_type() {
        D::Float16 => widened!(array, Float16Type => Float64Type, f64::from),
        D::Float32 => widened!(array, Float32Type => Float64Type, f64::from),
        D::Int8 => widened!(array, Int8Type => Float64Type, f64::from),
        D::Int16 => widened!(array, Int16Type => Float64Type, f64::from),
        D::Int32 => widened!(array, Int32Type => Float64Type, f64::from),
        D::Int64 => widened!(array, Int64Type => Float64Type, |x| x as f64),
        D::UInt8 => widened!(array, UInt8Type => Float64Type, f64::from),
        D::UInt16 => widened!(array, UInt16Type => Float64Type, f64::from),
        D::UInt32 => widened!(array, UInt32Type => Float64Type, f64::from),
        D::UInt64 => {
            let float = |value| exact(value).map(|value| value as f64);
            let values = array.as_primitive::<UInt64Type>().try_unary::<_, Float64Type, _>(float);
            return Some(values.map(|values| Arc::new(values) as ArrayRef));
        }
        _ => return None,
    }))
}

type Instants = arrow_array::TimestampMicrosecondArray;

fn microseconds(array: &ArrayRef, unit: TimeUnit) -> std::result::Result<Instants, ArrowError> {
    let scale = |factor: i64| {
        move |value: i64| {
            let failure = || ArrowError::ComputeError(format!("the timestamp {value} is out of range"));
            value.checked_mul(factor).ok_or_else(failure)
        }
    };
    match unit {
        TimeUnit::Second => array.as_primitive::<TimestampSecondType>().try_unary(scale(1_000_000)),
        TimeUnit::Millisecond => array.as_primitive::<TimestampMillisecondType>().try_unary(scale(1000)),
        TimeUnit::Microsecond => Ok(array.as_primitive::<TimestampMicrosecondType>().clone()),
        TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().try_unary(|value| {
            let failure = || {
                ArrowError::ComputeError(format!(
                    "the timestamp {value} ns is not a whole number of microseconds"
                ))
            };
            (value % 1000 == 0).then_some(value / 1000).ok_or_else(failure)
        }),
    }
}

/// Lists that all have the length of a tensor, except those that are null or in a null record.
fn fixed(
    list: &ListArray,
    values: ArrayRef,
    item: &FieldRef,
    width: i32,
    hidden: Option<&NullBuffer>,
) -> Result<ArrayRef> {
    let unread = NullBuffer::union(hidden, list.nulls()).filter(|nulls| nulls.null_count() > 0);
    let is_read = |row: usize| unread.as_ref().is_none_or(|nulls| nulls.is_valid(row));
    let mut lengths = list.offsets().lengths().enumerate().filter(|(row, _)| is_read(*row));
    if let Some((row, len)) = lengths.find(|(_, len)| *len != width as usize) {
        let row = row + 1;
        return Err(refused(format!("list {row} of a page has {len} values, but the tensor has {width}")));
    }
    let values = if unread.is_none() {
        let start = list.value_offsets()[0] as usize;
        values.slice(start, list.len() * width as usize)
    } else {
        // A null tensor has values too, which nobody reads.
        let rows = list.value_offsets()[..list.len()].iter().enumerate();
        let places = rows.flat_map(|(row, start)| {
            let start = is_read(row).then_some(start.unsigned_abs());
            (0..width.unsigned_abs()).map(move |i| start.map(|start| start + i))
        });
        let places: UInt32Array = places.collect();
        let padded = arrow_select::take::take(&values, &places, None).map_err(refused)?;
        make_array(padded.to_data().into_builder().nulls(None).build().map_err(refused)?)
    };
    let nulls = list.nulls().cloned();
    Ok(Arc::new(FixedSizeListArray::try_new(item.clone(), width, values, nulls).map_err(refused)?))
}
