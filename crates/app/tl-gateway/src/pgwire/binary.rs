//! Values in the binary format of PostgreSQL.
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
    UInt8Type, UInt16Type, UInt32Type,
};
use arrow_schema::{DataType, TimeUnit};
use bytes::{BufMut, BytesMut};
use tl_core::{Error, Result, runtime};

/// PostgreSQL counts from 2000-01-01 and Arrow from 1970-01-01.
pub(super) const EPOCH_DAYS: i32 = 10_957;
pub(super) const EPOCH_MICROS: i64 = EPOCH_DAYS as i64 * 86_400_000_000;

fn out_of_range() -> Error {
    runtime("a date or time is out of range for PostgreSQL")
}

fn micros(unit: &TimeUnit, value: i64) -> Result<i64> {
    match unit {
        TimeUnit::Second => value.checked_mul(1_000_000),
        TimeUnit::Millisecond => value.checked_mul(1_000),
        TimeUnit::Microsecond => Some(value),
        TimeUnit::Nanosecond => Some(value.div_euclid(1_000)),
    }
    .ok_or_else(out_of_range)
}

/// Append a value that is not null, in the type that the client sees for the column. Returns false, and appends
/// nothing, for those whose binary form is their text or their bytes.
pub(super) fn put(out: &mut BytesMut, array: &dyn Array, row: usize) -> Result<bool> {
    use DataType as D;
    macro_rules! value {
        ($type:ty) => {
            array.as_primitive::<$type>().value(row)
        };
    }
    match array.data_type() {
        D::Boolean => out.put_u8(array.as_boolean().value(row).into()),
        D::Int8 => out.put_i16(value!(Int8Type).into()),
        D::UInt8 => out.put_i16(value!(UInt8Type).into()),
        D::Int16 => out.put_i16(value!(Int16Type)),
        D::UInt16 => out.put_i32(value!(UInt16Type).into()),
        D::Int32 => out.put_i32(value!(Int32Type)),
        D::UInt32 => out.put_i64(value!(UInt32Type).into()),
        D::Int64 => out.put_i64(value!(Int64Type)),
        D::Float16 => out.put_f32(value!(Float16Type).to_f32()),
        D::Float32 => out.put_f32(value!(Float32Type)),
        D::Float64 => out.put_f64(value!(Float64Type)),
        D::Date32 | D::Date64 => {
            let days = match array.data_type() {
                D::Date32 => value!(Date32Type),
                _ => i32::try_from(value!(Date64Type).div_euclid(86_400_000)).map_err(|_| out_of_range())?,
            };
            out.put_i32(days.checked_sub(EPOCH_DAYS).ok_or_else(out_of_range)?);
        }
        D::Time32(unit) | D::Time64(unit) => {
            let value = match unit {
                TimeUnit::Second => value!(Time32SecondType).into(),
                TimeUnit::Millisecond => value!(Time32MillisecondType).into(),
                TimeUnit::Microsecond => value!(Time64MicrosecondType),
                TimeUnit::Nanosecond => value!(Time64NanosecondType),
            };
            out.put_i64(micros(unit, value)?);
        }
        D::Timestamp(unit, _) => {
            let value = match unit {
                TimeUnit::Second => value!(TimestampSecondType),
                TimeUnit::Millisecond => value!(TimestampMillisecondType),
                TimeUnit::Microsecond => value!(TimestampMicrosecondType),
                TimeUnit::Nanosecond => value!(TimestampNanosecondType),
            };
            out.put_i64(micros(unit, value)?.checked_sub(EPOCH_MICROS).ok_or_else(out_of_range)?);
        }
        _ => return Ok(false),
    }
    Ok(true)
}
