//! UTC microsecond conversions for explicit timestamp parameters.
use super::{Encoding, Value};
use arrow_array::{Array, ArrayRef};
use chrono::{DateTime, Utc};
use std::io::{Error, Result};

impl Value for crate::Timestamp {
    const NULLABLE: bool = false;
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        i64::read(array, i).map(Self)
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        i64::array(rows.into_iter().map(|t| t.0).collect(), ty)
    }
    fn nullable(rows: Vec<Option<Self>>, ty: &Encoding) -> Result<ArrayRef> {
        i64::nullable(rows.into_iter().map(|t| t.map(|v| v.0)).collect(), ty)
    }
}

fn micros(time: DateTime<Utc>) -> Result<i64> {
    let ticks = time.timestamp_micros();
    if DateTime::from_timestamp_micros(ticks) != Some(time) {
        return Err(Error::other("timestamp is not representable in UTC microseconds"));
    }
    Ok(ticks)
}

impl Value for DateTime<Utc> {
    const NULLABLE: bool = false;

    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        Self::from_timestamp_micros(i64::read(array, i)?)
            .ok_or_else(|| Error::other("timestamp outside chrono range"))
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        i64::array(rows.into_iter().map(micros).collect::<Result<_>>()?, ty)
    }
    fn nullable(rows: Vec<Option<Self>>, ty: &Encoding) -> Result<ArrayRef> {
        let values = rows.into_iter().map(|t| t.map(micros).transpose()).collect::<Result<_>>()?;
        i64::nullable(values, ty)
    }
}

#[test]
fn submicrosecond_values_cannot_be_silently_truncated() {
    assert_eq!(micros(DateTime::from_timestamp_micros(-1).unwrap()).unwrap(), -1);
    assert!(micros(DateTime::from_timestamp_nanos(1)).is_err());
}
