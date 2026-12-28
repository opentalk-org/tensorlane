//! A typed tensor without declared axes stores its dimensions with its values.
//! Dense flat fields still use the fixed-size encoding in columns.
use super::{Encoding, Value};
use crate::Tensor;
use arrow_array::{Array, ArrayRef, StructArray};
use arrow_buffer::NullBufferBuilder;
use arrow_schema::Field;
use std::io::{Error, Result};
use std::sync::Arc;

impl crate::input::Source {
    pub(crate) fn tensor(arg: &serde_json::Value) -> Result<Self> {
        use arrow_array::*;
        let invalid = || Error::other("invalid Rust tensor constant");
        let shape = arg[0].as_array().ok_or_else(invalid)?;
        let dims = crate::input::tensor_shape(&arg[0].to_string())?;
        let width = dims
            .iter()
            .try_fold(1usize, |n, d| n.checked_mul(*d).filter(|v| *v > 0))
            .and_then(|n| i32::try_from(n).ok())
            .ok_or_else(invalid)?;
        let raw = arg[1].as_str().ok_or_else(invalid)?;
        macro_rules! read {
            ($($dtype:literal => $column:ty, $scalar:ty),+) => {
                match shape.first().and_then(|ty| ty.as_str()).ok_or_else(invalid)? {
                    $($dtype => Arc::new(<$column>::from(serde_json::from_str::<Vec<$scalar>>(raw)?)),)+
                    "f16" => Arc::new(Float16Array::from(serde_json::from_str::<Vec<f64>>(raw)?
                        .into_iter().map(crate::f16::from_f64).collect::<Vec<_>>())),
                    _ => return Err(invalid()),
                }
            };
        }
        let items: ArrayRef = read!("bool" => BooleanArray, bool,
            "i8" => Int8Array, i8, "i16" => Int16Array, i16, "i32" => Int32Array, i32, "i64" => Int64Array, i64,
            "u8" => UInt8Array, u8, "u16" => UInt16Array, u16, "u32" => UInt32Array, u32, "u64" => UInt64Array, u64,
            "f32" => Float32Array, f32, "f64" => Float64Array, f64);
        if dims.is_empty() || items.len() != width as usize {
            return Err(invalid());
        }
        let field = Arc::new(Field::new("item", items.data_type().clone(), false));
        let array = FixedSizeListArray::try_new(field, width, items, None).map_err(Error::other)?;
        Ok(Self::Column(Arc::new(array), true, Some(dims)))
    }
}

pub(super) fn dynamic<T: Value>(
    rows: impl ExactSizeIterator<Item = Result<Option<Tensor<T>>>>,
) -> Result<ArrayRef> {
    let mut shapes = Vec::with_capacity(rows.len());
    let mut values = Vec::with_capacity(rows.len());
    let mut valid = NullBufferBuilder::new(rows.len());
    for row in rows {
        let row = row?;
        valid.append(row.is_some());
        let (shape, items) = row
            .map(|t| (t.shape.into_iter().map(|d| d as u64).collect::<Vec<_>>(), t.values))
            .unwrap_or_default();
        shapes.push(shape);
        values.push(items);
    }
    let list = Encoding::List(Box::new(Encoding::Scalar));
    let arrays = vec![Vec::<u64>::array(shapes, &list)?, Vec::<T>::array(values, &list)?];
    let fields = vec![
        Field::new("shape", arrays[0].data_type().clone(), false),
        Field::new("values", arrays[1].data_type().clone(), false),
    ];
    Ok(Arc::new(StructArray::try_new(fields.into(), arrays, valid.finish()).map_err(Error::other)?))
}

impl<T: Value> Value for crate::Tensor<T> {
    const NULLABLE: bool = false;
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        Self::read_field(array, i, None)
    }
    fn read_field(array: &dyn Array, i: usize, dims: Option<&[usize]>) -> Result<Self> {
        if let Some(data) = array.as_any().downcast_ref::<StructArray>() {
            if data.is_null(i) || data.num_columns() != 2 || data.column_names() != ["shape", "values"] {
                return Err(Error::other("expected typed Rust tensor"));
            }
            let shape = Vec::<u64>::read(data.column(0), i)?
                .into_iter()
                .map(|n| usize::try_from(n).map_err(Error::other))
                .collect::<Result<_>>()?;
            let values = Vec::<T>::read(data.column(1), i)?;
            return Self::new(shape, values).map_err(Error::other);
        }
        let values = Vec::<T>::read(array, i)?;
        let shape = dims.filter(|s| !s.is_empty()).map_or_else(|| vec![values.len()], <[usize]>::to_vec);
        Self::new(shape, values).map_err(Error::other)
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        Self::nullable(rows.into_iter().map(Some).collect(), ty)
    }
    fn nullable(rows: Vec<Option<Self>>, ty: &Encoding) -> Result<ArrayRef> {
        if matches!(ty, Encoding::Dynamic(_)) {
            return dynamic(rows.into_iter().map(Ok));
        }
        let Encoding::Tensor { metadata, .. } = ty else { return Err(Error::other("expected Rust tensor")) };
        let shape = crate::input::tensor_shape(metadata)?;
        if rows.iter().flatten().any(|t| t.shape() != shape) {
            return Err(Error::other("Rust tensor shape differs from its declaration"));
        }
        Vec::<T>::nullable(rows.into_iter().map(|t| t.map(Self::into_values)).collect(), ty)
    }
    fn heap_bytes(&self) -> usize {
        self.shape.capacity() * size_of::<usize>() + self.values.heap_bytes()
    }
}
