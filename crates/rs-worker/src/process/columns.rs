//! Generated field vectors lose their declaration in Rust. Bind the container
//! once per operation, before any rows arrive (including empty emissions).
use crate::{input::Source, ipc};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float16Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::Field;
use serde_json::Value as Json;
use std::io::{Error, Result};
use std::ops::Range;
use std::sync::Arc;

pub enum Encoding {
    Scalar,
    Timestamp,
    Bytes,
    List(Box<Encoding>),
    Record {
        columns: Vec<Encoding>,
        keys: Vec<bool>,
    },
    Tensor {
        width: i32,
        metadata: String,
    },
    Dynamic(String),
    /// A tensor without a declared element type: a plain list of `f64`.
    Values(String),
}

impl Encoding {
    pub(super) fn new(ty: &Json) -> Result<Self> {
        let ty = ty.get("Nullable").unwrap_or(ty);
        if ty == "Timestamp" {
            return Ok(Self::Timestamp);
        }
        if let Some(item) = ty.get("List") {
            return Ok(Self::List(Box::new(Self::new(item)?)));
        }
        if let Some(record) = ty.get("Record") {
            let fields = record[1].as_array().ok_or_else(|| Error::other("missing record fields"))?;
            return Ok(Self::Record {
                columns: fields.iter().map(|f| Self::new(&f["ty"])).collect::<Result<_>>()?,
                keys: fields.iter().map(|f| f["key"] == true).collect(),
            });
        }
        if let Some(dims) = ty.get("Tensor") {
            match dims.as_array().map(Vec::len) {
                Some(0) => return Ok(Self::Values(dims.to_string())),
                Some(1) => return Ok(Self::Dynamic(dims.to_string())),
                _ => (),
            }
            let shape = dims
                .as_array()
                .filter(|dims| dims.len() > 1)
                .ok_or_else(|| Error::other("expected a shaped Rust tensor"))?;
            let width = shape[1..]
                .iter()
                .try_fold(1i32, |w, d| {
                    let n = d.as_str()?.parse::<i32>().ok()?;
                    w.checked_mul(n).filter(|width| *width > 0)
                })
                .ok_or_else(|| Error::other("invalid Rust tensor dimensions"))?;
            return Ok(Self::Tensor { width, metadata: dims.to_string() });
        }
        Ok(if ty == "Bytes" { Self::Bytes } else { Self::Scalar })
    }

    fn field(&self, name: &str, values: &dyn Array, nullable: bool) -> Field {
        let mut field = Field::new(name, values.data_type().clone(), nullable);
        if let Self::Tensor { metadata, .. } | Self::Dynamic(metadata) | Self::Values(metadata) = self {
            field.metadata_mut().insert("tl.tensor".into(), metadata.clone());
        }
        field
    }
}

pub struct Columns<'a> {
    pub(super) fields: Vec<Field>,
    pub(super) arrays: Vec<ArrayRef>,
    pub(super) output: &'a [Encoding],
}

impl<'a> Columns<'a> {
    pub(super) fn new(output: &'a [Encoding]) -> Self {
        Self { fields: Vec::with_capacity(output.len()), arrays: Vec::with_capacity(output.len()), output }
    }

    pub fn column<T: Value>(&mut self, name: &str, values: Vec<T>) -> Result<()> {
        let ty = self.output.get(self.fields.len()).ok_or_else(|| Error::other("unexpected Rust field"))?;
        let array = T::array(values, ty)?;
        self.fields.push(ty.field(name, &array, T::NULLABLE));
        self.arrays.push(array);
        Ok(())
    }
}

pub trait Value: Sized {
    const NULLABLE: bool;
    /// Required fields underneath a null parent still occupy physical slots.
    fn hidden(_ty: &Encoding, _rows: usize) -> Result<Self> {
        Err(Error::other("invalid nested field"))
    }
    fn construct(_: &Source, _: usize) -> Result<Self> {
        Err(Error::other("unexpected Rust constructor"))
    }
    fn read(array: &dyn Array, i: usize) -> Result<Self>;
    fn read_field(array: &dyn Array, i: usize, _: Option<&[usize]>) -> Result<Self> {
        Self::read(array, i)
    }
    fn read_range(array: &dyn Array, rows: Range<usize>) -> Result<Vec<Self>> {
        rows.map(|i| Self::read(array, i)).collect()
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef>;
    fn nullable(_rows: Vec<Option<Self>>, _ty: &Encoding) -> Result<ArrayRef> {
        Err(Error::other("unexpected nested optional field"))
    }
    fn heap_bytes(&self) -> usize {
        0
    }
}

fn cast<A: Array + 'static>(array: &dyn Array) -> Result<&A> {
    array.as_any().downcast_ref().ok_or_else(|| Error::other("unexpected input type"))
}

macro_rules! values {
    ($ty:ty, $array:ty $(|$source:ty)? $(,$method:item)*) => {
        impl Value for $ty {
            const NULLABLE: bool = false;
            fn hidden(_: &Encoding, _: usize) -> Result<Self> { Ok(Self::default()) }
            $($method)*
            fn read(array: &dyn Array, i: usize) -> Result<Self> {
                if array.is_null(i) {
                    return Err(Error::other("unexpected null input"));
                }
                $(if let Some(source)=array.as_any().downcast_ref::<$source>() {
                    return Ok(source.value(i) as $ty);
                })?
                Ok(cast::<$array>(array)?.value(i).to_owned())
            }
            fn array(rows: Vec<Self>, _: &Encoding) -> Result<ArrayRef> {
                Ok(Arc::new(<$array>::from(rows)))
            }
            fn nullable(rows: Vec<Option<Self>>, _: &Encoding) -> Result<ArrayRef> {
                Ok(Arc::new(<$array>::from(rows)))
            }
        }
    };
}

macro_rules! numbers {
    ($($ty:ty => $array:ty $(|$source:ty)?),+) => {
        $(values!($ty, $array $(|$source)?,
            fn read_range(array: &dyn Array, rows: Range<usize>) -> Result<Vec<Self>> {
                if array.nulls().is_some_and(|n| n.slice(rows.start, rows.len()).null_count()!=0) {
                    return Err(Error::other("unexpected null input"));
                }
                $(if let Some(source)=array.as_any().downcast_ref::<$source>() {
                    return Ok(source.values()[rows].iter().map(|&v|v as $ty).collect());
                })?
                Ok(cast::<$array>(array)?.values()[rows].to_vec())
            }
        );)+
    };
}
numbers!(i8 => Int8Array, i16 => Int16Array, i32 => Int32Array,
    u8 => UInt8Array, u16 => UInt16Array, u32 => UInt32Array, u64 => UInt64Array,
    crate::f16 => Float16Array, f32 => Float32Array, f64 => Float64Array | Int64Array);
// Generated fields expose timestamps as signed UTC microseconds. Recover
// the declared Arrow type before sending them back across the worker boundary.
fn integers(data: Int64Array, ty: &Encoding) -> ArrayRef {
    if matches!(ty, Encoding::Timestamp) {
        Arc::new(
            data.reinterpret_cast::<arrow_array::types::TimestampMicrosecondType>().with_timezone("+00:00"),
        )
    } else {
        Arc::new(data)
    }
}

impl Value for i64 {
    const NULLABLE: bool = false;

    fn hidden(_: &Encoding, _: usize) -> Result<Self> {
        Ok(0)
    }
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        if array.is_null(i) {
            return Err(Error::other("unexpected null input"));
        }
        if let Some(ts) = array.as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>() {
            return Ok(ts.value(i));
        }
        if let Some(literal) = array.as_any().downcast_ref::<StringArray>() {
            let value = literal.value(i);
            let time = chrono::DateTime::parse_from_rfc3339(value)
                .map(|dt| dt.to_utc())
                .or_else(|_| value.parse::<chrono::NaiveDateTime>().map(|dt| dt.and_utc()))
                .map_err(|_| Error::other("invalid ISO timestamp"))?;
            if !time.timestamp_subsec_nanos().is_multiple_of(1000) {
                return Err(Error::other("timestamp exceeds microsecond precision"));
            }
            return Ok(time.timestamp_micros());
        }
        Ok(cast::<Int64Array>(array)?.value(i))
    }
    fn read_range(array: &dyn Array, rows: Range<usize>) -> Result<Vec<Self>> {
        if array.nulls().is_some_and(|n| n.slice(rows.start, rows.len()).null_count() != 0) {
            return Err(Error::other("unexpected null input"));
        }
        if let Some(ts) = array.as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>() {
            return Ok(ts.values()[rows].to_vec());
        }
        Ok(cast::<Int64Array>(array)?.values()[rows].to_vec())
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        Ok(integers(rows.into(), ty))
    }
    fn nullable(rows: Vec<Option<Self>>, ty: &Encoding) -> Result<ArrayRef> {
        Ok(integers(rows.into(), ty))
    }
}

values!(bool, BooleanArray);
values!(
    String,
    StringArray,
    fn heap_bytes(&self) -> usize {
        self.capacity()
    }
);

impl<T: Value> Value for Vec<T> {
    fn construct(source: &Source, row: usize) -> Result<Self> {
        let Source::List(items) = source else { return Err(Error::other("expected Rust list")) };
        items.iter().map(|item| item.read(row)).collect()
    }
    const NULLABLE: bool = false;
    fn hidden(ty: &Encoding, rows: usize) -> Result<Self> {
        let Encoding::Tensor { width, .. } = ty else { return Ok(Vec::new()) };
        let n = *width as usize;
        tensor_capacity::<T>(rows, n)?;
        (0..n).map(|_| T::hidden(&Encoding::Scalar, n)).collect()
    }
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        if array.is_null(i) {
            return Err(Error::other("unexpected null list"));
        }
        let range = |offsets: &[i32]| offsets[i] as usize..offsets[i + 1] as usize;
        if let Some(fixed) = array.as_any().downcast_ref::<FixedSizeListArray>() {
            let width = fixed.value_length() as usize;
            return T::read_range(fixed.values(), i * width..(i + 1) * width);
        }
        if let Some(bytes) = array.as_any().downcast_ref::<BinaryArray>() {
            let items = UInt8Array::new(bytes.values().clone().into(), None);
            return T::read_range(&items, range(bytes.value_offsets()));
        }
        // A byte value above the inline limit arrives as a stored descriptor.
        #[cfg(target_os = "linux")]
        if array
            .as_any()
            .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
            .is_some_and(|a| a.value_length() == 52)
        {
            let stored = <crate::Blob as Value>::read(array, i)?;
            let data = stored.read_range(0..stored.len())?;
            let items = UInt8Array::from(data.to_vec());
            return T::read_range(&items, 0..items.len());
        }
        if let Some(literal) = array.as_any().downcast_ref::<StringArray>() {
            use base64::{Engine, engine::general_purpose::STANDARD};
            let bytes = UInt8Array::from(STANDARD.decode(literal.value(i)).map_err(Error::other)?);
            return T::read_range(&bytes, 0..bytes.len());
        }
        if array.as_any().is::<arrow_array::StructArray>() {
            return crate::Tensor::<T>::read(array, i).map(crate::Tensor::into_values);
        }
        let list = cast::<ListArray>(array)?;
        if let arrow_schema::DataType::List(item) = list.data_type()
            && let Some(dims) = crate::input::field_shape(item)?
        {
            return range(list.value_offsets())
                .map(|i| T::read_field(list.values(), i, Some(&dims)))
                .collect();
        }
        T::read_range(list.values(), range(list.value_offsets()))
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        vectors(rows.into_iter().map(Some), ty)
    }
    fn nullable(rows: Vec<Option<Self>>, ty: &Encoding) -> Result<ArrayRef> {
        vectors(rows.into_iter(), ty)
    }
    fn heap_bytes(&self) -> usize {
        self.capacity() * size_of::<T>() + self.iter().map(Value::heap_bytes).sum::<usize>()
    }
}

impl<T: Value> Value for Option<T> {
    fn construct(source: &Source, row: usize) -> Result<Self> {
        if matches!(source, Source::Null) { Ok(None) } else { source.read(row).map(Some) }
    }
    const NULLABLE: bool = true;
    fn hidden(_: &Encoding, _: usize) -> Result<Self> {
        Ok(None)
    }
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        Self::read_field(array, i, None)
    }
    fn read_field(array: &dyn Array, i: usize, dims: Option<&[usize]>) -> Result<Self> {
        if array.is_null(i) { Ok(None) } else { T::read_field(array, i, dims).map(Some) }
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        T::nullable(rows, ty)
    }
    fn heap_bytes(&self) -> usize {
        self.as_ref().map_or(0, Value::heap_bytes)
    }
}

// A null tensor is still a full physical slot. Reject excessive padding
// before allocating the child buffer, including under null record elements.
fn tensor_capacity<T>(rows: usize, n: usize) -> Result<usize> {
    rows.checked_mul(n)
        .filter(|&count| count <= ipc::FRAME / size_of::<T>().max(1))
        .ok_or_else(|| Error::other("Rust tensor exceeds frame budget"))
}

fn vectors<T: Value>(rows: impl ExactSizeIterator<Item = Option<Vec<T>>>, ty: &Encoding) -> Result<ArrayRef> {
    if matches!(ty, Encoding::Dynamic(_)) {
        let tensors = rows.map(|row| {
            row.map(|values| crate::Tensor::new(vec![values.len()], values).map_err(Error::other)).transpose()
        });
        return super::tensor::dynamic(tensors);
    }
    let mut valid = NullBufferBuilder::new(rows.len());
    if let Encoding::Tensor { width, .. } = ty {
        let n = *width as usize;
        let capacity = tensor_capacity::<T>(rows.len(), n)?;
        let mut values = Vec::new();
        for row in rows {
            valid.append(row.is_some());
            match row {
                Some(row) if row.len() != n => {
                    return Err(Error::other("Rust tensor length does not match dimensions"));
                }
                Some(row) if values.is_empty() => {
                    values = row;
                    values.try_reserve_exact(capacity - n).map_err(Error::other)?;
                }
                Some(row) => values.extend(row),
                None => {
                    if values.is_empty() {
                        values.try_reserve_exact(capacity).map_err(Error::other)?;
                    }
                    for _ in 0..n {
                        values.push(T::hidden(&Encoding::Scalar, capacity)?);
                    }
                }
            }
        }
        let data = T::array(values, &Encoding::Scalar)?;
        let item = Arc::new(Field::new("item", data.data_type().clone(), false));
        let list = FixedSizeListArray::try_new(item, *width, data, valid.finish()).map_err(Error::other)?;
        return Ok(Arc::new(list));
    }
    let item = match ty {
        Encoding::List(child) => child.as_ref(),
        Encoding::Bytes | Encoding::Values(_) => &Encoding::Scalar,
        _ => return Err(Error::other("unexpected Rust vector field")),
    };
    let mut offsets = Vec::with_capacity(rows.len() + 1);
    offsets.push(0i32);
    let mut values = Vec::new();
    for row in rows {
        valid.append(row.is_some());
        if let Some(row) = row {
            values.extend(row);
        }
        offsets.push(i32::try_from(values.len()).map_err(Error::other)?);
    }
    let data = T::array(values, item)?;
    let offsets = OffsetBuffer::new(offsets.into());
    if matches!(ty, Encoding::Bytes) {
        let bytes = cast::<UInt8Array>(&data)?;
        let binary = BinaryArray::try_new(offsets, bytes.values().inner().clone(), valid.finish())
            .map_err(Error::other)?;
        return Ok(Arc::new(binary));
    }
    let field = Arc::new(item.field("item", &data, T::NULLABLE));
    let list = ListArray::try_new(field, offsets, data, valid.finish()).map_err(Error::other)?;
    Ok(Arc::new(list))
}
