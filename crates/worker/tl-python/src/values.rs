//! Builders are populated before Python regains control of a yielded object.
use arrow_array::{ArrowPrimitiveType, builder::*, types::Float16Type};
use arrow_schema::{DataType as D, Field, TimeUnit};
use chrono::{DateTime, FixedOffset, NaiveDateTime};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt, PyList, PyString, PyType};

type Builder = Box<dyn ArrayBuilder>;

/// Estimate payload as we append, without walking a completed row again.
/// The IPC writer separately enforces a hard limit on the complete frame.
#[derive(Default)]
pub struct Budget(usize);

impl Budget {
    pub fn full(&self) -> bool {
        self.0 >= 8 << 20
    }

    fn charge(&mut self, n: usize) -> PyResult<()> {
        if n > super::MAX_BYTES {
            return Err(super::invalid("worker batch too large"));
        }
        self.0 += n;
        Ok(())
    }
}

pub fn validate(field: &Field) -> PyResult<()> {
    match field.data_type() {
        D::Int64
        | D::Int32
        | D::Int16
        | D::Int8
        | D::UInt8
        | D::UInt16
        | D::UInt32
        | D::UInt64
        | D::Float16
        | D::Float32
        | D::Float64
        | D::Boolean
        | D::Binary
        | D::Utf8
        | D::Timestamp(TimeUnit::Microsecond, _)
        | D::FixedSizeBinary(52) => Ok(()),
        D::List(item) => validate(item),
        D::FixedSizeList(item, n) if *n > 0 => validate(item),
        D::Struct(fields) => fields.iter().try_for_each(|f| validate(f)),
        other => Err(PyTypeError::new_err(format!("unsupported output type {other}"))),
    }
}

pub struct Columns {
    pub builders: Vec<Builder>,
    cached: Option<(Py<PyType>, bool)>,
    names: Vec<Py<PyString>>,
}

impl Columns {
    pub fn new(py: Python<'_>, fields: &[std::sync::Arc<Field>], keys: usize) -> Self {
        Self {
            // Fixed-size tensors may be large. Do not reserve a frame of them up front.
            builders: fields.iter().map(|f| make_builder(f.data_type(), 0)).collect(),
            cached: None,
            names: fields[keys..].iter().map(|f| PyString::intern(py, f.name()).unbind()).collect(),
        }
    }

    fn is_record(&mut self, value: &Bound<'_, PyAny>) -> PyResult<bool> {
        let py = value.py();
        let cls = value.get_type();
        if let Some((previous, record)) = &self.cached
            && previous.is(&cls)
        {
            return Ok(*record);
        }
        // Tensor is a dataclass-shaped cell, not a row of two output columns.
        let record =
            cls.hasattr("__dataclass_fields__")? && !cls.is(&py.import("tensorlane")?.getattr("Tensor")?);
        if record {
            let fields = py.import("dataclasses")?.call_method1("fields", (&cls,))?;
            if fields.len()? != self.names.len() {
                return Err(PyTypeError::new_err("returned dataclass fields do not match output schema"));
            }
            for (f, name) in fields.try_iter()?.zip(&self.names) {
                if !f?.getattr("name")?.eq(name)? {
                    return Err(PyTypeError::new_err("returned dataclass fields do not match output schema"));
                }
            }
        } else if self.names.len() != 1 {
            return Err(PyTypeError::new_err("expected dataclass output"));
        }
        self.cached = Some((cls.unbind(), record));
        Ok(record)
    }

    pub fn push(
        &mut self,
        fields: &[std::sync::Arc<Field>],
        keys: &[Py<PyAny>],
        value: &Bound<'_, PyAny>,
        publish: &Py<PyAny>,
        union: bool,
        budget: &mut Budget,
    ) -> PyResult<()> {
        let py = value.py();
        let record = self.is_record(value)?;
        if union && !record {
            return Err(PyTypeError::new_err("output does not match declared ports"));
        }
        for (i, key) in keys.iter().enumerate() {
            append(&mut self.builders[i], &fields[i], key.bind(py), publish, false, budget)?;
        }
        let offset = keys.len();
        if !record {
            return append(&mut self.builders[offset], &fields[offset], value, publish, false, budget);
        }
        for (i, name) in self.names.iter().enumerate() {
            let cell = value.getattr(name.bind(py))?;
            append(&mut self.builders[offset + i], &fields[offset + i], &cell, publish, false, budget)?;
        }
        Ok(())
    }
}

fn append(
    builder: &mut Builder,
    field: &Field,
    v: &Bound<'_, PyAny>,
    publish: &Py<PyAny>,
    masked: bool,
    budget: &mut Budget,
) -> PyResult<()> {
    let null = v.is_none();
    budget.charge(match field.data_type() {
        D::FixedSizeBinary(_) => 52,
        D::Int32 | D::UInt32 | D::Float32 => 4,
        D::Int16 | D::UInt16 | D::Float16 => 2,
        D::UInt8 | D::Int8 | D::Boolean => 1,
        _ => 8,
    })?;
    let wrong = || {
        PyTypeError::new_err(format!(
            "expected {} for output {}, got {}",
            field.data_type().to_string().to_lowercase(),
            field.name(),
            v.get_type().name().unwrap_or_else(|_| PyString::new(v.py(), "?"))
        ))
    };
    if null && !masked && !field.is_nullable() {
        return Err(wrong());
    }
    // make_builder constructs these exact types from the validated field.
    macro_rules! typed {
        ($ty:ty) => {
            builder.as_any_mut().downcast_mut::<$ty>().expect("builder matches field")
        };
    }
    macro_rules! scalar {
        ($ty:ty, $valid:expr, $value:expr) => {{
            let b = typed!($ty);
            if null {
                b.append_null();
            } else if $valid {
                b.append_value($value);
            } else {
                return Err(wrong());
            }
        }};
    }
    let int = || v.is_exact_instance_of::<PyInt>();
    let number = || v.is_exact_instance_of::<PyFloat>() || int();
    match field.data_type() {
        D::Int64 => scalar!(Int64Builder, int(), v.extract::<i64>()?),
        D::Int32 => scalar!(Int32Builder, int(), v.extract::<i32>()?),
        D::Int16 => scalar!(Int16Builder, int(), v.extract::<i16>()?),
        D::Int8 => scalar!(Int8Builder, int(), v.extract::<i8>()?),
        D::UInt8 => scalar!(UInt8Builder, int(), v.extract::<u8>()?),
        D::UInt16 => scalar!(UInt16Builder, int(), v.extract::<u16>()?),
        D::UInt32 => scalar!(UInt32Builder, int(), v.extract::<u32>()?),
        D::UInt64 => scalar!(UInt64Builder, int(), v.extract::<u64>()?),
        D::Float16 => scalar!(Float16Builder, number(), {
            <Float16Type as ArrowPrimitiveType>::Native::from_f64(v.extract::<f64>()?)
        }),
        D::Float64 => scalar!(Float64Builder, number(), v.extract::<f64>()?),
        D::Float32 => scalar!(Float32Builder, number(), v.extract::<f32>()?),
        D::Boolean => scalar!(BooleanBuilder, v.is_exact_instance_of::<PyBool>(), v.extract::<bool>()?),
        D::Utf8 => scalar!(StringBuilder, v.is_instance_of::<PyString>(), {
            let text = v.extract::<&str>()?;
            budget.charge(text.len())?;
            text
        }),
        D::Binary => scalar!(BinaryBuilder, v.is_instance_of::<PyBytes>(), {
            let bytes = v.extract::<&[u8]>()?;
            budget.charge(bytes.len())?;
            bytes
        }),
        D::Timestamp(_, _) => {
            let b = typed!(TimestampMicrosecondBuilder);
            if null {
                b.append_null();
            } else if v.getattr("tzinfo")?.is_none() {
                b.append_value(v.extract::<NaiveDateTime>()?.and_utc().timestamp_micros());
            } else {
                // A named zone has no single offset, so Python resolves it.
                let utc = v.py().import("datetime")?.getattr("timezone")?.getattr("utc")?;
                let fixed = v.extract::<DateTime<FixedOffset>>();
                let instant = match fixed {
                    Ok(instant) => instant,
                    Err(_) => v.call_method1("astimezone", (utc,))?.extract()?,
                };
                b.append_value(instant.timestamp_micros());
            }
        }
        D::FixedSizeBinary(52) => {
            let b = typed!(FixedSizeBinaryBuilder);
            if null {
                b.append_null();
            } else {
                let descriptor = publish.bind(v.py()).call1((v,))?;
                b.append_value(descriptor.extract::<&[u8]>()?).map_err(super::invalid)?;
            }
        }
        D::List(item) => {
            let b = typed!(ListBuilder<Builder>);
            if !null {
                let list = v
                    .cast::<PyList>()
                    .map_err(|_| PyTypeError::new_err(format!("expected list in {}", field.name())))?;
                for value in list.iter() {
                    append(b.values(), item, &value, publish, false, budget)?;
                }
            }
            b.append(!null);
        }
        D::FixedSizeList(item, width) => {
            let b = typed!(FixedSizeListBuilder<Builder>);
            if null {
                // A missing list record can hide a required fixed-width tensor.
                // Check the physical extent before padding even one child.
                let n = *width as usize;
                let bytes = item
                    .data_type()
                    .primitive_width()
                    .map_or_else(|| n.div_ceil(8), |size| n.saturating_mul(size));
                if bytes > super::MAX_BYTES.saturating_sub(budget.0) {
                    return Err(super::invalid("worker batch too large"));
                }
                // A fixed-width child stays dense even when the enclosing
                // record is absent. Lance may drop its hidden tensor mask.
                let zero = if item.data_type() == &D::Boolean {
                    PyBool::new(v.py(), false).to_owned().into_any()
                } else {
                    0i64.into_pyobject(v.py())?.into_any()
                };
                for _ in 0..*width {
                    append(b.values(), item, &zero, publish, false, budget)?;
                }
            } else {
                let list = v.cast::<PyList>()?;
                if list.len() != *width as usize {
                    return Err(PyValueError::new_err(format!("wrong tensor size in {}", field.name())));
                }
                for value in list.iter() {
                    append(b.values(), item, &value, publish, false, budget)?;
                }
            }
            b.append(!null);
        }
        D::Struct(fields) => {
            let b = typed!(StructBuilder);
            if !null {
                let cls = v.get_type();
                let attrs = cls.getattr("__dataclass_fields__").map_err(|_| wrong())?;
                if attrs.len()? != fields.len() {
                    return Err(wrong());
                }
                for (attr, expected) in attrs.try_iter()?.zip(fields) {
                    if !attr?.eq(expected.name().as_str())? {
                        return Err(wrong());
                    }
                }
            }
            for (child, spec) in b.field_builders_mut().iter_mut().zip(fields) {
                if null {
                    append(child, spec, v, publish, true, budget)?;
                } else {
                    append(child, spec, &v.getattr(spec.name().as_str())?, publish, false, budget)?;
                }
            }
            b.append(!null);
        }
        _ => return Err(wrong()),
    }
    Ok(())
}
