//! Import the Arrow batch once. Cursors retain its buffers, and convert only
//! rows actually requested by user code, including noncontiguous selections.
use super::invalid;
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray, types::*};
use arrow_pyarrow::FromPyArrow;
use arrow_schema::{DataType as D, TimeUnit};
use chrono::{DateTime, Utc};
use pyo3::{
    IntoPyObjectExt,
    prelude::*,
    types::{PyBytes, PyDict, PyFloat, PyIterator, PyList, PyTuple},
};
use std::sync::Arc;

#[pyclass(frozen)]
pub struct Inputs {
    batch: RecordBatch,
    blob: Py<PyAny>,
}

#[pymethods]
impl Inputs {
    #[new]
    fn new(batch: &Bound<'_, PyAny>, blob: Py<PyAny>) -> PyResult<Self> {
        Ok(Self { batch: RecordBatch::from_pyarrow_bound(batch)?, blob })
    }

    #[staticmethod]
    fn timestamp(value: &str) -> PyResult<DateTime<Utc>> {
        let time = DateTime::parse_from_rfc3339(value)
            .map(|dt| dt.to_utc())
            .or_else(|_| value.parse::<chrono::NaiveDateTime>().map(|dt| dt.and_utc()))
            .map_err(|_| invalid("invalid ISO timestamp"))?;
        if !time.timestamp_subsec_nanos().is_multiple_of(1000) {
            return Err(invalid("timestamp exceeds microsecond precision"));
        }
        Ok(time)
    }

    fn groups(&self, positions: &Bound<'_, PyDict>, keys: usize) -> PyResult<super::keys::Groups> {
        super::keys::groups(&self.batch, &self.blob, positions, keys)
    }

    fn project(
        &self,
        py: Python<'_>,
        fields: Vec<(String, String, Option<Py<PyAny>>)>,
        record: Option<Py<PyAny>>,
    ) -> PyResult<Projection> {
        let mut columns = Vec::new();
        for (attr, slot, nested) in fields {
            let array = self
                .batch
                .column_by_name(&slot)
                .ok_or_else(|| invalid(format!("missing input slot {slot}")))?;
            columns.push(Column { attr, array: array.clone(), nested });
        }
        if columns.is_empty() || record.is_none() && columns.len() != 1 {
            return Err(invalid("invalid input projection"));
        }
        Ok(Projection(Arc::new(Project { columns, record, blob: self.blob.clone_ref(py) })))
    }
}

struct Column {
    attr: String,
    array: ArrayRef,
    nested: Option<Py<PyAny>>,
}
struct Project {
    columns: Vec<Column>,
    record: Option<Py<PyAny>>,
    blob: Py<PyAny>,
}

pub(super) fn cell<'py>(
    py: Python<'py>,
    arr: &ArrayRef,
    i: usize,
    blob: &Py<PyAny>,
    nested: Option<&Py<PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    if i >= arr.len() {
        return Err(invalid("input position out of range"));
    }
    if arr.data_type() == &D::Null || arr.is_null(i) {
        return Ok(py.None().into_bound(py));
    }
    macro_rules! primitive {
        ($t:ty) => {
            arr.as_primitive::<$t>().value(i).into_bound_py_any(py)
        };
    }
    match arr.data_type() {
        D::Int64 if nested.is_some_and(|t| t.bind(py).is(py.get_type::<PyFloat>())) => {
            (arr.as_primitive::<Int64Type>().value(i) as f64).into_bound_py_any(py)
        }
        D::Int64 => primitive!(Int64Type),
        D::Int32 => primitive!(Int32Type),
        D::Int16 => primitive!(Int16Type),
        D::Int8 => primitive!(Int8Type),
        D::UInt8 => primitive!(UInt8Type),
        D::UInt16 => primitive!(UInt16Type),
        D::UInt32 => primitive!(UInt32Type),
        D::UInt64 => primitive!(UInt64Type),
        D::Float16 => arr.as_primitive::<Float16Type>().value(i).to_f64().into_bound_py_any(py),
        D::Float32 => primitive!(Float32Type),
        D::Float64 => primitive!(Float64Type),
        D::Boolean => arr.as_boolean().value(i).into_bound_py_any(py),
        D::Utf8 => arr.as_string::<i32>().value(i).into_bound_py_any(py),
        D::LargeUtf8 => arr.as_string::<i64>().value(i).into_bound_py_any(py),
        D::Binary => {
            let bytes = PyBytes::new(py, arr.as_binary::<i32>().value(i));
            if let Some(path) = nested { path.bind(py).call1((bytes,)) } else { Ok(bytes.into_any()) }
        }
        D::LargeBinary => Ok(PyBytes::new(py, arr.as_binary::<i64>().value(i)).into_any()),
        D::FixedSizeBinary(size) => {
            let value = PyBytes::new(py, arr.as_fixed_size_binary().value(i));
            if *size != 52 {
                return Ok(value.into_any());
            }
            // A stored value: a blob stays a lazy handle; a `bytes` column's
            // converter reads the handle into bytes only when user code asks.
            let handle = blob.bind(py).call1((value,))?;
            if let Some(convert) = nested { convert.bind(py).call1((handle,)) } else { Ok(handle) }
        }
        D::Timestamp(TimeUnit::Microsecond, _) => {
            let dt = DateTime::<Utc>::from_timestamp_micros(
                arr.as_primitive::<TimestampMicrosecondType>().value(i),
            )
            .ok_or_else(|| invalid("invalid timestamp"))?;
            // SQL can drop Arrow timezone metadata. A timestamp always
            // denotes the same UTC instant, including before the epoch.
            dt.into_bound_py_any(py)
        }
        D::List(_) | D::FixedSizeList(_, _) | D::LargeList(_) => {
            let values = match arr.data_type() {
                D::List(_) => arr.as_list::<i32>().value(i),
                D::LargeList(_) => arr.as_list::<i64>().value(i),
                _ => arr.as_fixed_size_list().value(i),
            };
            let list = PyList::empty(py);
            for j in 0..values.len() {
                list.append(cell(py, &values, j, blob, nested)?)?;
            }
            if matches!(arr.data_type(), D::FixedSizeList(..))
                && let Some(tensor) = nested
            {
                return tensor.bind(py).call1((list,));
            }
            Ok(list.into_any())
        }
        D::Struct(fields) => {
            let attrs = PyDict::new(py);
            for (field, child) in fields.iter().zip(arr.as_struct().columns()) {
                attrs.set_item(field.name(), cell(py, child, i, blob, None)?)?;
            }
            if let Some(cls) = nested { cls.bind(py).call((), Some(&attrs)) } else { Ok(attrs.into_any()) }
        }
        dtype => Err(invalid(format!("unsupported input type {dtype}"))),
    }
}

impl Project {
    fn at<'py>(&self, py: Python<'py>, i: usize) -> PyResult<Bound<'py, PyAny>> {
        let value = |c: &Column| cell(py, &c.array, i, &self.blob, c.nested.as_ref());
        if let Some(record) = &self.record {
            let kwargs = PyDict::new(py);
            for c in &self.columns {
                kwargs.set_item(&c.attr, value(c)?)?;
            }
            record.bind(py).call((), Some(&kwargs))
        } else {
            value(&self.columns[0])
        }
    }
}

#[pyclass(frozen)]
pub struct Projection(Arc<Project>);
#[pymethods]
impl Projection {
    fn __call__<'py>(&self, py: Python<'py>, i: usize) -> PyResult<Bound<'py, PyAny>> {
        self.0.at(py, i)
    }

    fn rows(&self, positions: &Bound<'_, PyAny>) -> PyResult<Cursor> {
        Ok(Cursor { projection: self.0.clone(), indices: positions.try_iter()?.unbind() })
    }

    fn collect<'py>(&self, py: Python<'py>, positions: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyList>> {
        let list = PyList::empty(py);
        for pos in positions.try_iter()? {
            list.append(self.0.at(py, pos?.extract()?)?)?;
        }
        Ok(list)
    }
}

#[pyclass]
pub struct Cursor {
    projection: Arc<Project>,
    indices: Py<PyIterator>,
}
#[pymethods]
impl Cursor {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.indices.bind(py).clone().next().map(|pos| self.projection.at(py, pos?.extract()?)).transpose()
    }
}

// Direct row slots stay in Rust. Other argument forms use the bound resolver
// for literals, constructors, nested tuples, sampling or collection scopes.
enum Arg {
    Row(Arc<Project>),
    Bound(Py<PyAny>),
}
impl Arg {
    fn bind(obj: Bound<'_, PyAny>) -> Self {
        match obj.cast::<Projection>() {
            Ok(p) => Self::Row(p.get().0.clone()),
            Err(_) => Self::Bound(obj.unbind()),
        }
    }
    fn value<'py>(&self, index: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Row(p) => p.at(index.py(), index.extract()?),
            Self::Bound(f) => f.bind(index.py()).call1((index,)),
        }
    }
}

#[pyclass(frozen)]
pub struct Call {
    target: Py<PyAny>,
    positional: Vec<Arg>,
    keywords: Vec<(String, Arg)>,
}

#[pymethods]
impl Call {
    #[new]
    fn new(target: Py<PyAny>, args: Vec<Bound<'_, PyAny>>, kwargs: &Bound<'_, PyDict>) -> PyResult<Self> {
        let positional = args.into_iter().map(Arg::bind).collect();
        let keywords =
            kwargs.iter().map(|(k, v)| Ok((k.extract()?, Arg::bind(v)))).collect::<PyResult<_>>()?;
        Ok(Self { target, positional, keywords })
    }

    fn __call__<'py>(&self, index: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let py = index.py();
        let f = self.target.bind(py);
        if self.keywords.is_empty()
            && let [arg] = self.positional.as_slice()
        {
            return f.call1((arg.value(index)?,));
        }
        let args = self.positional.iter().map(|arg| arg.value(index)).collect::<PyResult<Vec<_>>>()?;
        let args = PyTuple::new(py, args)?;
        if self.keywords.is_empty() {
            return f.call1(args);
        }
        let kwargs = PyDict::new(py);
        for (k, v) in &self.keywords {
            kwargs.set_item(k, v.value(index)?)?;
        }
        f.call(args, Some(&kwargs))
    }

    /// Hand an unexpected awaitable back to the event loop without invoking
    /// that row twice. Known async functions are scheduled directly by Python.
    #[pyo3(signature = (writer, start, stop, emit, failures=None))]
    fn map<'py>(
        &self,
        py: Python<'py>,
        writer: &Bound<'py, super::output::Writer>,
        start: usize,
        stop: usize,
        emit: &Bound<'_, PyAny>,
        failures: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Option<(usize, Bound<'py, PyAny>)>> {
        let mut synchronous = None;
        for i in start..stop {
            let item = if let [Arg::Row(row)] = self.positional.as_slice()
                && self.keywords.is_empty()
            {
                self.target.bind(py).call1((row.at(py, i)?,))
            } else {
                self.__call__(&i.into_bound_py_any(py)?)
            };
            let item = match item {
                Ok(value) => value,
                Err(error) => {
                    let Some(failed) = failures else { return Err(error) };
                    if !error.is_instance_of::<pyo3::exceptions::PyException>(py) {
                        return Err(error);
                    }
                    failed.call1((i, error.value(py)))?;
                    continue;
                }
            };
            let cls = item.get_type();
            if synchronous.as_ref().is_none_or(|t: &Bound<'_, pyo3::types::PyType>| !t.is(&cls)) {
                if cls.hasattr("__await__")? {
                    return Ok(Some((i, item)));
                }
                synchronous = Some(cls);
            }
            let full = writer.try_borrow_mut()?.push(&item)?;
            if full && i + 1 < stop {
                emit.call1((writer,))?;
            }
        }
        Ok(None)
    }
}
