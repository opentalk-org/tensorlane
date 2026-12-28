//! Typed, unambiguous in-memory keys for cogroups and @key validation.
//! Never persist these bytes or use them as a cache identity.
use super::{input::cell, invalid};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray, types::*};
use arrow_schema::{DataType, TimeUnit};
use indexmap::IndexMap;
use pyo3::{
    prelude::*,
    types::{PyDict, PyTuple},
};
use std::collections::{HashMap, HashSet};

fn encode<'a>(
    arrays: impl Iterator<Item = &'a ArrayRef>,
    i: usize,
    null: &str,
    key: &mut Vec<u8>,
) -> PyResult<()> {
    key.clear();
    for arr in arrays {
        if i >= arr.len() || arr.data_type() == &DataType::Null || arr.is_null(i) {
            return Err(invalid(null));
        }
        match arr.data_type() {
            DataType::Int64 => key.extend(arr.as_primitive::<Int64Type>().value(i).to_le_bytes()),
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                key.extend(arr.as_primitive::<TimestampMicrosecondType>().value(i).to_le_bytes())
            }
            DataType::Boolean => key.push(arr.as_boolean().value(i) as u8),
            DataType::Float64 => {
                let x = arr.as_primitive::<Float64Type>().value(i);
                key.extend(if x == 0. { 0.0_f64 } else { x }.to_le_bytes());
            }
            DataType::Utf8 => {
                let s = arr.as_string::<i32>().value(i);
                key.extend(s.len().to_le_bytes());
                key.extend(s.as_bytes());
            }
            _ => return Err(invalid("unsupported key type")),
        }
    }
    Ok(())
}

#[derive(Default)]
pub struct Identities(HashMap<(Option<usize>, usize), HashSet<Vec<u8>>>);
impl Identities {
    pub fn check(
        &mut self,
        parent: Option<usize>,
        port: usize,
        batch: &RecordBatch,
        fields: &[usize],
    ) -> PyResult<()> {
        if fields.is_empty() {
            return Ok(());
        }
        let seen = self.0.entry((parent, port)).or_default();
        let err = "null or duplicate output identity";
        for i in 0..batch.num_rows() {
            let mut key = Vec::new();
            encode(fields.iter().map(|&j| batch.column(j)), i, err, &mut key)?;
            if !seen.insert(key) {
                return Err(invalid(err));
            }
        }
        Ok(())
    }
}

struct Group {
    key: Py<PyTuple>,
    members: Vec<Vec<usize>>,
}

// Converting only the current group keeps Python memory proportional to
// its length even for a domain containing many distinct keys.
#[pyclass]
pub struct Groups {
    domains: Vec<String>,
    rows: indexmap::map::IntoValues<Vec<u8>, Group>,
}

#[pymethods]
impl Groups {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<(Py<PyTuple>, Bound<'py, PyDict>)>> {
        let Some(group) = self.rows.next() else {
            return Ok(None);
        };
        let rows = PyDict::new(py);
        for (domain, indices) in self.domains.iter().zip(group.members) {
            rows.set_item(domain, indices)?;
        }
        Ok(Some((group.key, rows)))
    }
}

pub fn groups(
    batch: &RecordBatch,
    blob: &Py<PyAny>,
    positions: &Bound<'_, PyDict>,
    keys: usize,
) -> PyResult<Groups> {
    let py = positions.py();
    let mut groups = IndexMap::<Vec<u8>, Group>::new();
    let mut domains = Vec::new();
    let mut encoded = Vec::new();
    let mut types = None;
    for (d, (domain, order)) in positions.iter().enumerate() {
        let name = domain.extract::<String>()?;
        let columns = (0..keys)
            .map(|k| {
                batch.column_by_name(&format!("{name}.by:{k}")).ok_or_else(|| invalid("missing grouping key"))
            })
            .collect::<PyResult<Vec<_>>>()?;
        if order.len()? > 0 {
            let current: Vec<_> = columns.iter().map(|a| a.data_type().clone()).collect();
            if types.as_ref().is_some_and(|t| t != &current) {
                return Err(invalid("incompatible group keys"));
            }
            types = Some(current);
        }
        domains.push(name);
        for pos in order.try_iter()? {
            let i = pos?.extract::<usize>()?;
            encode(columns.iter().copied(), i, "null grouping key", &mut encoded)?;
            if let Some(group) = groups.get_mut(&encoded) {
                group.members[d].push(i);
            } else {
                let values =
                    columns.iter().map(|a| cell(py, a, i, blob, None)).collect::<PyResult<Vec<_>>>()?;
                let key = PyTuple::new(py, values)?.unbind();
                let mut members = vec![vec![]; positions.len()];
                members[d].push(i);
                groups.insert(encoded.clone(), Group { key, members });
            }
        }
    }
    Ok(Groups { domains, rows: groups.into_values() })
}
