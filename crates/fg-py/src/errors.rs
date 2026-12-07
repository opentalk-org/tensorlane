//! Native errors as Python exceptions (docs/contract/errors.md): `Plan` → `PlanningError` (a
//! `ValueError`), `Invalid` → `ValueError`, `NotFound` → `KeyError`, `Conflict`, `Gone` and
//! `Denied` → `fieldgraph.project.RecipeConflict`, `VersionGone`, `PermissionDenied`; the rest →
//! `FieldgraphError`. Also the Python arguments of `Runtime` (dicts, job ids, JSON) as Rust types.

use fg_model::Error;
use fg_model::ids::JobId;
use fg_model::rpc::{Listing, TableOptions, WorkerDef};
use pyo3::exceptions::{PyException, PyKeyError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyType};

pyo3::create_exception!(_native, PlanningError, PyValueError);
pyo3::create_exception!(_native, FieldgraphError, PyException);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Class {
    Planning,
    Value,
    Key,
    /// An exception class of `fieldgraph.project`.
    Project(&'static str),
    Fieldgraph,
}

pub(crate) fn class(e: &Error) -> Class {
    match e {
        Error::Plan(_) => Class::Planning,
        Error::Invalid(_) => Class::Value,
        Error::NotFound(_) => Class::Key,
        Error::Conflict(_) => Class::Project("RecipeConflict"),
        Error::Gone(_) => Class::Project("VersionGone"),
        Error::Denied(_) => Class::Project("PermissionDenied"),
        Error::Oom(_) | Error::Transient(_) | Error::Failed(_) | Error::Corrupt(_) | Error::Arrow(_) => {
            Class::Fieldgraph
        }
    }
}

/// The Python exception of a native error.
pub(crate) fn py_err(e: Error) -> PyErr {
    let message = fg_model::user_text(&e.to_string());
    match class(&e) {
        Class::Planning => PlanningError::new_err(message),
        Class::Value => PyValueError::new_err(message),
        Class::Key => PyKeyError::new_err(message),
        Class::Fieldgraph => FieldgraphError::new_err(message),
        Class::Project(name) => Python::attach(|py| {
            let module = py.import("fieldgraph.project")?;
            let class = module.getattr(name)?.cast_into::<PyType>()?;
            Ok::<_, PyErr>(PyErr::from_type(class, message.clone()))
        })
        .unwrap_or_else(|_| FieldgraphError::new_err(message)),
    }
}

/// `?` for native results in Python methods.
pub(crate) trait Raise<T> {
    fn py(self) -> PyResult<T>;
}

impl<T> Raise<T> for fg_model::Result<T> {
    fn py(self) -> PyResult<T> {
        self.map_err(py_err)
    }
}

/// A dict item; a missing key reads as `None`.
fn item<'py, T: FromPyObjectOwned<'py>>(d: &Bound<'py, PyDict>, key: &str) -> PyResult<T> {
    let value = d.get_item(key)?.unwrap_or_else(|| d.py().None().into_bound(d.py()));
    value.extract().map_err(Into::into)
}

pub(crate) fn table_options(d: &Bound<PyDict>) -> PyResult<TableOptions> {
    let store = d.get_item("store")?.and_then(|s| s.extract::<String>().ok());
    let index = item::<Option<Vec<String>>>(d, "index")?.unwrap_or_default();
    let create_only = item::<Option<bool>>(d, "create_only")?.unwrap_or_default();
    Ok(TableOptions { store, index, doc: item(d, "doc")?, disk_cache: item(d, "disk_cache")?, create_only })
}

/// A cluster's per-table store is one its nodes can open: a URL or an absolute path
/// (definitions.md: relative local paths are rejected on a cluster).
pub(crate) fn cluster_store(rpc: &fg_model::rpc::Rpc) -> PyResult<()> {
    use fg_model::rpc::Rpc;
    let (Rpc::Declare { options, .. } | Rpc::Define { options, .. } | Rpc::DefineWriter { options, .. }) =
        rpc
    else {
        return Ok(());
    };
    match options.store.as_deref() {
        Some(s) if !s.contains("://") && !std::path::Path::new(s).is_absolute() => {
            Err(PyValueError::new_err(format!(
                "store {s:?}: a relative path names nothing on the cluster's nodes; give a URL or an absolute path"
            )))
        }
        _ => Ok(()),
    }
}

pub(crate) fn worker(d: &Bound<PyDict>) -> PyResult<WorkerDef> {
    let ops = item::<Vec<Bound<PyDict>>>(d, "ops")?;
    let listing = |o: Bound<PyDict>| Ok(Listing { op: item(&o, "op")?, graph: item(&o, "graph")? });
    Ok(WorkerDef {
        name: item(d, "name")?,
        ops: ops.into_iter().map(listing).collect::<PyResult<_>>()?,
        env: item(d, "env")?,
        cpu: item(d, "cpu")?,
        gpu: item(d, "gpu")?,
        vram: d.get_item("vram")?.and_then(|v| v.extract().ok()),
        memory: item(d, "memory")?,
        count: item(d, "count")?,
        hosts: item(d, "hosts")?,
    })
}

/// A job id; text that is not one names no job (`KeyError`).
pub(crate) fn job(id: &str) -> PyResult<JobId> {
    id.parse::<JobId>().map_err(|_| PyKeyError::new_err(format!("job {id:?}")))
}

/// Canonical JSON of a JSON-able value (`separators=(",", ":")`, `ensure_ascii=False`).
pub(crate) fn json(value: &Bound<PyAny>) -> PyResult<String> {
    let kwargs = PyDict::new(value.py());
    kwargs.set_item("separators", (",", ":"))?;
    kwargs.set_item("ensure_ascii", false)?;
    value.py().import("json")?.call_method("dumps", (value,), Some(&kwargs))?.extract()
}

#[cfg(test)]
#[path = "tests/errors.rs"]
mod tests;
