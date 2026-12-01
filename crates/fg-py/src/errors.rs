//! Native errors as Python exceptions (docs/contract/errors.md): `Plan` → `PlanningError` (a
//! `ValueError`), `Invalid` → `ValueError`, `NotFound` → `KeyError`, `Conflict`, `Gone` and
//! `Denied` → `fieldgraph.project.RecipeConflict`, `VersionGone`, `PermissionDenied`; the rest →
//! `FieldgraphError`. Also the Python arguments of `Runtime` (dicts, job ids, JSON) as Rust types.

use fg_model::Error;
use fg_model::ids::{JobId, Key};
use fg_model::rpc::{JobMeta, Listing, RunOptions, Slice, TableOptions, WorkerDef};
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
    Ok(TableOptions { store, index, doc: item(d, "doc")?, disk_cache: item(d, "disk_cache")? })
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

pub(crate) fn run_options(d: &Bound<PyDict>) -> PyResult<RunOptions> {
    let list = |k| item::<Option<Vec<String>>>(d, k).map(Option::unwrap_or_default);
    let slices = item::<Option<Vec<Bound<PyDict>>>>(d, "slices")?.unwrap_or_default();
    let slice = |s: Bound<PyDict>| {
        let rows = fg_model::rpc::SliceRows::Also;
        Ok(Slice { op: item(&s, "op")?, sql: item(&s, "sql")?, params: item(&s, "params")?, rows })
    };
    Ok(RunOptions {
        follow: item::<Option<bool>>(d, "follow")?.unwrap_or_default(),
        refresh: list("refresh")?,
        slices: slices.into_iter().map(slice).collect::<PyResult<_>>()?,
        keep: list("keep")?,
        limit: item(d, "limit")?,
        name: item(d, "name")?,
    })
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
        memory: item(d, "memory")?,
        count: item(d, "count")?,
        hosts: item(d, "hosts")?,
    })
}

pub(crate) fn job_meta(d: &Bound<PyDict>) -> PyResult<JobMeta> {
    let lock = item::<Option<String>>(d, "lock")?.map(|k| k.parse::<Key>()).transpose().py()?;
    Ok(JobMeta {
        bundle: item(d, "bundle")?,
        lock,
        git_commit: item(d, "git_commit")?,
        git_dirty_hash: item(d, "git_dirty_hash")?,
        client_host: item(d, "client_host")?,
        targets: item::<Option<Vec<String>>>(d, "targets")?.unwrap_or_default(),
        ops: item::<Option<Vec<Bound<PyDict>>>>(d, "ops")?
            .unwrap_or_default()
            .iter()
            .map(op)
            .collect::<PyResult<_>>()?,
        bundles: Default::default(),
    })
}

/// An `fg.ops` row from the client's walk: `name`, `op_key`, `code_hash`, `packages` and `reaches`
/// (JSON), `doc` and `returns` (a `pa.Field`); the coordinator sets `defined` and the job.
fn op(d: &Bound<PyDict>) -> PyResult<fg_model::fleet::Op> {
    let returns = item::<Option<arrow_pyarrow::PyArrowType<arrow_schema::Field>>>(d, "returns")?;
    Ok(fg_model::fleet::Op {
        op_key: item::<String>(d, "op_key")?.parse().py()?,
        name: item(d, "name")?,
        code_hash: item(d, "code_hash")?,
        packages: item(d, "packages")?,
        reaches: item(d, "reaches")?,
        init: None,
        args: None,
        defined_in_job: None,
        doc: item(d, "doc")?,
        returns: returns
            .map(|f| serde_json::to_string(&f.0))
            .transpose()
            .map_err(|e| PyValueError::new_err(e.to_string()))?,
        defined: fg_model::record::Time(0),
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
