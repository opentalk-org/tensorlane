//! Native errors as Python exceptions (docs/contract/errors.md): `Plan` → `PlanningError` (a
//! `ValueError`), `Invalid` → `ValueError`, `NotFound` → `KeyError`, `Conflict`, `Gone` and
//! `Denied` → `fieldgraph.project.RecipeConflict`, `VersionGone`, `PermissionDenied`; the rest →
//! `FieldgraphError`.

use fg_model::Error;
use pyo3::exceptions::{PyException, PyKeyError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyType;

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
    let message = e.to_string();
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

#[cfg(test)]
#[path = "tests/errors.rs"]
mod tests;
