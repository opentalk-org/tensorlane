//! `fieldgraph._native`: the Rust runtime embedded in the Python package. In test mode it
//! runs the coordinator and a node runtime in-process; Arrow batches cross the boundary
//! through the Arrow C stream interface without copying.

#![recursion_limit = "256"]

mod actor;
mod arrow_ffi;
mod client;
mod link;
mod runtime;
mod workers;

use pyo3::prelude::*;

pyo3::create_exception!(_native, RecipeConflict, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, VersionGone, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, PermissionDenied, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, FieldgraphError, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, PlanningError, pyo3::exceptions::PyValueError);

/// Map a runtime error to the Python exception of the same name.
pub(crate) fn to_py(e: fg_core::Error) -> PyErr {
    use fg_core::Error as E;
    match e {
        E::RecipeConflict(m) => RecipeConflict::new_err(m),
        E::VersionGone(m) => VersionGone::new_err(m),
        E::PermissionDenied(m) => PermissionDenied::new_err(m),
        E::Definition(m) | E::Planning(m) => PlanningError::new_err(m),
        E::NotFound(m) => pyo3::exceptions::PyKeyError::new_err(m),
        other => FieldgraphError::new_err(other.to_string()),
    }
}

/// BLAKE3-256 of bytes, hex: the hash every Fieldgraph key uses.
#[pyfunction]
fn hash_bytes(data: &[u8]) -> String {
    fg_core::Key::of(data).to_hex()
}

/// Tables a SQL query reads.
#[pyfunction]
fn referenced_tables(sql: &str) -> PyResult<Vec<String>> {
    fg_store::sql::referenced_tables(sql).map_err(to_py)
}

/// The text a view's SQL is keyed by: reformatting it is not a code change.
#[pyfunction]
fn normalized_sql(sql: &str) -> String {
    fg_store::sql::normalized_sql(sql)
}

/// A column two declared row types (hex Arrow IPC schemas) give types that do not unify,
/// with both types: two sources of one table that cannot be one column.
#[pyfunction]
fn type_conflict(a: &str, b: &str) -> PyResult<Option<(String, String, String)>> {
    let (a, b) = (
        fg_store::tables::declared_schema("", a).map_err(to_py)?,
        fg_store::tables::declared_schema("", b).map_err(to_py)?,
    );
    Ok(fg_store::tables::type_conflict(&a, &b).map(|(c, x, y)| (c, x.to_string(), y.to_string())))
}

/// Whether a view's query selects `_id` in every arm; `None` when it cannot tell.
#[pyfunction]
fn selects_id(sql: &str) -> Option<bool> {
    fg_store::sql::selects_id(sql)
}

/// The `fg` CLI, for the package's `fg` script (`fieldgraph.cli`): `argv` with the program
/// name first. Returns the exit code.
#[pyfunction]
fn cli(py: Python<'_>, argv: Vec<std::ffi::OsString>) -> i32 {
    match py.detach(|| fg::main(argv)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("Error: {e:?}");
            1
        }
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    fg_core::init_logging();
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add_function(wrap_pyfunction!(hash_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(referenced_tables, m)?)?;
    m.add_function(wrap_pyfunction!(normalized_sql, m)?)?;
    m.add_function(wrap_pyfunction!(selects_id, m)?)?;
    m.add_function(wrap_pyfunction!(type_conflict, m)?)?;
    m.add_class::<runtime::Runtime>()?;
    m.add_class::<actor::ActorLink>()?;
    m.add_class::<actor::ActorReply>()?;
    m.add_class::<workers::Feed>()?;
    m.add_class::<client::Client>()?;
    m.add_class::<link::WorkerLink>()?;
    m.add("RecipeConflict", m.py().get_type::<RecipeConflict>())?;
    m.add("VersionGone", m.py().get_type::<VersionGone>())?;
    m.add("PermissionDenied", m.py().get_type::<PermissionDenied>())?;
    m.add("FieldgraphError", m.py().get_type::<FieldgraphError>())?;
    m.add("PlanningError", m.py().get_type::<PlanningError>())?;
    Ok(())
}
