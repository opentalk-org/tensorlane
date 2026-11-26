//! `fieldgraph._native`: the Rust runtime embedded in the Python package. One `Backend` class
//! serves both modes: test mode runs the coordinator (`ProjectHost`) and a node runtime in
//! this process, a cluster client talks to the coordinator and a data node. Arrow batches
//! cross the boundary through the Arrow C stream interface without copying.

#![recursion_limit = "256"]

mod actor;
mod arrow_ffi;
mod client;
mod link;
mod runtime;
mod workers;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, Weak};

use pyo3::prelude::*;

pyo3::create_exception!(_native, RecipeConflict, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, VersionGone, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, PermissionDenied, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, FieldgraphError, pyo3::exceptions::PyException);
pyo3::create_exception!(_native, PlanningError, pyo3::exceptions::PyValueError);
// `args[0]` is the hex hash; `Project._submit` uploads the bundle and submits once more.
pyo3::create_exception!(_native, BundleMissing, FieldgraphError);

/// Map a runtime error to the Python exception of the same name.
pub(crate) fn to_py(e: fg_core::Error) -> PyErr {
    use fg_core::Error as E;
    match e {
        E::RecipeConflict(m) => RecipeConflict::new_err(m),
        E::VersionGone(m) => VersionGone::new_err(m),
        E::PermissionDenied(m) => PermissionDenied::new_err(m),
        E::Definition(m) | E::Planning(m) => PlanningError::new_err(m),
        E::NotFound(m) => pyo3::exceptions::PyKeyError::new_err(m),
        E::BundleMissing { hash } => BundleMissing::new_err(hash.to_hex()),
        other => FieldgraphError::new_err(other.to_string()),
    }
}

/// Runs `f` to completion on `rt`; a panic inside becomes its text instead of unwinding.
pub(crate) fn caught<T>(
    rt: &tokio::runtime::Runtime,
    f: impl std::future::Future<Output = T>,
) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rt.block_on(f))).map_err(|p| {
        let text = p.downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| p.downcast_ref::<String>().cloned());
        let text = text.unwrap_or_else(|| "a panic".into());
        format!("internal error (a bug in Fieldgraph): {text}; recreate the project (fg.project) instead of retrying the call")
    })
}

/// The one guarded entry of every call into the runtime: GIL released, panics and errors as
/// Python exceptions, nothing after `_shutdown`.
pub(crate) fn guarded<T: Send>(
    py: Python<'_>,
    rt: &tokio::runtime::Runtime,
    f: impl std::future::Future<Output = fg_core::Result<T>> + Send,
) -> PyResult<T> {
    if SHUT_DOWN.load(Ordering::SeqCst) {
        return Err(FieldgraphError::new_err("the runtime has shut down"));
    }
    py.detach(|| caught(rt, f))
        .map_err(FieldgraphError::new_err)?
        .map_err(to_py)
}

/// A JSON value as a Python object (`json.loads`).
pub(crate) fn to_object(py: Python<'_>, v: &serde_json::Value) -> PyResult<Py<PyAny>> {
    Ok(py
        .import("json")?
        .call_method1("loads", (v.to_string(),))?
        .unbind())
}

/// A Python value as JSON (`json.dumps`); None is null.
pub(crate) fn to_json(py: Python<'_>, v: Option<&Bound<'_, PyAny>>) -> PyResult<serde_json::Value> {
    let Some(v) = v else {
        return Ok(serde_json::Value::Null);
    };
    let text: String = py.import("json")?.call_method1("dumps", (v,))?.extract()?;
    serde_json::from_str(&text).map_err(|e| to_py(fg_core::Error::protocol(e)))
}

/// Live runtimes of this process, for the atexit hook.
static LIVE: Mutex<Vec<Weak<dyn Shutdown>>> = Mutex::new(Vec::new());
/// Set by `_shutdown`; `guarded` refuses new calls once it is set.
pub(crate) static SHUT_DOWN: AtomicBool = AtomicBool::new(false);

/// What the atexit hook calls on each live runtime (spec 6.23, 8.3).
pub(crate) trait Shutdown: Send + Sync {
    fn shutdown(&self);
}

pub(crate) fn register(s: Weak<dyn Shutdown>) {
    let mut live = LIVE.lock().unwrap_or_else(|p| p.into_inner());
    live.retain(|w| w.strong_count() > 0);
    live.push(s);
}

/// Registered with `atexit`: waits for catalog transactions in flight and drops connections.
#[pyfunction]
fn _shutdown(py: Python<'_>) {
    SHUT_DOWN.store(true, Ordering::SeqCst);
    let live = std::mem::take(&mut *LIVE.lock().unwrap_or_else(|p| p.into_inner()));
    py.detach(move || {
        live.iter()
            .filter_map(Weak::upgrade)
            .for_each(|s| s.shutdown())
    });
}

// plan gap: fg-protocol's `random_u64` is crate-private (pipe and upload ids, the seal key).
pub(crate) fn random_u64() -> u64 {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    std::hash::BuildHasher::hash_one(
        &std::collections::hash_map::RandomState::new(),
        N.fetch_add(1, Ordering::Relaxed),
    )
}

/// BLAKE3-256 of bytes, hex: the hash every Fieldgraph key uses.
#[pyfunction]
fn hash_bytes(data: &[u8]) -> String {
    fg_core::Key::of(data).to_hex()
}

/// Tables a SQL query reads.
#[pyfunction]
fn referenced_tables(sql: &str) -> PyResult<Vec<String>> {
    let stmt = fg_store::sql::parse(sql).map_err(|e| PlanningError::new_err(e.text()))?;
    Ok(fg_store::sql::rewrite::referenced_tables(&stmt))
}

/// The text a view's SQL is keyed by: reformatting it is not a code change.
#[pyfunction]
fn normalized_sql(sql: &str) -> String {
    match fg_store::sql::parse(sql) {
        Ok(stmt) => fg_store::sql::rewrite::normalized_sql(&stmt),
        // plan gap: the kept fn returns a String with no error; a query that does not parse is keyed by its text.
        Err(_) => sql.trim().to_string(),
    }
}

/// A column two declared row types (hex Arrow IPC schemas) give types that do not unify.
#[pyfunction]
fn type_conflict(a: &str, b: &str) -> PyResult<Option<(String, String, String)>> {
    let (a, b) = (
        fg_store::tables::columns::declared_schema("", a).map_err(to_py)?,
        fg_store::tables::columns::declared_schema("", b).map_err(to_py)?,
    );
    Ok(fg_store::tables::schema::type_conflict(&a, &b)
        .map(|(c, x, y)| (c, x.to_string(), y.to_string())))
}

/// Whether a view's query selects `_id` in every arm; `None` when it cannot tell.
#[pyfunction]
fn selects_id(sql: &str) -> Option<bool> {
    fg_store::sql::parse(sql)
        .ok()
        .and_then(|s| fg_store::sql::classify::selects_id(&s))
}

/// The `fg` CLI, for the package's `fg` script: `argv` with the program name first.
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
    let py = m.py();
    py.import("os")?
        .getattr("environ")?
        .call_method1("setdefault", ("LANCE_USE_VERSION_HINT", "0"))?;
    fg_core::init_logging();
    m.add_function(wrap_pyfunction!(cli, m)?)?;
    m.add_function(wrap_pyfunction!(hash_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(referenced_tables, m)?)?;
    m.add_function(wrap_pyfunction!(normalized_sql, m)?)?;
    m.add_function(wrap_pyfunction!(selects_id, m)?)?;
    m.add_function(wrap_pyfunction!(type_conflict, m)?)?;
    m.add_function(wrap_pyfunction!(_shutdown, m)?)?;
    m.add_function(wrap_pyfunction!(client::runtime, m)?)?;
    m.add_function(wrap_pyfunction!(client::client, m)?)?;
    m.add_class::<client::Backend>()?;
    m.add_class::<actor::ActorLink>()?;
    m.add_class::<actor::ActorReply>()?;
    m.add_class::<link::WorkerLink>()?;
    m.add("RecipeConflict", py.get_type::<RecipeConflict>())?;
    m.add("VersionGone", py.get_type::<VersionGone>())?;
    m.add("PermissionDenied", py.get_type::<PermissionDenied>())?;
    m.add("FieldgraphError", py.get_type::<FieldgraphError>())?;
    m.add("PlanningError", py.get_type::<PlanningError>())?;
    m.add("BundleMissing", py.get_type::<BundleMissing>())?;
    m.add("SEED", fg_protocol::SEED)?;
    m.add("HANDLES", fg_protocol::HANDLES)?;
    py.import("atexit")?
        .call_method1("register", (m.getattr("_shutdown")?,))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panicking_call_is_an_internal_error() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let text = caught(&rt, async { panic!("lanes may be shared") }).unwrap_err();
        assert!(text.starts_with("internal error"), "{text}");
        assert!(text.contains("lanes may be shared") && text.contains("recreate the project"));
        assert_eq!(
            caught(&rt, async { 7 }).unwrap(),
            7,
            "the runtime still serves calls"
        );
    }
}
