//! Test-mode workers: `JobPool::in_process`, each slot a Python `Worker` loop on a thread (spec 9.4).

use std::sync::Arc;

use fg_node::execution::WorkerPool;
use pyo3::prelude::*;

struct Threads {
    rt: Arc<tokio::runtime::Runtime>,
    worker: Py<PyAny>,
}

impl fg_node::pool::ThreadWorkers for Threads {
    fn start(
        &self,
        conn: fg_protocol::transport::Conn,
        hello: fg_protocol::Message,
    ) -> fg_core::Result<()> {
        let link = crate::link::WorkerLink::start(self.rt.clone(), conn, hello, true);
        Python::attach(|py| {
            let thread = py.import("threading")?.getattr("Thread")?.call1((
                py.None(),
                self.worker.bind(py),
                py.None(),
                (Py::new(py, link)?,),
            ))?;
            thread.setattr("daemon", true)?;
            thread.call_method0("start").map(|_| ())
        })
        .map_err(|e: PyErr| fg_core::Error::Worker(format!("starting a worker thread: {e}")))
    }

    fn pythonpath(&self) -> Option<String> {
        Python::attach(|py| {
            let path: Vec<String> = py.import("sys")?.getattr("path")?.extract()?;
            let cwd = std::env::current_dir().ok();
            let mut entries = Vec::with_capacity(path.len());
            for p in path {
                let entry = if p.is_empty() {
                    match &cwd {
                        Some(d) => d.as_os_str().to_os_string(),
                        None => continue,
                    }
                } else {
                    std::ffi::OsString::from(p)
                };
                if !entries.contains(&entry) {
                    entries.push(entry);
                }
            }
            Ok::<_, PyErr>(
                std::env::join_paths(&entries)
                    .ok()
                    .and_then(|s| s.into_string().ok())
                    .filter(|s| !s.is_empty()),
            )
        })
        .ok()
        .flatten()
    }
}

pub(crate) fn pool(
    py: Python<'_>,
    rt: Arc<tokio::runtime::Runtime>,
    worker: Py<PyAny>,
    project: &str,
    budget: fg_core::Budget,
    seal_key: [u8; 32],
) -> PyResult<Arc<dyn WorkerPool>> {
    let python: String = py.import("sys")?.getattr("executable")?.extract()?;
    Ok(fg_node::pool::JobPool::in_process(
        Arc::new(Threads { rt, worker }),
        project,
        budget,
        python.into(),
        seal_key,
    ))
}
