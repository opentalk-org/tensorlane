//! A worker process's connection to its node runtime (`python -m fieldgraph.workers`):
//! FGP over the shared-memory arena or the Unix socket. Bodies arrive as Arrow arrays that
//! point into the arena and reach pyarrow through the C stream interface, without copies.

use std::sync::{Arc, Mutex};

use fg_core::Error;
use fg_protocol::{Frame, Message, Resources};
use fg_transport::{Address, Peer, dial};
use pyo3::prelude::*;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::arrow_ffi::{batch_from_py, batch_to_reader};
use crate::runtime::new_tokio;
use crate::to_py;

/// Exit status of a worker stopped by a `Cancel` of the job it was running.
const CANCELLED_EXIT: i32 = 3;

#[pyclass(module = "fieldgraph._native")]
pub struct WorkerLink {
    rt: Arc<tokio::runtime::Runtime>,
    peer: Arc<Peer>,
    frames: Mutex<mpsc::Receiver<Frame>>,
    running: Arc<Mutex<Option<String>>>,
}

#[pymethods]
impl WorkerLink {
    /// Connect to the node runtime at `socket` (a Unix socket path) as a process of
    /// `worker` in `project`.
    #[new]
    #[pyo3(signature = (socket, project, worker, token, host, ops))]
    fn new(
        py: Python<'_>,
        socket: String,
        project: String,
        worker: String,
        token: Option<String>,
        host: String,
        ops: Vec<String>,
    ) -> PyResult<WorkerLink> {
        let rt = new_tokio()?;
        let hello = Message::Hello {
            process: std::process::id().to_string(),
            role: "worker".into(),
            project,
            worker: Some(worker),
            ops,
            language: "python".into(),
            resources: Resources::default(),
            transports: vec![],
            host,
            labels: vec![],
            listen: None,
            token,
            code: Default::default(),
        };
        let running: Arc<Mutex<Option<String>>> = Arc::default();
        let (peer, frames) = py
            .detach(|| {
                rt.block_on(async {
                    let (conn, h) = dial(&Address::Unix(socket.into()), hello, None).await?;
                    let (peer, mut incoming) = Peer::start(conn, h);
                    let (tx, rx) = mpsc::channel(64);
                    let running = running.clone();
                    tokio::spawn(async move {
                        while let Some(f) = incoming.recv().await {
                            if let Message::Cancel { job } = &f.message {
                                if running.lock().unwrap().as_deref() == Some(job.as_str()) {
                                    std::process::exit(CANCELLED_EXIT);
                                }
                                continue;
                            }
                            if tx.send(f).await.is_err() {
                                break;
                            }
                        }
                    });
                    Ok::<_, Error>((peer, rx))
                })
            })
            .map_err(to_py)?;
        Ok(WorkerLink {
            rt,
            peer,
            frames: Mutex::new(frames),
            running,
        })
    }

    /// The transport settled at `Hello` (`shm` or `unix`).
    #[getter]
    fn transport(&self) -> String {
        self.peer.kind.as_str().to_string()
    }

    /// The next message: `(header JSON, body reader or None)`, or None when the node closed
    /// the connection.
    fn recv(&self, py: Python<'_>) -> PyResult<Option<(String, Option<Py<PyAny>>)>> {
        let frame = py.detach(|| {
            let mut rx = self.frames.lock().unwrap();
            self.rt.block_on(rx.recv())
        });
        let Some(f) = frame else {
            return Ok(None);
        };
        let header = serde_json::to_string(&f.message).map_err(|e| to_py(Error::protocol(e)))?;
        let body = f.body.map(|b| batch_to_reader(py, b)).transpose()?;
        Ok(Some((header, body)))
    }

    /// Send a message (header JSON) with an optional Arrow body. `shared` lists memory the
    /// body's buffers may lie in that another process can map: `(address, length, file
    /// name under the shared-memory dir, file offset)`; buffers inside it are sent as
    /// references on a shared-memory connection, not copied.
    #[pyo3(signature = (header, body=None, shared=Vec::new()))]
    fn send(
        &self,
        py: Python<'_>,
        header: String,
        body: Option<&Bound<'_, PyAny>>,
        shared: Vec<(usize, usize, String, u64)>,
    ) -> PyResult<()> {
        let message: Message =
            serde_json::from_str(&header).map_err(|e| to_py(Error::protocol(e)))?;
        let body = body.map(|b| batch_from_py(py, b)).transpose()?;
        let peer = self.peer.clone();
        let _known: Vec<_> = shared
            .iter()
            .map(|(at, len, file, off)| fg_transport::shareable::register(*at, *len, file, *off))
            .collect();
        py.detach(|| self.rt.block_on(peer.send(Frame { message, body })))
            .map_err(to_py)
    }

    /// Bytes this process has copied into shared-memory frame bodies so far, and bytes it
    /// sent as references instead (for benchmarks and tests).
    #[staticmethod]
    fn body_bytes() -> (u64, u64) {
        fg_transport::body_bytes()
    }

    /// A control call to the node (`put_blob`, `secret`); returns the reply value as JSON.
    fn request(&self, py: Python<'_>, method: String, args: String) -> PyResult<String> {
        let args: Value = serde_json::from_str(&args).map_err(|e| to_py(Error::protocol(e)))?;
        let peer = self.peer.clone();
        let v = py
            .detach(|| self.rt.block_on(peer.call(&method, args)))
            .map_err(to_py)?;
        Ok(v.to_string())
    }

    /// The local path of a blob (the node's disk cache; nothing is copied).
    fn fetch(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let peer = self.peer.clone();
        py.detach(|| {
            self.rt.block_on(async move {
                let msg = Message::Fetch {
                    seq: peer.seq(),
                    hash: hash.clone(),
                    offset: 0,
                    len: None,
                };
                match peer.request(Frame::new(msg)).await?.message {
                    Message::Blob { path: Some(p), .. } => Ok(p),
                    other => Err(Error::Protocol(format!(
                        "Fetch of {hash}: got {}",
                        other.name()
                    ))),
                }
            })
        })
        .map_err(to_py)
    }

    /// Rows of stream parameter `param` of call `call` from `offset` in `pass`, or None at
    /// the end of the pass (`Read` / `Rows`).
    #[pyo3(signature = (call, param, pass_, offset))]
    fn read(
        &self,
        py: Python<'_>,
        call: u64,
        param: String,
        pass_: u64,
        offset: u64,
    ) -> PyResult<Option<Py<PyAny>>> {
        let peer = self.peer.clone();
        let f = py
            .detach(|| {
                self.rt.block_on(async move {
                    let msg = Message::Read {
                        seq: peer.seq(),
                        call,
                        param,
                        pass: pass_,
                        from: offset,
                        max_rows: 0,
                    };
                    peer.request(Frame::new(msg)).await
                })
            })
            .map_err(to_py)?;
        match f.message {
            Message::Rows { end: true, .. } => Ok(None),
            Message::Rows { .. } => f.body.map(|b| batch_to_reader(py, b)).transpose(),
            other => Err(to_py(Error::Protocol(format!(
                "Read: got {}",
                other.name()
            )))),
        }
    }

    /// The job whose batch this process runs now (`None` when idle); a `Cancel` of it
    /// stops the process.
    #[pyo3(signature = (job=None))]
    fn running(&self, job: Option<String>) {
        *self.running.lock().unwrap() = job;
    }
}
