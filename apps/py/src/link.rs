//! A worker process's connection to its node runtime (`python -m fieldgraph.workers`):
//! FGP over the shared-memory arena or the Unix socket. Bodies arrive as Arrow arrays that
//! point into the arena and reach pyarrow through the C stream interface, without copies.
//! A worker started by hand on another machine connects to the node's data port over TCP
//! with mutual TLS; blobs and values then travel as bytes, kept in a local cache.

use std::sync::{Arc, Mutex};

use fg_core::Error;
use fg_protocol::transport::{Address, Peer, dial};
use fg_protocol::{Frame, Message, Resources};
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
    /// Connect to the node runtime at `address` (a Unix socket path, or `fg://host:port`
    /// with `identity`: JSON with the worker's `cert`, `key` and the cluster `ca`) as a
    /// process of `worker` in `project`.
    #[new]
    /// `resources`: JSON of the `Resources` the worker was started with.
    #[pyo3(signature = (address, project, worker, token, host, ops, resources=None, identity=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        address: String,
        project: String,
        worker: String,
        token: Option<String>,
        host: String,
        ops: Vec<String>,
        resources: Option<String>,
        identity: Option<String>,
    ) -> PyResult<WorkerLink> {
        let resources: Resources = match resources {
            Some(r) => serde_json::from_str(&r).map_err(|e| to_py(Error::protocol(e)))?,
            None => Resources::default(),
        };
        let (address, tls) = match identity {
            None => (Address::Unix(address.into()), None),
            Some(id) => {
                let v: Value = serde_json::from_str(&id).map_err(|e| to_py(Error::protocol(e)))?;
                let ca = v["ca"].as_str().unwrap_or_default();
                let id = fg_protocol::transport::identity_from(&v).map_err(to_py)?;
                let tls =
                    fg_protocol::transport::tls::client_config(ca, Some(&id)).map_err(to_py)?;
                (Address::parse(&address).map_err(to_py)?, Some(tls))
            }
        };
        let rt = new_tokio()?;
        let hello = Message::Hello {
            process: std::process::id().to_string(),
            role: "worker".into(),
            project,
            worker: Some(worker),
            ops,
            language: "python".into(),
            resources,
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
                    let (conn, h) = dial(&address, hello, tls).await?;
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
            .map(|(at, len, file, off)| {
                fg_protocol::transport::shareable::register(*at, *len, file, *off)
            })
            .collect();
        py.detach(|| self.rt.block_on(peer.send(Frame { message, body })))
            .map_err(to_py)
    }

    /// Bytes this process has copied into shared-memory frame bodies so far, and bytes it
    /// sent as references instead (for benchmarks and tests).
    #[staticmethod]
    fn body_bytes() -> (u64, u64) {
        fg_protocol::transport::body_bytes()
    }

    /// A control call to the node (`put_blob`, `secret`, `value`); returns the reply value
    /// as JSON. Over TCP, `put_blob` sends the file's bytes piece by piece, and a `value`
    /// reply's bytes land in the local cache, whose path replaces the node's.
    fn request(&self, py: Python<'_>, method: String, args: String) -> PyResult<String> {
        let args: Value = serde_json::from_str(&args).map_err(|e| to_py(Error::protocol(e)))?;
        let peer = self.peer.clone();
        let remote = peer.kind == fg_protocol::transport::TransportKind::Tcp;
        let v = py
            .detach(|| {
                self.rt.block_on(async move {
                    if !remote {
                        return peer.call(&method, args).await;
                    }
                    if method == "put_blob" {
                        let path = args["path"].as_str().unwrap_or_default();
                        let file = tokio::fs::File::open(path).await?;
                        return Ok(Value::String(
                            fg_protocol::transport::upload(&peer, file).await?,
                        ));
                    }
                    let f = peer.call_frame(&method, args, None).await?;
                    let Message::Reply { value, .. } = f.message else {
                        return Err(Error::Protocol(format!(
                            "{method}: got {}",
                            f.message.name()
                        )));
                    };
                    match f.body {
                        Some(b) => {
                            let bytes = fg_protocol::transport::batch_bytes(Some(&b))?;
                            let name = blake3::hash(&bytes).to_hex().to_string();
                            Ok(Value::String(cache_file(&name, &bytes)?))
                        }
                        None => Ok(value),
                    }
                })
            })
            .map_err(to_py)?;
        Ok(v.to_string())
    }

    /// The local path of a blob: the node's disk cache (nothing is copied), or over TCP this
    /// machine's worker cache, filled piece by piece.
    fn fetch(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let peer = self.peer.clone();
        py.detach(|| {
            self.rt.block_on(async move {
                if peer.kind == fg_protocol::transport::TransportKind::Tcp {
                    return cache_chunks(
                        &hash,
                        fg_protocol::transport::fetch_chunks(peer, hash.clone()),
                    )
                    .await;
                }
                let msg = Message::Fetch {
                    seq: peer.seq(),
                    hash: hash.clone(),
                    offset: 0,
                    len: None,
                };
                let f = peer.request(Frame::new(msg)).await?;
                match f.message {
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

/// `bytes` as file `name` of this machine's worker cache (blobs and values a node sent over
/// TCP); a file already there is kept.
fn cache_file(name: &str, bytes: &[u8]) -> fg_core::Result<String> {
    let path = worker_cache()?.join(name);
    if !path.exists() {
        let tmp = path.with_file_name(format!(".{name}.{}", std::process::id()));
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, &path)?;
    }
    Ok(path.display().to_string())
}

/// `cache_file` for bytes that arrive in pieces, one in memory at a time.
async fn cache_chunks(
    name: &str,
    chunks: impl futures::Stream<Item = fg_core::Result<Vec<u8>>>,
) -> fg_core::Result<String> {
    use futures::TryStreamExt;
    use tokio::io::AsyncWriteExt;
    let path = worker_cache()?.join(name);
    if !path.exists() {
        let tmp = path.with_file_name(format!(".{name}.{}", std::process::id()));
        let mut file = tokio::fs::File::create(&tmp).await?;
        futures::pin_mut!(chunks);
        while let Some(chunk) = chunks.try_next().await? {
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        tokio::fs::rename(&tmp, &path).await?;
    }
    Ok(path.display().to_string())
}

fn worker_cache() -> fg_core::Result<std::path::PathBuf> {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(&std::env::var("HOME").unwrap_or_default()).join(".cache")
        });
    let dir = base.join("fieldgraph/worker-blobs");
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}
