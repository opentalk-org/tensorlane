//! A worker's connection to its node: shm or Unix socket, TCP with mutual TLS for a worker
//! started by hand (blobs and values then land in a local cache), in-process in test mode.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use fg_core::{BLOB_CHUNK, Error, Key};
use fg_protocol::transport::{
    Address, Conn, Lane, Peer, TransportKind, Upload, UploadChunk, UploadFile, dial,
};
use fg_protocol::{CONTROL_FLOOR, Frame, Message, Pipe, PipeOpts, Resources, Retry, Window};
use futures::future::BoxFuture;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::value::RawValue;
use tokio::sync::mpsc;

use crate::arrow_ffi::{batch_from_py, batch_to_reader};
use crate::{guarded, to_py};

const CANCELLED_EXIT: i32 = 3;

#[pyclass(module = "fieldgraph._native")]
pub struct WorkerLink {
    rt: Arc<tokio::runtime::Runtime>,
    peer: Arc<Peer>,
    frames: Mutex<mpsc::Receiver<Frame>>,
    running: Arc<Mutex<Option<String>>>,
}

impl WorkerLink {
    /// A worker process exits on a whole-job `Cancel` of its running job; in process it is queued.
    pub(crate) fn start(
        rt: Arc<tokio::runtime::Runtime>,
        conn: Conn,
        hello: Message,
        in_process: bool,
    ) -> WorkerLink {
        let _in = rt.enter();
        let (peer, mut incoming) = Peer::start(vec![conn], hello);
        let (tx, rx) = mpsc::channel(64);
        let running: Arc<Mutex<Option<String>>> = Arc::default();
        let job = running.clone();
        let peer_close = peer.clone();
        rt.spawn(async move {
            loop {
                let f = tokio::select! {
                    biased;
                    f = incoming.recv() => f,
                    _ = peer_close.wait_closed() => incoming.try_recv().ok(),
                };
                let Some(f) = f else { break };
                if let Message::Cancel {
                    job, calls: None, ..
                } = &f.message
                    && !in_process
                    && running.lock().unwrap_or_else(|p| p.into_inner()).as_deref()
                        == Some(job.as_str())
                {
                    std::process::exit(CANCELLED_EXIT);
                }
                if tx.send(f).await.is_err() {
                    break;
                }
            }
        });
        drop(_in);
        WorkerLink {
            rt,
            peer,
            frames: Mutex::new(rx),
            running: job,
        }
    }
}

#[pymethods]
impl WorkerLink {
    /// `address`: a Unix socket path, or `fg://host:port` with `identity` JSON {cert, key, ca}.
    #[new]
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
                let v: serde_json::Value =
                    serde_json::from_str(&id).map_err(|e| to_py(Error::protocol(e)))?;
                let id = fg_protocol::transport::identity_from(&v).map_err(to_py)?;
                let tls = fg_protocol::transport::tls::client_config(
                    v["ca"].as_str().unwrap_or_default(),
                    Some(&id),
                )
                .map_err(to_py)?;
                (Address::parse(&address).map_err(to_py)?, Some(tls))
            }
        };
        // A single worker process only drives one control/data link to its local node; keep its
        // Tokio pool tiny so containers with many workers never exhaust `pids.max`.
        let rt = crate::runtime::new_tokio_threads(2)?;
        let mut hello = fg_protocol::transport::client_hello("worker", &project, token, "python");
        if let Message::Hello {
            worker: w,
            ops: o,
            resources: r,
            host: h,
            ..
        } = &mut hello
        {
            (*w, *o, *r, *h) = (Some(worker), ops, resources, host);
        }
        let (conn, h) = guarded(py, &rt, dial(&address, hello, tls))?;
        Ok(Self::start(rt, conn, h, false))
    }

    #[getter]
    fn transport(&self) -> String {
        self.peer.kind.as_str().to_string()
    }

    /// `(header JSON bytes, body reader | None)`, None at close.
    fn recv(&self, py: Python<'_>) -> PyResult<Option<(Py<PyBytes>, Option<Py<PyAny>>)>> {
        let frame = py.detach(|| {
            self.rt
                .block_on(self.frames.lock().unwrap_or_else(|p| p.into_inner()).recv())
        });
        let Some(f) = frame else { return Ok(None) };
        // plan gap: `Peer` hands out decoded `Frame`s (no `recv_raw`); the header is serialised again.
        let header = serde_json::to_vec(&f.message).map_err(|e| to_py(Error::protocol(e)))?;
        let body = f.body.map(|b| batch_to_reader(py, b)).transpose()?;
        Ok(Some((PyBytes::new(py, &header).unbind(), body)))
    }

    /// `shared`: (address, length, shm file, offset) another process can map; buffers in it go as references.
    #[pyo3(signature = (header, body=None, shared=Vec::new()))]
    fn send(
        &self,
        py: Python<'_>,
        header: String,
        body: Option<&Bound<'_, PyAny>>,
        shared: Vec<(usize, usize, String, u64)>,
    ) -> PyResult<()> {
        // plan gap: `Peer` has no raw-header send; the header is parsed into `Message`.
        let message: Message =
            serde_json::from_str(&header).map_err(|e| to_py(Error::protocol(e)))?;
        let body = body.map(|b| batch_from_py(py, b)).transpose()?;
        let _known: Vec<_> = shared
            .iter()
            .map(|(at, len, file, off)| {
                fg_protocol::transport::shareable::register(*at, *len, file, *off)
            })
            .collect();
        guarded(
            py,
            &self.rt,
            self.peer.send(Frame { message, body }, Lane::Path, None),
        )
    }

    #[staticmethod]
    fn body_bytes() -> (u64, u64) {
        fg_protocol::transport::body_bytes()
    }

    /// `put_blob`, `secret`, `value`; the reply value as JSON.
    fn request(&self, py: Python<'_>, method: String, args: String) -> PyResult<String> {
        let args = RawValue::from_string(args).map_err(|e| to_py(Error::protocol(e)))?;
        let (peer, remote) = (&self.peer, self.peer.kind == TransportKind::Tcp);
        guarded(py, &self.rt, async move {
            if remote && method == "put_blob" {
                let path: PathBuf = fg_protocol::parse_args::<serde_json::Value>(&args)?["path"]
                    .as_str()
                    .unwrap_or_default()
                    .into();
                let hash = hash_file(path.clone()).await?;
                send_files(peer.clone(), [(hash, path)].into()).await?;
                return serde_json::to_string(&hash.to_hex()).map_err(Error::protocol);
            }
            let f = peer.call_frame(&method, &args, None).await?;
            let Message::Reply { value, .. } = f.message else {
                return Err(Error::Protocol(format!(
                    "{method}: got {}",
                    f.message.name()
                )));
            };
            match f.body {
                Some(b) if remote => {
                    // plan gap: the value's bytes are taken as row 0 of a control body.
                    let body = fg_protocol::Body::from_batch(b)?;
                    let bytes = body.get(fg_protocol::BodyIdx(0))?;
                    serde_json::to_string(&cache_file(&Key::of(bytes).to_hex(), bytes)?)
                        .map_err(Error::protocol)
                }
                _ => Ok(value.get().to_string()),
            }
        })
    }

    fn fetch(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let key = Key::from_hex(&hash)
            .ok_or_else(|| to_py(Error::NotFound(format!("not a blob hash: {hash:?}"))))?;
        let peer = &self.peer;
        guarded(py, &self.rt, async move {
            if peer.kind == TransportKind::Tcp {
                return Ok(
                    fg_protocol::transport::fetch_to(peer.clone(), &key, &worker_cache()?)
                        .await?
                        .display()
                        .to_string(),
                );
            }
            let msg = Message::Fetch {
                seq: peer.seq(),
                hash: key,
                offset: 0,
                len: None,
                loc: None,
            };
            match peer.request(Frame::new(msg)).await?.message {
                Message::Blob { path: Some(p), .. } => Ok(p),
                other => Err(Error::Protocol(format!(
                    "Fetch of {hash}: got {}",
                    other.name()
                ))),
            }
        })
    }

    #[pyo3(signature = (call, param, pass_, offset))]
    fn read(
        &self,
        py: Python<'_>,
        call: u64,
        param: String,
        pass_: u64,
        offset: u64,
    ) -> PyResult<Option<Py<PyAny>>> {
        let msg = Message::Read {
            seq: self.peer.seq(),
            call,
            param,
            pass: pass_,
            from: offset,
            max_rows: 0,
        };
        let f = guarded(py, &self.rt, self.peer.request(Frame::new(msg)))?;
        match f.message {
            Message::Rows { end: true, .. } => Ok(None),
            Message::Rows { .. } => f.body.map(|b| batch_to_reader(py, b)).transpose(),
            other => Err(to_py(Error::Protocol(format!(
                "Read: got {}",
                other.name()
            )))),
        }
    }

    #[pyo3(signature = (job=None))]
    fn running(&self, job: Option<String>) {
        *self.running.lock().unwrap_or_else(|p| p.into_inner()) = job;
    }
}

pub(crate) async fn hash_file(path: PathBuf) -> fg_core::Result<Key> {
    let hash = move || -> fg_core::Result<Key> {
        Ok(Key(*blake3::Hasher::new()
            .update_mmap(&path)?
            .finalize()
            .as_bytes()))
    };
    tokio::task::spawn_blocking(hash)
        .await
        .map_err(Error::worker)?
}

fn upload_pipe(peer: Arc<Peer>) -> Pipe<Upload> {
    let up = Arc::new(Upload::new(peer));
    let connect = Arc::new(
        move || -> BoxFuture<'static, fg_core::Result<Arc<Upload>>> {
            let up = up.clone();
            Box::pin(async move { Ok(up) })
        },
    );
    let window = Window::Bytes {
        floor: CONTROL_FLOOR,
        cap: u64::MAX,
    };
    Pipe::new(
        connect,
        PipeOpts {
            window,
            retry: Retry::ONCE,
            start: None,
            stripe: false,
            link: "Upload",
        },
    )
}

/// One `Upload` stream (client.rs edits and blobs, a TCP worker's blobs): chunks ≤ BLOB_CHUNK, the file list on the first.
pub(crate) async fn upload(
    peer: Arc<Peer>,
    id: u64,
    bytes: bytes::Bytes,
    files: Vec<UploadFile>,
) -> fg_core::Result<()> {
    let pipe = upload_pipe(peer);
    let mut files = Some(files);
    for offset in (0..bytes.len().max(1)).step_by(BLOB_CHUNK) {
        let end = (offset + BLOB_CHUNK).min(bytes.len());
        let (part, files) = (bytes.slice(offset..end), files.take().unwrap_or_default());
        pipe.push(UploadChunk {
            upload: id,
            offset: offset as u64,
            bytes: part,
            end: end == bytes.len(),
            files,
        })
        .await?;
        while let Some(r) = pipe.try_next() {
            r?;
        }
    }
    pipe.drain().await.map(|_| ())
}

/// Streams files in bounded `BLOB_CHUNK` (8 MiB) chunks so large uploads never materialize in RAM.
pub(crate) async fn send_files(
    peer: Arc<Peer>,
    files: std::collections::BTreeMap<Key, PathBuf>,
) -> fg_core::Result<()> {
    use tokio::io::AsyncReadExt;

    let mut list = Vec::with_capacity(files.len());
    let mut entries = Vec::with_capacity(files.len());
    let mut total: u64 = 0;
    for (hash, path) in files {
        let len = tokio::fs::metadata(&path).await?.len();
        total = total
            .checked_add(len)
            .ok_or_else(|| Error::Protocol("upload size overflow".into()))?;
        list.push(UploadFile {
            hash: Some(hash),
            len,
        });
        entries.push((path, len));
    }

    let id = crate::random_u64();
    let pipe = upload_pipe(peer);
    let mut first_files = Some(list);
    let mut offset: u64 = 0;
    let mut remaining: u64 = total;
    let mut buf = Vec::with_capacity(BLOB_CHUNK.min(remaining as usize));

    for (path, mut file_left) in entries {
        if file_left == 0 {
            continue;
        }
        let mut f = tokio::fs::File::open(&path).await?;
        while file_left > 0 {
            let space = BLOB_CHUNK - buf.len();
            let want = (file_left as usize).min(space);
            let prev = buf.len();
            buf.resize(prev + want, 0);
            let n = f.read(&mut buf[prev..]).await?;
            buf.truncate(prev + n);
            if n == 0 {
                return Err(Error::Protocol(format!(
                    "file {} shrank while uploading",
                    path.display()
                )));
            }
            file_left -= n as u64;
            if buf.len() == BLOB_CHUNK {
                let chunk_len = buf.len() as u64;
                remaining -= chunk_len;
                let end = remaining == 0;
                let next_cap = if end {
                    0
                } else {
                    BLOB_CHUNK.min(remaining as usize)
                };
                let chunk = bytes::Bytes::from(std::mem::replace(
                    &mut buf,
                    Vec::with_capacity(next_cap),
                ));
                pipe.push(UploadChunk {
                    upload: id,
                    offset,
                    bytes: chunk,
                    end,
                    files: first_files.take().unwrap_or_default(),
                })
                .await?;
                while let Some(r) = pipe.try_next() {
                    r?;
                }
                offset += chunk_len;
            }
        }
    }

    if !buf.is_empty() || first_files.is_some() {
        pipe.push(UploadChunk {
            upload: id,
            offset,
            bytes: bytes::Bytes::from(buf),
            end: true,
            files: first_files.take().unwrap_or_default(),
        })
        .await?;
    }
    pipe.drain().await.map(|_| ())
}

/// A file already in the cache is kept.
fn cache_file(name: &str, bytes: &[u8]) -> fg_core::Result<String> {
    let path = worker_cache()?.join(name);
    if !path.exists() {
        let tmp = path.with_file_name(format!(
            ".{name}.{}.{}",
            std::process::id(),
            crate::random_u64()
        ));
        if let Err(e) = std::fs::write(&tmp, bytes).and_then(|()| std::fs::rename(&tmp, &path)) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.into());
        }
    }
    Ok(path.display().to_string())
}

fn worker_cache() -> fg_core::Result<PathBuf> {
    let home = || std::path::Path::new(&std::env::var("HOME").unwrap_or_default()).join(".cache");
    let dir = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(home)
        .join("fieldgraph/worker-blobs");
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}
