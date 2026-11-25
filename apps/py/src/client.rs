//! The cluster client behind `fg.project(name, cluster="fg://host:port")`: the same
//! methods as the in-process `Runtime`, each one an FGP request. Control goes to the
//! coordinator; queries, uploads and blob downloads go to the node runtime it picks
//! (`data_node`), so table and blob bytes never pass through the coordinator. It never holds
//! table data; query results stream through.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use fg_core::Error;
use fg_node::execution::{Reply, reply_from_wire};
use fg_protocol::transport::tls::client_config;
use fg_protocol::transport::{Address, Peer, Replies, dial};
use fg_protocol::{Frame, Message, Resources};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::{Value, json};

use crate::actor::{ActorLink, Route, Sent};
use crate::arrow_ffi::{batch_from_py, to_reader};
use crate::runtime::new_tokio;
use crate::to_py;

#[pyclass(module = "fieldgraph._native")]
pub struct Client {
    rt: Arc<tokio::runtime::Runtime>,
    /// The coordinator connection, dialed again when it drops (a coordinator restart).
    peer: Mutex<Arc<Peer>>,
    hello: Message,
    /// Where the coordinator listens: a client that cannot reach a node relays through it.
    address: Address,
    cache: PathBuf,
    project: String,
    ca_pem: String,
    /// The data connection to a node runtime, opened on first use and again when it drops.
    data: Mutex<Option<Arc<Peer>>>,
    /// Blobs were uploaded since the data node last made them durable (`settle`).
    unsettled: AtomicBool,
    /// Blobs a run names but that were not uploaded (`defer_blob`): `submit` sends their
    /// hashes and uploads only those the coordinator reports missing.
    deferred: Mutex<std::collections::HashMap<String, Vec<u8>>>,
    /// Blobs a submit of this client carried: the coordinator holds them.
    sent: Mutex<std::collections::HashSet<String>>,
    /// Jobs that ended when they were submitted (every cell a hit), with their status:
    /// waiting for one asks nothing.
    ended: Mutex<std::collections::HashMap<String, String>>,
}

/// Coordinator calls that do the same when sent twice: a call whose connection dropped
/// is sent again on the next one.
const REPEATABLE: [&str; 4] = ["wait", "progress", "cancel", "pin"];

/// How long a client dials a coordinator that went away (`fg update` restarts it).
const REDIAL: Duration = Duration::from_secs(60);

impl Client {
    fn call(&self, py: Python<'_>, method: &str, args: Value) -> PyResult<Value> {
        self.call_body(py, method, args, None).map(|(v, _)| v)
    }

    fn call_body(
        &self,
        py: Python<'_>,
        method: &str,
        args: Value,
        body: Option<RecordBatch>,
    ) -> PyResult<(Value, Option<RecordBatch>)> {
        let peer = self.peer(py)?;
        match call_on(
            py,
            &self.rt,
            peer.clone(),
            method,
            args.clone(),
            body.clone(),
        ) {
            Err(_) if peer.is_closed() && REPEATABLE.contains(&method) => {
                call_on(py, &self.rt, self.peer(py)?, method, args, body)
            }
            r => r,
        }
    }

    /// The coordinator connection; dialed again, for up to `REDIAL`, when it dropped.
    fn peer(&self, py: Python<'_>) -> PyResult<Arc<Peer>> {
        let mut peer = self.peer.lock().unwrap();
        if !peer.is_closed() {
            return Ok(peer.clone());
        }
        let p = py
            .detach(|| {
                self.rt
                    .block_on(connect(&self.address, &self.ca_pem, &self.hello, REDIAL))
            })
            .map_err(to_py)?;
        *peer = p.clone();
        Ok(p)
    }

    fn data(&self, py: Python<'_>) -> PyResult<Arc<Peer>> {
        let mut data = self.data.lock().unwrap();
        if let Some(p) = data.as_ref().filter(|p| !p.is_closed()) {
            return Ok(p.clone());
        }
        let coord = self.peer(py)?;
        let p = py
            .detach(|| {
                self.rt.block_on(fg_protocol::transport::data_peer(
                    &coord,
                    &self.address,
                    &self.ca_pem,
                    &self.project,
                ))
            })
            .map_err(to_py)?;
        *data = Some(p.clone());
        Ok(p)
    }

    fn data_call(
        &self,
        py: Python<'_>,
        method: &str,
        args: Value,
        body: Option<RecordBatch>,
    ) -> PyResult<(Value, Option<RecordBatch>)> {
        call_on(py, &self.rt, self.data(py)?, method, args, body)
    }

    /// Make this client's uploads durable before a job names them.
    fn settle(&self, py: Python<'_>) -> PyResult<()> {
        if self.unsettled.swap(false, Ordering::SeqCst)
            && let Err(e) = self.data_call(py, "settle", json!({}), None)
        {
            self.unsettled.store(true, Ordering::SeqCst);
            return Err(e);
        }
        Ok(())
    }

    /// A blob's bytes from the data node, piece by piece into `out`.
    fn fetch(
        &self,
        py: Python<'_>,
        hash: &str,
        out: &mut (impl std::io::Write + Send),
    ) -> PyResult<()> {
        let peer = self.data(py)?;
        py.detach(|| {
            self.rt.block_on(async {
                let chunks = fg_protocol::transport::fetch_chunks(peer, hash.to_string());
                futures::pin_mut!(chunks);
                while let Some(chunk) = chunks.try_next().await? {
                    out.write_all(&chunk)?;
                }
                Ok(())
            })
        })
        .map_err(to_py)
    }

    /// Upload a blob read from `from` unless the store has `hash`; returns its hash.
    fn upload(
        &self,
        py: Python<'_>,
        hash: String,
        from: impl tokio::io::AsyncRead + Unpin + Send,
    ) -> PyResult<String> {
        let have: bool = de(self
            .data_call(py, "has_blob", json!({"hash": hash}), None)?
            .0)?;
        if have {
            return Ok(hash);
        }
        self.unsettled.store(true, Ordering::SeqCst);
        let peer = self.data(py)?;
        let stored = py
            .detach(|| {
                self.rt
                    .block_on(fg_protocol::transport::upload(&peer, from))
            })
            .map_err(to_py)?;
        if stored != hash {
            return Err(to_py(Error::Storage(format!(
                "the upload hashed to {stored}, not {hash}: the file changed while it was sent"
            ))));
        }
        Ok(stored)
    }
}

/// Bytes of new blobs a run carries in its submit (`RunRequest::blobs`).
const SENT_BLOBS: usize = 1 << 20;

fn call_on(
    py: Python<'_>,
    rt: &tokio::runtime::Runtime,
    peer: Arc<Peer>,
    method: &str,
    args: Value,
    body: Option<RecordBatch>,
) -> PyResult<(Value, Option<RecordBatch>)> {
    let method = method.to_string();
    py.detach(|| {
        rt.block_on(async move {
            let f = peer.call_frame(&method, args, body).await?;
            match f.message {
                Message::Reply { value, .. } => Ok((value, f.body)),
                other => Err(Error::Protocol(format!("unexpected {}", other.name()))),
            }
        })
    })
    .map_err(to_py)
}

/// Dial the coordinator, again until `patience` passes while it refuses.
async fn connect(
    address: &Address,
    ca_pem: &str,
    hello: &Message,
    patience: Duration,
) -> Result<Arc<Peer>, Error> {
    let until = std::time::Instant::now() + patience;
    loop {
        let tls = client_config(ca_pem, None)?;
        match dial(address, hello.clone(), Some(tls)).await {
            Ok((conn, h)) => return Ok(Peer::start(conn, h).0),
            Err(_) if std::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            Err(e) => return Err(e),
        }
    }
}

/// Whether a query reads only catalog-backed system tables, which the coordinator answers
/// (with no node runtime connected too); other queries go to the data node.
fn catalog_only(query: &str, params: Option<&str>) -> bool {
    fg_store::sql::Params::from_json(params)
        .and_then(|p| fg_store::sql::bind(query, &p))
        .and_then(|q| fg_store::sql::table_data(&q))
        .is_ok_and(|d| d.is_empty())
}

fn de<T: serde::de::DeserializeOwned>(v: Value) -> PyResult<T> {
    serde_json::from_value(v).map_err(|e| to_py(Error::protocol(e)))
}

#[pymethods]
impl Client {
    /// Connect to the coordinator at `address` as a client of `project`.
    #[new]
    #[pyo3(signature = (project, address, ca_pem, token, cache_dir))]
    fn new(
        py: Python<'_>,
        project: String,
        address: String,
        ca_pem: String,
        token: Option<String>,
        cache_dir: String,
    ) -> PyResult<Client> {
        let rt = new_tokio()?;
        let address = Address::parse(&address).map_err(to_py)?;
        let hello = Message::Hello {
            process: std::process::id().to_string(),
            role: "client".into(),
            project: project.clone(),
            worker: None,
            ops: vec![],
            language: "python".into(),
            resources: Resources::default(),
            transports: vec![],
            host: fg_protocol::transport::tls::hostname().unwrap_or_default(),
            labels: vec![],
            listen: None,
            token,
            code: Default::default(),
        };
        let peer = py
            .detach(|| rt.block_on(connect(&address, &ca_pem, &hello, Duration::ZERO)))
            .map_err(to_py)?;
        Ok(Client {
            rt,
            peer: Mutex::new(peer),
            hello,
            address,
            cache: PathBuf::from(cache_dir),
            project,
            ca_pem,
            data: Mutex::default(),
            unsettled: AtomicBool::new(false),
            deferred: Mutex::default(),
            sent: Mutex::default(),
            ended: Mutex::default(),
        })
    }

    #[getter]
    fn store_uri(&self, py: Python<'_>) -> PyResult<String> {
        de(self.call(py, "store_uri", json!({}))?)
    }

    /// Use the client-owned store `store` for this project (`fg store set`).
    fn use_store(&self, py: Python<'_>, store: String) -> PyResult<()> {
        self.call(py, "use_store", json!({"store": store}))?;
        Ok(())
    }

    #[pyo3(signature = (table, location=None, disk_cache=None))]
    fn declare(
        &self,
        py: Python<'_>,
        table: String,
        location: Option<String>,
        disk_cache: Option<bool>,
    ) -> PyResult<(Option<String>, bool)> {
        de(self.call(
            py,
            "declare",
            json!({"table": table, "location": location, "disk_cache": disk_cache}),
        )?)
    }

    fn set_index(&self, py: Python<'_>, table: String, columns: Vec<String>) -> PyResult<()> {
        self.call(py, "set_index", json!({"table": table, "columns": columns}))?;
        Ok(())
    }

    /// The store root a definition names, as the coordinator stores it (`None`: the
    /// project's store); the coordinator creates it if needed and must see and write it.
    fn open_store(&self, py: Python<'_>, uri: String) -> PyResult<Option<String>> {
        de(self.call(py, "open_store", json!({"uri": uri}))?)
    }

    fn define_view(
        &self,
        py: Python<'_>,
        name: String,
        sql: String,
        params: String,
    ) -> PyResult<()> {
        self.call(
            py,
            "define_view",
            json!({"name": name, "sql": sql, "params": params}),
        )?;
        Ok(())
    }

    fn sync_literal(
        &self,
        py: Python<'_>,
        table: String,
        rows: &Bound<'_, PyAny>,
        content_hash: String,
    ) -> PyResult<Option<u64>> {
        // The data node makes the files the rows name durable, in the table's store.
        let b = batch_from_py(py, rows)?;
        let (v, _) = self.data_call(
            py,
            "sync_literal",
            json!({"table": table, "hash": content_hash}),
            Some(b),
        )?;
        de(v)
    }

    fn append(
        &self,
        py: Python<'_>,
        table: String,
        rows: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let b = batch_from_py(py, rows)?;
        de(self
            .data_call(py, "append", json!({"table": table}), Some(b))?
            .0)
    }

    fn update(
        &self,
        py: Python<'_>,
        table: String,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let b = batch_from_py(py, values)?;
        de(self
            .data_call(py, "update", json!({"table": table}), Some(b))?
            .0)
    }

    fn delete(&self, py: Python<'_>, table: String, row_id: String) -> PyResult<Option<u64>> {
        de(self
            .data_call(
                py,
                "delete",
                json!({"table": table, "row_id": row_id}),
                None,
            )?
            .0)
    }

    fn submit(&self, py: Python<'_>, request: String) -> PyResult<String> {
        let req: Value = serde_json::from_str(&request)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        self.settle(py)?;
        // Small new blobs go with the run, once per client; the coordinator checks it holds
        // the others, and the client uploads those it lacks.
        let mut req = req;
        let deferred = self.deferred.lock().unwrap().clone();
        let sent = self.sent.lock().unwrap().clone();
        let new: Vec<(&String, &Vec<u8>)> = deferred
            .iter()
            .filter(|(h, _)| !sent.contains(*h))
            .collect();
        let inline = new.iter().map(|(_, b)| b.len()).sum::<usize>() <= SENT_BLOBS;
        let mut blobs: Vec<String> = Vec::new();
        let mut carried: Vec<String> = Vec::new();
        if inline {
            req["blobs"] = new
                .iter()
                .map(|(h, b)| ((*h).clone(), json!(fg_protocol::encode_file(b))))
                .collect::<serde_json::Map<_, _>>()
                .into();
            carried = new.iter().map(|(h, _)| (*h).clone()).collect();
            blobs.extend(deferred.keys().filter(|h| sent.contains(*h)).cloned());
        } else {
            blobs = deferred.keys().cloned().collect();
        }
        let args = json!({"request": req, "blobs": blobs});
        let mut reply = self.call(py, "submit", args.clone())?;
        if let Some(missing) = reply.get("missing").cloned() {
            let missing: Vec<String> = de(missing)?;
            for hash in missing {
                let data = self.deferred.lock().unwrap().get(&hash).cloned();
                let data = data.ok_or_else(|| {
                    to_py(Error::NotFound(format!("blob {hash} is not in the store")))
                })?;
                self.upload(py, hash, &data[..])?;
            }
            self.settle(py)?;
            reply = self.call(py, "submit", args)?;
        }
        self.deferred.lock().unwrap().clear();
        self.sent.lock().unwrap().extend(carried);
        if let (Some(id), Some(status)) = (reply["id"].as_str(), reply["ended"].as_str()) {
            let id = id.to_string();
            self.ended
                .lock()
                .unwrap()
                .insert(id.clone(), status.to_string());
            return Ok(id);
        }
        de(reply)
    }

    /// The hash of bytes a run names; they are uploaded only if the store lacks them when
    /// the run is submitted.
    fn defer_blob(&self, data: &[u8]) -> String {
        let hash = blake3::hash(data).to_hex().to_string();
        self.deferred
            .lock()
            .unwrap()
            .insert(hash.clone(), data.to_vec());
        hash
    }

    fn status(&self, py: Python<'_>, job_id: String) -> PyResult<(String, Option<String>)> {
        de(self.call(py, "status", json!({"job": job_id}))?)
    }

    #[pyo3(signature = (job_id, timeout=None))]
    fn wait(&self, py: Python<'_>, job_id: String, timeout: Option<f64>) -> PyResult<String> {
        if let Some(status) = self.ended.lock().unwrap().get(&job_id) {
            return Ok(status.clone());
        }
        de(self.call(py, "wait", json!({"job": job_id, "timeout": timeout}))?)
    }

    fn cancel(&self, py: Python<'_>, job_id: String) -> PyResult<()> {
        self.call(py, "cancel", json!({"job": job_id}))?;
        Ok(())
    }

    fn pin(&self, py: Python<'_>, job_id: String) -> PyResult<()> {
        self.call(py, "pin", json!({"job": job_id}))?;
        Ok(())
    }

    fn diagram(&self, py: Python<'_>, graph: String) -> PyResult<String> {
        let v = self.call(py, "draw", json!({"graph": graph, "rows": 2}))?;
        Ok(v.to_string())
    }

    fn progress(&self, py: Python<'_>, job_id: String) -> PyResult<String> {
        de(self.call(py, "progress", json!({"job": job_id}))?)
    }

    /// A streaming `pyarrow.RecordBatchReader` over the query result.
    #[pyo3(signature = (query, params=None, recipes=None))]
    fn sql(
        &self,
        py: Python<'_>,
        query: String,
        params: Option<String>,
        recipes: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        if catalog_only(&query, params.as_deref()) {
            let (_, body) =
                self.call_body(py, "sql", json!({"query": query, "params": params}), None)?;
            let batch =
                body.ok_or_else(|| to_py(Error::Protocol("query result without rows".into())))?;
            let schema = batch.schema();
            let reader = arrow::array::RecordBatchIterator::new([Ok(batch)], schema);
            return to_reader(py, Box::new(reader));
        }
        let peer = self.data(py)?;
        let (replies, schema) = py
            .detach(|| {
                self.rt.block_on(async move {
                    let msg = Message::Request {
                        seq: peer.seq(),
                        method: "sql".into(),
                        args: json!({"query": query, "params": params, "recipes": recipes}),
                    };
                    let mut replies = peer.request_stream(Frame::new(msg)).await?;
                    let first = replies.next().await?;
                    let schema = first
                        .body
                        .map(|b| b.schema())
                        .ok_or_else(|| Error::Protocol("query result without a schema".into()))?;
                    Ok::<_, Error>((replies, schema))
                })
            })
            .map_err(to_py)?;
        let reader = RemoteReader {
            schema,
            replies: Some(replies),
            rt: self.rt.clone(),
        };
        to_reader(py, Box::new(reader))
    }

    /// Upload a file as a blob (skipped when the store has it); returns its hash.
    fn put_blob(&self, py: Python<'_>, path: String) -> PyResult<String> {
        let io = |e: std::io::Error| to_py(Error::Io(e));
        let hash = blake3::Hasher::new()
            .update_mmap(&path)
            .map_err(io)?
            .finalize()
            .to_hex()
            .to_string();
        let file = py
            .detach(|| self.rt.block_on(tokio::fs::File::open(&path)))
            .map_err(io)?;
        self.upload(py, hash, file)
    }

    /// Upload bytes as a blob; returns its hash.
    fn put_blob_bytes(&self, py: Python<'_>, data: &[u8]) -> PyResult<String> {
        let hash = blake3::hash(data).to_hex().to_string();
        self.upload(py, hash, data)
    }

    /// `blob_path`: the client's own cache keeps every blob it downloads.
    fn kept_blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        self.blob_path(py, hash)
    }

    /// Download a blob into the local cache (once); returns its path.
    fn blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        if blake3::Hash::from_hex(&hash).is_err() {
            return Err(to_py(Error::NotFound(format!("not a blob hash: {hash:?}"))));
        }
        let dest = self.cache.join("blobs").join(&hash);
        if !dest.exists() {
            let io = |e: std::io::Error| to_py(Error::Io(e));
            std::fs::create_dir_all(dest.parent().unwrap()).map_err(io)?;
            let tmp = dest.with_extension(format!("tmp{}", std::process::id()));
            let mut file = std::io::BufWriter::new(std::fs::File::create(&tmp).map_err(io)?);
            self.fetch(py, &hash, &mut file)?;
            file.into_inner().map_err(|e| io(e.into_error()))?;
            std::fs::rename(&tmp, &dest).map_err(io)?;
        }
        Ok(dest.display().to_string())
    }

    fn call_result<'py>(
        &self,
        py: Python<'py>,
        key_base: String,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let hash: Option<String> =
            de(self.call(py, "call_blob", json!({"key_base": key_base}))?)?;
        match hash {
            Some(h) => {
                let mut bytes = Vec::new();
                self.fetch(py, &h, &mut bytes)?;
                Ok(Some(PyBytes::new(py, &bytes)))
            }
            None => Ok(None),
        }
    }

    fn table_version(&self, py: Python<'_>, table: String) -> PyResult<Option<u64>> {
        de(self.call(py, "table_version", json!({"table": table}))?)
    }

    /// The handle `handle` (of this client, `client`) of actor `name`, whose job is
    /// `request`; it starts the actor at its first call.
    fn actor(
        &self,
        py: Python<'_>,
        name: String,
        request: String,
        handle: String,
        client: String,
    ) -> PyResult<ActorLink> {
        let request: Value =
            serde_json::from_str(&request).map_err(|e| to_py(Error::protocol(e)))?;
        let route = Arc::new(Cluster {
            coord: self.peer(py)?,
            address: self.address.clone(),
            project: self.project.clone(),
            ca_pem: self.ca_pem.clone(),
            rt: self.rt.handle().clone(),
            name,
            request,
            path: tokio::sync::Mutex::new(None),
        });
        Ok(ActorLink::new(self.rt.clone(), route, handle, client))
    }

    /// Make this client's uploads durable: an actor call that names them is sent next.
    fn settle_uploads(&self, py: Python<'_>) -> PyResult<()> {
        let deferred = std::mem::take(&mut *self.deferred.lock().unwrap());
        for (hash, data) in deferred {
            self.upload(py, hash, &data[..])?;
        }
        self.settle(py)
    }

    fn table_kind(&self, py: Python<'_>, table: String) -> PyResult<Option<String>> {
        de(self.call(py, "table_kind", json!({"table": table}))?)
    }

    fn secret(&self, py: Python<'_>, name: String) -> PyResult<Option<String>> {
        de(self.call(py, "secret", json!({"name": name}))?)
    }

    fn set_secret(&self, py: Python<'_>, name: String, value: String) -> PyResult<()> {
        self.call(py, "set_secret", json!({"name": name, "value": value}))?;
        Ok(())
    }

    fn job_graph(&self, py: Python<'_>, job: String) -> PyResult<String> {
        de(self.call(py, "job_graph", json!({"job": job}))?)
    }

    fn job_code(&self, py: Python<'_>, job: String) -> PyResult<Option<String>> {
        de(self.call(py, "job_code", json!({"job": job}))?)
    }

    #[pyo3(signature = (target=None))]
    fn gc(&self, py: Python<'_>, target: Option<String>) -> PyResult<String> {
        let retention = std::env::var("FG_RETENTION").ok();
        let v = self.call(py, "gc", json!({"retention": retention, "target": target}))?;
        Ok(v.to_string())
    }

    fn drop_table(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.call(py, "drop_table", json!({"name": name}))?;
        Ok(())
    }

    fn delete_recipe(&self, py: Python<'_>, table: String, column: String) -> PyResult<()> {
        self.call(
            py,
            "delete_recipe",
            json!({"table": table, "column": column}),
        )?;
        Ok(())
    }

    fn table_uri(&self, py: Python<'_>, table: String) -> PyResult<String> {
        de(self.call(py, "table_uri", json!({"table": table}))?)
    }
}

/// Query batches as they arrive from the data node.
struct RemoteReader {
    schema: SchemaRef,
    replies: Option<Replies>,
    rt: Arc<tokio::runtime::Runtime>,
}

impl Iterator for RemoteReader {
    type Item = Result<RecordBatch, arrow::error::ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        let replies = self.replies.as_mut()?;
        match self.rt.block_on(replies.next()) {
            Ok(f) => match (f.message, f.body) {
                (Message::SqlRows { end: true, .. }, _) => {
                    self.replies = None;
                    None
                }
                (_, Some(b)) => Some(Ok(b)),
                (_, None) => self.next(),
            },
            Err(e) => {
                self.replies = None;
                Some(Err(arrow::error::ArrowError::ExternalError(Box::new(e))))
            }
        }
    }
}

impl RecordBatchReader for RemoteReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// An actor on a cluster: the client calls its node over a data connection
/// (`fg_protocol::transport::node_peer`).
struct Cluster {
    coord: Arc<Peer>,
    address: Address,
    project: String,
    ca_pem: String,
    rt: tokio::runtime::Handle,
    name: String,
    request: Value,
    /// The data connection to the actor's node.
    path: tokio::sync::Mutex<Option<Arc<Peer>>>,
}

impl Cluster {
    async fn peer(&self) -> fg_core::Result<Arc<Peer>> {
        self.path
            .lock()
            .await
            .clone()
            .ok_or_else(|| Error::NotFound(format!("actor {:?} is not open", self.name)))
    }

    async fn request(
        &self,
        method: &str,
        mut args: Value,
        body: Option<RecordBatch>,
    ) -> fg_core::Result<BoxFuture<'static, fg_core::Result<(Value, Option<RecordBatch>)>>> {
        let peer = self.peer().await?;
        args["name"] = json!(self.name);
        let frame = Frame {
            message: Message::Request {
                seq: peer.seq(),
                method: method.into(),
                args,
            },
            body,
        };
        let mut replies = peer.request_stream(frame).await?;
        Ok(Box::pin(async move {
            let f = replies.next().await?;
            match f.message {
                Message::Reply { value, .. } => Ok((value, f.body)),
                other => Err(Error::Protocol(format!("unexpected {}", other.name()))),
            }
        }))
    }
}

impl Route for Cluster {
    fn open(&self) -> BoxFuture<'_, fg_core::Result<()>> {
        Box::pin(async move {
            let peer = fg_protocol::transport::node_peer(
                &self.coord,
                &self.address,
                &self.ca_pem,
                &self.project,
                "actor_open",
                json!({"name": self.name, "request": self.request}),
            )
            .await?;
            *self.path.lock().await = Some(peer);
            Ok(())
        })
    }

    fn call(
        &self,
        c: Sent,
    ) -> BoxFuture<'_, fg_core::Result<BoxFuture<'static, fg_core::Result<Reply>>>> {
        Box::pin(async move {
            let args = json!({
                "handle": c.handle,
                "client": c.client,
                "index": c.index,
                "method": c.method,
                "hash": c.hash.to_hex(),
            });
            let reply = self.request("actor_call", args, Some(c.args()?)).await?;
            Ok(Box::pin(async move {
                let (v, body) = reply.await?;
                reply_from_wire(&v, body)
            }) as BoxFuture<'static, _>)
        })
    }

    fn stop(&self, handle: &str) -> BoxFuture<'_, fg_core::Result<()>> {
        let args = json!({"handle": handle});
        Box::pin(async move {
            match self.request("actor_stop", args, None).await {
                Ok(r) => r.await.map(|_| ()),
                Err(Error::NotFound(_)) => Ok(()),
                Err(e) => Err(e),
            }
        })
    }

    fn flush(&self) -> BoxFuture<'_, fg_core::Result<u64>> {
        Box::pin(async move {
            let (v, _) = self.request("actor_flush", json!({}), None).await?.await?;
            Ok(v.as_u64().unwrap_or(0))
        })
    }

    fn detach(&self, handle: &str) {
        let Ok(guard) = self.path.try_lock() else {
            return;
        };
        let Some(peer) = guard.clone() else { return };
        let msg = Message::Request {
            seq: peer.seq(),
            method: "actor_detach".into(),
            args: json!({"name": self.name, "handle": handle}),
        };
        self.rt.spawn(async move {
            let _ = peer.send_message(msg).await;
        });
    }
}
