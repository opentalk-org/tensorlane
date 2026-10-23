//! The cluster client behind `fg.project(name, cluster="fg://host:port")`: the same
//! methods as the in-process `Runtime`, each one an FGP request to the coordinator. It
//! never holds table data; query results stream through.

use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use fg_core::Error;
use fg_jobs::{batch_bytes, bytes_batch};
use fg_protocol::{Frame, Message, Resources};
use fg_transport::tls::client_config;
use fg_transport::{Address, Peer, Replies, dial};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::{Value, json};

use crate::arrow_ffi::{batch_from_py, to_reader};
use crate::runtime::new_tokio;
use crate::to_py;

#[pyclass(module = "fieldgraph._native")]
pub struct Client {
    rt: Arc<tokio::runtime::Runtime>,
    peer: Arc<Peer>,
    cache: PathBuf,
}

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
        let peer = self.peer.clone();
        let method = method.to_string();
        py.detach(|| {
            self.rt.block_on(async move {
                let f = peer.call_frame(&method, args, body).await?;
                match f.message {
                    Message::Reply { value, .. } => Ok((value, f.body)),
                    other => Err(Error::Protocol(format!("unexpected {}", other.name()))),
                }
            })
        })
        .map_err(to_py)
    }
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
        let hello = Message::Hello {
            process: std::process::id().to_string(),
            role: "client".into(),
            project,
            worker: None,
            ops: vec![],
            language: "python".into(),
            resources: Resources::default(),
            transports: vec![],
            host: fg_transport::tls::hostname().unwrap_or_default(),
            labels: vec![],
            listen: None,
            token,
            code: Default::default(),
        };
        let peer = py
            .detach(|| {
                rt.block_on(async {
                    let tls = client_config(&ca_pem, None)?;
                    let (conn, h) = dial(&Address::parse(&address)?, hello, Some(tls)).await?;
                    Ok::<_, Error>(Peer::start(conn, h).0)
                })
            })
            .map_err(to_py)?;
        Ok(Client {
            rt,
            peer,
            cache: PathBuf::from(cache_dir),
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

    fn declare(&self, py: Python<'_>, table: String) -> PyResult<()> {
        self.call(py, "declare", json!({"table": table}))?;
        Ok(())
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
        let b = batch_from_py(py, rows)?;
        let (v, _) = self.call_body(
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
            .call_body(py, "append", json!({"table": table}), Some(b))?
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
            .call_body(py, "update", json!({"table": table}), Some(b))?
            .0)
    }

    fn delete(&self, py: Python<'_>, table: String, row_id: String) -> PyResult<Option<u64>> {
        de(self.call(py, "delete", json!({"table": table, "row_id": row_id}))?)
    }

    fn submit(&self, py: Python<'_>, request: String) -> PyResult<String> {
        let req: Value = serde_json::from_str(&request)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        de(self.call(py, "submit", json!({"request": req}))?)
    }

    fn status(&self, py: Python<'_>, job_id: String) -> PyResult<(String, Option<String>)> {
        de(self.call(py, "status", json!({"job": job_id}))?)
    }

    #[pyo3(signature = (job_id, timeout=None))]
    fn wait(&self, py: Python<'_>, job_id: String, timeout: Option<f64>) -> PyResult<String> {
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

    fn progress(&self, py: Python<'_>, job_id: String) -> PyResult<String> {
        de(self.call(py, "progress", json!({"job": job_id}))?)
    }

    /// A streaming `pyarrow.RecordBatchReader` over the query result.
    #[pyo3(signature = (query, params=None))]
    fn sql(&self, py: Python<'_>, query: String, params: Option<String>) -> PyResult<Py<PyAny>> {
        let peer = self.peer.clone();
        let (replies, schema) = py
            .detach(|| {
                self.rt.block_on(async move {
                    let msg = Message::Request {
                        seq: peer.seq(),
                        method: "sql".into(),
                        args: json!({"query": query, "params": params}),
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
        let bytes = std::fs::read(&path).map_err(|e| to_py(Error::Io(e)))?;
        let hash = blake3::hash(&bytes).to_hex().to_string();
        let have: bool = de(self.call(py, "has_blob", json!({"hash": hash}))?)?;
        if have {
            return Ok(hash);
        }
        de(self
            .call_body(py, "put_blob_bytes", json!({}), Some(bytes_batch(&bytes)))?
            .0)
    }

    /// Upload bytes as a blob; returns its hash.
    fn put_blob_bytes(&self, py: Python<'_>, data: &[u8]) -> PyResult<String> {
        let hash = blake3::hash(data).to_hex().to_string();
        let have: bool = de(self.call(py, "has_blob", json!({"hash": hash}))?)?;
        if have {
            return Ok(hash);
        }
        de(self
            .call_body(py, "put_blob_bytes", json!({}), Some(bytes_batch(data)))?
            .0)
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
            let peer = self.peer.clone();
            let frame = py
                .detach(|| {
                    self.rt.block_on(peer.request(Frame::new(Message::Fetch {
                        seq: peer.seq(),
                        hash: hash.clone(),
                        offset: 0,
                        len: None,
                    })))
                })
                .map_err(to_py)?;
            let bytes = batch_bytes(frame.body.as_ref()).map_err(to_py)?;
            std::fs::create_dir_all(dest.parent().unwrap()).map_err(|e| to_py(Error::Io(e)))?;
            let tmp = dest.with_extension(format!("tmp{}", std::process::id()));
            std::fs::write(&tmp, &bytes).map_err(|e| to_py(Error::Io(e)))?;
            std::fs::rename(&tmp, &dest).map_err(|e| to_py(Error::Io(e)))?;
        }
        Ok(dest.display().to_string())
    }

    fn call_result<'py>(
        &self,
        py: Python<'py>,
        key_base: String,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let (v, body) = self.call_body(py, "call_result", json!({"key_base": key_base}), None)?;
        if v.is_null() {
            return Ok(None);
        }
        let bytes = batch_bytes(body.as_ref()).map_err(to_py)?;
        Ok(Some(PyBytes::new(py, &bytes)))
    }

    fn table_version(&self, py: Python<'_>, table: String) -> PyResult<Option<u64>> {
        de(self.call(py, "table_version", json!({"table": table}))?)
    }

    fn secret(&self, py: Python<'_>, name: String) -> PyResult<Option<String>> {
        de(self.call(py, "secret", json!({"name": name}))?)
    }

    fn set_secret(&self, py: Python<'_>, name: String, value: String) -> PyResult<()> {
        self.call(py, "set_secret", json!({"name": name, "value": value}))?;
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

/// Query batches as they arrive from the coordinator.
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
