//! `Backend` of both modes (spec 8.0): `Runtime` (test mode) and `Client` (cluster).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use bytes::Bytes;
use fg_core::{Error, Key, Result};
use fg_node::execution::Reply;
use fg_protocol::transport::{Address, DataConn, Peer, Replies, dial};
use fg_protocol::{
    Body, BodyIdx, Declared, Frame, Message, Pipe, PipeOpts, PipeSend, Retry, Window,
};
use futures::StreamExt;
use futures::future::BoxFuture;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use serde_json::value::RawValue;
use serde_json::{Value, json};

use crate::actor::ActorCallLink;
use crate::arrow_ffi::{BlockingReader, batch_from_py, to_reader};
use crate::runtime::{Local, new_tokio};
use crate::{guarded, to_object, to_py};

#[pyclass(name = "Backend", module = "fieldgraph._native")]
pub struct Backend {
    rt: Arc<tokio::runtime::Runtime>,
    link: Link,
    cache: PathBuf,
}

enum Link {
    Local(Arc<Local>),
    Cluster(Arc<Cluster>),
}

pub(crate) struct Cluster {
    project: String,
    coord: Arc<parking_lot::Mutex<Arc<Peer>>>,
    control: Pipe<Control>,
    data: DataConn,
    address: Address,
    ca_pem: String,
}

const REPEATABLE: [&str; 4] = ["wait", "progress", "cancel", "pin"];
const REDIAL: Duration = Duration::from_secs(60);
const EDIT_INLINE: usize = 16 << 20;
const HAS_BLOBS_MAX: usize = 65_536;

#[derive(Clone)]
struct ControlReq {
    method: String,
    args: Box<RawValue>,
    body: Option<RecordBatch>,
}

struct Control {
    peer: Arc<Peer>,
}

impl PipeSend for Control {
    type Req = ControlReq;
    type Resp = (Box<RawValue>, Option<RecordBatch>);

    fn bytes(&self, _req: &ControlReq) -> u64 {
        1
    }

    // `retryable` sees no method: a drop after the send stays transient only for REPEATABLE.
    fn send<'a>(&'a self, _key: u64, req: &'a ControlReq) -> BoxFuture<'a, Result<Self::Resp>> {
        Box::pin(async move {
            if self.peer.is_closed() {
                return Err(Error::transient(
                    None,
                    "the coordinator connection is closed",
                ));
            }
            match self
                .peer
                .call_frame(&req.method, &req.args, req.body.clone())
                .await
            {
                Ok(Frame {
                    message: Message::Reply { value, .. },
                    body,
                }) => Ok((value, body)),
                Ok(f) => Err(Error::Protocol(format!(
                    "{}: unexpected {}",
                    req.method,
                    f.message.name()
                ))),
                Err(e) if e.is_transient() && !REPEATABLE.contains(&req.method.as_str()) => {
                    Err(Error::Protocol(format!(
                        "{}: the coordinator connection dropped: {e}",
                        req.method
                    )))
                }
                Err(e) => Err(e),
            }
        })
    }
}

pub(crate) fn one_row(bytes: impl Into<Bytes>) -> Body {
    let mut b = Body::builder();
    b.push(bytes);
    b.finish()
}

use fg_protocol::to_raw as raw;

fn raw_text(s: String) -> PyResult<Box<RawValue>> {
    RawValue::from_string(s).map_err(|e| to_py(Error::Definition(format!("bad JSON: {e}"))))
}

fn key(hash: &str) -> PyResult<Key> {
    Key::from_hex(hash).ok_or_else(|| to_py(Error::NotFound(format!("not a blob hash: {hash:?}"))))
}

fn no_schema() -> Error {
    Error::Protocol("query result without a schema".into())
}

async fn dial_coord(address: &Address, ca_pem: &str, hello: Message) -> Result<Arc<Peer>> {
    let tls = fg_protocol::transport::tls::client_config(ca_pem, None)?;
    let (conn, h) = dial(address, hello, Some(tls)).await?;
    Ok(Peer::start(vec![conn], h).0)
}

impl Cluster {
    async fn open(
        project: String,
        address: Address,
        ca_pem: String,
        token: Option<String>,
    ) -> Result<Cluster> {
        let hello = fg_protocol::transport::client_hello("client", &project, token, "python");
        let first = dial_coord(&address, &ca_pem, hello.clone()).await?;
        let coord = Arc::new(parking_lot::Mutex::new(first));
        let (c, a, ca) = (coord.clone(), address.clone(), ca_pem.clone());
        let connect = Arc::new(move || -> BoxFuture<'static, Result<Arc<Control>>> {
            let (coord, address, ca_pem, hello) = (c.clone(), a.clone(), ca.clone(), hello.clone());
            Box::pin(async move {
                let mut peer = coord.lock().clone();
                if peer.is_closed() {
                    peer = dial_coord(&address, &ca_pem, hello).await?;
                    *coord.lock() = peer.clone();
                }
                Ok(Arc::new(Control { peer }))
            })
        });
        let retry = Retry {
            deadline: Some(REDIAL),
            ..Retry::PUBLISH
        };
        let opts = PipeOpts {
            window: Window::Count(64),
            retry,
            start: None,
            stripe: false,
            link: "Control",
        };
        let data = DataConn::new(
            coord.clone(),
            address.clone(),
            ca_pem.clone(),
            project.clone(),
        );
        let control = Pipe::new(connect, opts);
        Ok(Cluster {
            project,
            coord,
            control,
            data,
            address,
            ca_pem,
        })
    }

    async fn call(
        &self,
        method: &str,
        args: Box<RawValue>,
        body: Option<RecordBatch>,
    ) -> Result<(Box<RawValue>, Option<RecordBatch>)> {
        self.control
            .call(ControlReq {
                method: method.to_string(),
                args,
                body,
            })
            .await
    }

    async fn put_blobs(&self, paths: Vec<PathBuf>, hashes: Vec<Option<Key>>) -> Result<Vec<Key>> {
        let mut keys = Vec::with_capacity(paths.len());
        for (p, h) in paths.iter().zip(hashes) {
            keys.push(if let Some(k) = h {
                k
            } else {
                crate::link::hash_file(p.clone()).await?
            });
        }
        if keys.is_empty() {
            return Ok(keys);
        }
        let peer = self.data.get().await?;
        let mut missing = BTreeMap::new();
        for (i, chunk) in keys.chunks(HAS_BLOBS_MAX).enumerate() {
            // plan gap: the `has_blobs` bitmap is read as one bool per hash.
            let have: Vec<bool> = peer.call("has_blobs", &json!({ "hashes": chunk })).await?;
            for j in (0..have.len())
                .filter(|j| !have[*j])
                .map(|j| i * HAS_BLOBS_MAX + j)
            {
                missing.insert(keys[j], paths[j].clone());
            }
        }
        if !missing.is_empty() {
            crate::link::send_files(peer, missing).await?;
        }
        Ok(keys)
    }
}

impl crate::Shutdown for Cluster {
    fn shutdown(&self) {
        self.coord.lock().abort();
    }
}

impl Backend {
    fn call(
        &self,
        py: Python<'_>,
        method: &str,
        args: Box<RawValue>,
        body: Option<Body>,
    ) -> PyResult<(Value, Option<Body>)> {
        guarded(py, &self.rt, async move {
            match &self.link {
                Link::Local(l) => l.host.call(method, &args, body).await,
                Link::Cluster(c) => {
                    let (v, b) = c.call(method, args, body.map(Body::into_batch)).await?;
                    Ok((
                        serde_json::from_str(v.get()).map_err(Error::protocol)?,
                        b.map(Body::from_batch).transpose()?,
                    ))
                }
            }
        })
    }

    fn get<T: serde::de::DeserializeOwned>(
        &self,
        py: Python<'_>,
        method: &str,
        args: impl serde::Serialize,
        body: Option<Body>,
    ) -> PyResult<T> {
        let (v, _) = self.call(py, method, raw(&args).map_err(to_py)?, body)?;
        serde_json::from_value(v)
            .map_err(|e| to_py(Error::Protocol(format!("{method}: bad reply: {e}"))))
    }

    fn go(&self, py: Python<'_>, method: &str, args: Value) -> PyResult<()> {
        self.get::<Value>(py, method, args, None).map(|_| ())
    }

    fn ask(&self, py: Python<'_>, method: &str, args: Value) -> PyResult<Py<PyAny>> {
        to_object(py, &self.get::<Value>(py, method, args, None)?)
    }

    fn edit(
        &self,
        py: Python<'_>,
        method: &str,
        table: String,
        batch: &Bound<'_, PyAny>,
    ) -> PyResult<u64> {
        let ipc = fg_protocol::ipc_bytes(&batch_from_py(py, batch)?).map_err(to_py)?;
        match &self.link {
            Link::Cluster(c) if ipc.len() > EDIT_INLINE => {
                let id = crate::random_u64();
                guarded(
                    py,
                    &self.rt,
                    crate::link::upload(c.coord.lock().clone(), id, Bytes::from(ipc), vec![]),
                )?;
                self.get(py, method, json!({ "table": table, "upload": id }), None)
            }
            _ => self.get(py, method, json!({ "table": table }), Some(one_row(ipc))),
        }
    }
}

#[pyfunction(name = "Runtime")]
pub(crate) fn runtime(
    py: Python<'_>,
    project: String,
    store: String,
    cache_dir: String,
    worker: Py<PyAny>,
) -> PyResult<Backend> {
    let cache = PathBuf::from(&cache_dir);
    let local = Local::open(py, project, store, cache_dir, worker)?;
    Ok(Backend {
        rt: local.rt.clone(),
        link: Link::Local(local),
        cache,
    })
}

#[pyfunction(name = "Client")]
pub(crate) fn client(
    py: Python<'_>,
    project: String,
    address: String,
    ca_pem: String,
    token: Option<String>,
    cache_dir: String,
) -> PyResult<Backend> {
    let rt = new_tokio()?;
    let address = Address::parse(&address).map_err(to_py)?;
    let cluster = Arc::new(guarded(
        py,
        &rt,
        Cluster::open(project, address, ca_pem, token),
    )?);
    crate::register(Arc::downgrade(&cluster) as std::sync::Weak<dyn crate::Shutdown>);
    Ok(Backend {
        rt,
        link: Link::Cluster(cluster),
        cache: PathBuf::from(cache_dir),
    })
}

#[pymethods]
impl Backend {
    fn declare(&self, py: Python<'_>, spec_json: String) -> PyResult<(Option<String>, bool)> {
        let d: Declared = self.get(py, "declare", raw_text(spec_json)?, None)?;
        Ok((d.kind, d.disk_cache))
    }

    fn open_store(&self, py: Python<'_>, table: String, uri: String) -> PyResult<Option<String>> {
        self.get(
            py,
            "open_store",
            json!({ "table": table, "uri": uri }),
            None,
        )
    }

    fn define_view(
        &self,
        py: Python<'_>,
        name: String,
        sql: String,
        params: String,
        store: bool,
    ) -> PyResult<()> {
        self.go(
            py,
            "define_view",
            json!({ "name": name, "sql": sql, "params": params, "store": store }),
        )
    }

    fn sync_literal(
        &self,
        py: Python<'_>,
        table: String,
        batch: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let ipc = fg_protocol::ipc_bytes(&batch_from_py(py, batch)?).map_err(to_py)?;
        let args = json!({ "table": table, "hash": Key::of(&ipc).to_hex() });
        self.get::<Value>(py, "sync_literal", args, Some(one_row(ipc)))
            .map(|_| ())
    }

    fn append(&self, py: Python<'_>, table: String, batch: &Bound<'_, PyAny>) -> PyResult<u64> {
        self.edit(py, "append", table, batch)
    }

    fn update(&self, py: Python<'_>, table: String, batch: &Bound<'_, PyAny>) -> PyResult<u64> {
        self.edit(py, "update", table, batch)
    }

    fn delete(&self, py: Python<'_>, table: String, ids: Vec<String>) -> PyResult<u64> {
        self.get(py, "delete", json!({ "table": table, "ids": ids }), None)
    }

    fn upload_bundle(&self, py: Python<'_>, hash: String, bundle: &[u8]) -> PyResult<()> {
        let bytes = Bytes::copy_from_slice(bundle);
        self.get::<Value>(
            py,
            "upload_bundle",
            json!({ "hash": hash }),
            Some(one_row(bytes)),
        )
        .map(|_| ())
    }

    fn submit(&self, py: Python<'_>, request_json: String, call_sites: &[u8]) -> PyResult<String> {
        let body = one_row(Bytes::copy_from_slice(call_sites));
        let Link::Local(l) = &self.link else {
            // plan gap: on a cluster the `submit` args are the `RunRequest` itself.
            return self.get(py, "submit", raw_text(request_json)?, Some(body));
        };
        let req = serde_json::from_str(&request_json)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        guarded(
            py,
            &self.rt,
            crate::runtime::start(l, req, Some(body.into_batch())),
        )
    }

    fn stored_recipes(&self, py: Python<'_>, table: String) -> PyResult<Py<PyAny>> {
        self.ask(py, "stored_recipes", json!({ "table": table }))
    }

    fn status(&self, py: Python<'_>, job: String) -> PyResult<Py<PyAny>> {
        self.ask(py, "status", json!({ "job": job }))
    }

    #[pyo3(signature = (job, timeout))]
    fn wait(&self, py: Python<'_>, job: String, timeout: Option<f64>) -> PyResult<Py<PyAny>> {
        self.ask(py, "wait", json!({ "job": job, "timeout": timeout }))
    }

    fn cancel(&self, py: Python<'_>, job: String) -> PyResult<()> {
        match &self.link {
            Link::Local(l) => guarded(py, &self.rt, l.host.cancel(&job)),
            Link::Cluster(_) => self.go(py, "cancel", json!({ "job": job })),
        }
    }

    fn pin(&self, py: Python<'_>, job: String) -> PyResult<()> {
        self.go(py, "pin", json!({ "job": job }))
    }

    fn progress(&self, py: Python<'_>, job: String) -> PyResult<Py<PyAny>> {
        self.ask(py, "progress", json!({ "job": job }))
    }

    fn diagram(&self, py: Python<'_>, spec_json: String, rows: usize) -> PyResult<String> {
        let graph = raw_text(spec_json)?;
        Ok(self
            .get::<Value>(py, "draw", json!({ "graph": graph, "rows": rows }), None)?
            .to_string())
    }

    #[pyo3(signature = (query, params, recipes))]
    fn sql(
        &self,
        py: Python<'_>,
        query: String,
        params: Option<&Bound<'_, PyAny>>,
        recipes: String,
    ) -> PyResult<Py<PyAny>> {
        // Python checks `params` is a list, a dict or None.
        let params = match crate::to_json(py, params)? {
            Value::Object(m) => fg_protocol::Params::Named(m.into_iter().collect()),
            Value::Array(v) => fg_protocol::Params::Positional(v),
            _ => fg_protocol::Params::Positional(vec![]),
        };
        // `{"<t>.<c>": {base, op, key, rest}, "<t>": {schema, op}}`:
        // column recipes plus declared empty-table schemas.
        let recipes: BTreeMap<String, Value> = serde_json::from_str(&recipes)
            .map_err(|e| to_py(Error::Sql(format!("bad recipes: {e}"))))?;
        let defined = fg_store::catalog::db::now_micros();
        let mut rows = Vec::new();
        let mut recipe_extras: Vec<(String, String, String, Option<String>)> = Vec::new();
        let mut recipe_extras_json: BTreeMap<String, Value> = BTreeMap::new();
        let mut empty_tables: std::collections::HashMap<String, arrow::datatypes::SchemaRef> =
            std::collections::HashMap::new();
        let mut empty_table_specs: BTreeMap<String, Value> = BTreeMap::new();
        for (k, r) in &recipes {
            if let Some((t, c)) = k.split_once('.') {
                let (Some(key), Some(base)) = (r["key"].as_str(), r["base"].as_str()) else {
                    continue;
                };
                rows.push(fg_store::catalog::records::RecipeRow {
                    table_name: t.to_string(),
                    column: c.to_string(),
                    op_key: key.to_string(),
                    version: base.to_string(),
                    job: None,
                    defined,
                });
                let op = r["op"].as_str().unwrap_or_default().to_string();
                let rest = r["rest"].as_str().map(str::to_string);
                recipe_extras.push((k.clone(), op.clone(), key.to_string(), rest.clone()));
                recipe_extras_json.insert(
                    k.clone(),
                    json!({ "op": op, "key": key, "rest": rest }),
                );
            } else if let Some(hex) = r["schema"].as_str() {
                let schema = match r["op"].as_str() {
                    Some(op) => fg_store::tables::columns::declared_schema(op, hex),
                    None => fg_store::tables::columns::of_schema(k, hex),
                }
                .map_err(to_py)?;
                empty_tables.insert(k.clone(), Arc::new(schema));
                empty_table_specs.insert(k.clone(), r.clone());
            }
        }
        let (schema, stream) = match &self.link {
            Link::Local(l) => guarded(py, &self.rt, async {
                let mut sql_ctx = fg_store::SqlContext::local();
                sql_ctx.recipes = rows;
                sql_ctx.empty_tables = empty_tables;
                if !recipe_extras.is_empty() {
                    let kept = l.host.catalog.kept(&l.host.name).await?;
                    for (col_key, op_name, op_key, rest) in &recipe_extras {
                        let Some(rest) = rest else { continue };
                        for k in kept
                            .iter()
                            .filter(|k| k.name == *op_name && k.op_key == *op_key)
                        {
                            let old_base = Key::of(format!("call|{}|{rest}", k.keeps).as_bytes())
                                .to_hex();
                            sql_ctx
                                .kept_versions
                                .entry(col_key.clone())
                                .or_default()
                                .push(old_base);
                        }
                    }
                }
                let s = l.host.sql.sql_with(&query, &params, &sql_ctx).await?;
                Ok((
                    datafusion::physical_plan::RecordBatchStream::schema(&*s),
                    s.map(|r| r.map_err(Error::sql)).boxed(),
                ))
            })?,
            Link::Cluster(c) => {
                let catalog =
                    fg_store::sql::catalog_only(&fg_store::sql::parse(&query).map_err(to_py)?);
                let args = raw(&json!({
                    "query": query,
                    "sql_params": params,
                    "recipes": rows,
                    "empty_tables": empty_table_specs,
                    "recipe_extras": recipe_extras_json,
                }))
                .map_err(to_py)?;
                if catalog {
                    let (_, body) = self.call(py, "sql", args, None)?;
                    body_batches(body).map_err(to_py)?
                } else {
                    guarded(py, &self.rt, remote_sql(c, args))?
                }
            }
        };
        to_reader(
            py,
            Box::new(BlockingReader {
                schema,
                stream,
                rt: self.rt.clone(),
            }),
        )
    }

    fn put_blobs(
        &self,
        py: Python<'_>,
        paths: Vec<String>,
        hashes: Vec<Option<String>>,
    ) -> PyResult<Vec<String>> {
        let paths: Vec<PathBuf> = paths.into_iter().map(PathBuf::from).collect();
        match &self.link {
            Link::Local(l) => guarded(py, &self.rt, l.host.put_blobs(&paths)),
            Link::Cluster(c) => {
                let hashes = hashes
                    .iter()
                    .map(|h| h.as_deref().map(key).transpose())
                    .collect::<PyResult<_>>()?;
                Ok(guarded(py, &self.rt, c.put_blobs(paths, hashes))?
                    .iter()
                    .map(Key::to_hex)
                    .collect())
            }
        }
    }

    fn put_blob_bytes(&self, py: Python<'_>, data: &[u8]) -> PyResult<String> {
        if let Link::Local(l) = &self.link {
            return guarded(py, &self.rt, l.host.put_blob_bytes(data.to_vec()));
        }
        let (hash, dir) = (Key::of(data).to_hex(), self.cache.join("blobs"));
        let path = dir.join(&hash);
        if !path.exists() {
            let bytes = data.to_vec();
            let (dir, path, hash) = (dir.clone(), path.clone(), hash.clone());
            py.detach(move || -> std::io::Result<()> {
                std::fs::create_dir_all(&dir)?;
                let tmp = dir.join(format!(
                    ".{hash}.{}.{}",
                    std::process::id(),
                    crate::random_u64()
                ));
                if let Err(e) =
                    std::fs::write(&tmp, &bytes).and_then(|()| std::fs::rename(&tmp, &path))
                {
                    let _ = std::fs::remove_file(&tmp);
                    return Err(e);
                }
                Ok(())
            })
            .map_err(|e| to_py(e.into()))?;
        }
        self.put_blobs(
            py,
            vec![path.display().to_string()],
            vec![Some(hash.clone())],
        )?;
        Ok(hash)
    }

    fn blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let p = match &self.link {
            Link::Local(l) => guarded(py, &self.rt, l.host.blob_path(&hash))?,
            Link::Cluster(c) => {
                let (k, dir) = (key(&hash)?, self.cache.join("blobs"));
                guarded(py, &self.rt, async {
                    fg_protocol::transport::fetch_to(c.data.get().await?, &k, &dir).await
                })?
            }
        };
        Ok(p.display().to_string())
    }

    fn table_kind(&self, py: Python<'_>, table: String) -> PyResult<Option<String>> {
        self.get(py, "table_kind", json!({ "table": table }), None)
    }

    #[pyo3(signature = (name, op_json, idle_s, handle, bundle, send, call_sites = b"".as_slice()))]
    #[allow(clippy::too_many_arguments)]
    fn actor(
        &self,
        name: String,
        op_json: String,
        idle_s: Option<f64>,
        handle: String,
        bundle: (String, Vec<u8>),
        send: bool,
        call_sites: &[u8],
    ) -> PyResult<crate::actor::ActorLink> {
        let mut request: fg_protocol::RunRequest = serde_json::from_str(&op_json)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        request.idle_ms = idle_s.map(|s| (s * 1000.0) as u64);
        let bundle = ((bundle.0, Bytes::from(bundle.1)), send);
        let call_sites = Bytes::copy_from_slice(call_sites);
        let route: Arc<dyn crate::actor::Route> = match &self.link {
            Link::Local(l) => Arc::new(crate::runtime::LocalRoute::new(
                l, name, request, bundle, call_sites,
            )),
            Link::Cluster(c) => {
                let (cluster, request, rt) = (
                    c.clone(),
                    raw(&request).map_err(to_py)?,
                    self.rt.handle().clone(),
                );
                Arc::new(ClusterRoute {
                    cluster,
                    name,
                    request,
                    bundle: Mutex::new(Some(bundle)),
                    call_sites,
                    link: Mutex::new(None),
                    rt,
                })
            }
        };
        let client = fg_protocol::transport::tls::hostname().unwrap_or_default();
        Ok(crate::actor::ActorLink::new(
            self.rt.clone(),
            route,
            handle,
            client,
        ))
    }

    fn secret(&self, py: Python<'_>, name: String) -> PyResult<Option<String>> {
        self.get(py, "secret", json!({ "name": name }), None)
    }

    fn set_secret(&self, py: Python<'_>, name: String, value: String) -> PyResult<()> {
        self.go(py, "set_secret", json!({ "name": name, "value": value }))
    }

    fn job_graph(&self, py: Python<'_>, job: String) -> PyResult<String> {
        Ok(self
            .get::<Value>(py, "job_graph", json!({ "job": job }), None)?
            .to_string())
    }

    fn job_code(&self, py: Python<'_>, job: String) -> PyResult<String> {
        Ok(self
            .get::<Value>(py, "job_code", json!({ "job": job }), None)?
            .to_string())
    }

    #[pyo3(signature = (target))]
    fn gc(&self, py: Python<'_>, target: Option<String>) -> PyResult<Py<PyAny>> {
        self.ask(
            py,
            "gc",
            json!({ "target": target, "retention": std::env::var("FG_RETENTION").ok() }),
        )
    }

    fn drop(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.go(py, "drop", json!({ "name": name }))
    }

    fn delete_recipe(&self, py: Python<'_>, table: String, column: String) -> PyResult<()> {
        self.go(
            py,
            "delete_recipe",
            json!({ "table": table, "column": column }),
        )
    }

    fn rename_column(&self, py: Python<'_>, table: String, old: String, new: String) -> PyResult<()> {
        self.go(
            py,
            "rename_column",
            json!({ "table": table, "old": old, "new": new }),
        )
    }

    fn rename_table(&self, py: Python<'_>, old: String, new: String) -> PyResult<()> {
        self.go(py, "rename_table", json!({ "old": old, "new": new }))
    }

    #[getter]
    fn store_uri(&self, py: Python<'_>) -> PyResult<String> {
        match &self.link {
            Link::Local(l) => Ok(l.host.store_uri().to_string()),
            Link::Cluster(_) => self.get(py, "store_uri", json!({}), None),
        }
    }

    fn use_store(&self, py: Python<'_>, store: String) -> PyResult<()> {
        if let Link::Local(_) = self.link {
            return Err(to_py(Error::Planning(
                "store= with a client-owned bucket needs a cluster (fg store set)".into(),
            )));
        }
        self.go(py, "use_store", json!({ "store": store }))
    }

    /// `{name, process, host, env, cpu, gpu, memory, ops, transport}` → a `fg.workers` row.
    fn register_worker(&self, py: Python<'_>, spec_json: String) -> PyResult<()> {
        let mut row: Value = serde_json::from_str(&spec_json)
            .map_err(|e| to_py(Error::Definition(format!("bad worker spec: {e}"))))?;
        row["ops"] = Value::String(row["ops"].to_string());
        row["started"] = json!(fg_store::catalog::db::now_micros());
        row["alive"] = json!(true);
        row["status"] = json!(fg_store::catalog::records::WorkerStatus::Running);
        row["reason"] = Value::Null;
        self.go(py, "register_worker", json!({ "row": row, "code": null }))
    }

    fn call_result<'py>(
        &self,
        py: Python<'py>,
        key_base: String,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let Some(h) =
            self.get::<Option<String>>(py, "call_blob", json!({ "key_base": key_base }), None)?
        else {
            return Ok(None);
        };
        let path = self.blob_path(py, h)?;
        let bytes = py
            .detach(move || std::fs::read(&path))
            .map_err(|e| to_py(e.into()))?;
        Ok(Some(PyBytes::new(py, &bytes)))
    }

    fn _sql_queries(&self) -> u64 {
        match &self.link {
            Link::Local(l) => l.host.sql.queries(),
            Link::Cluster(_) => 0,
        }
    }
}

type Rows = (
    arrow::datatypes::SchemaRef,
    futures::stream::BoxStream<'static, Result<RecordBatch>>,
);

/// A catalog-only `sql` reply: one Arrow IPC stream per body row.
fn body_batches(body: Option<Body>) -> Result<Rows> {
    let body = body.ok_or_else(no_schema)?;
    let (mut batches, mut schema) = (Vec::new(), None);
    for i in 0..body.clone().into_batch().num_rows() {
        let r = arrow::ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(body.get(BodyIdx(i as u32))?),
            None,
        )
        .map_err(Error::protocol)?;
        schema = Some(r.schema());
        batches.extend(r.map(|b| b.map_err(Error::protocol)));
    }
    Ok((
        schema.ok_or_else(no_schema)?,
        futures::stream::iter(batches).boxed(),
    ))
}

async fn next_rows(replies: &mut Option<Replies>) -> Result<Option<RecordBatch>> {
    while let Some(r) = replies.as_mut() {
        let f = r.next().await?;
        if !matches!(f.message, Message::SqlRows { end: false, .. }) {
            *replies = None;
        }
        if f.body.is_some() {
            return Ok(f.body);
        }
    }
    Ok(None)
}

async fn remote_sql(c: &Cluster, args: Box<RawValue>) -> Result<Rows> {
    let peer = c.data.get().await?;
    let msg = Message::Request {
        seq: peer.seq(),
        method: "sql".into(),
        args,
        env: None,
    };
    let mut replies = Some(peer.request_stream(Frame::new(msg)).await?);
    let first = next_rows(&mut replies).await?.ok_or_else(no_schema)?;
    let schema = first.schema();
    let rest = futures::stream::try_unfold(replies, |mut r| async move {
        Ok(next_rows(&mut r).await?.map(|b| (b, r)))
    });
    Ok((
        schema,
        futures::stream::once(async move { Ok(first) })
            .chain(rest)
            .boxed(),
    ))
}

struct ClusterRoute {
    cluster: Arc<Cluster>,
    name: String,
    request: Box<RawValue>,
    bundle: Mutex<Option<((String, Bytes), bool)>>,
    call_sites: Bytes,
    link: Mutex<Option<ActorCallLink>>,
    // plan gap: `detach` is sync and fire-and-forget, so the route holds a runtime handle.
    rt: tokio::runtime::Handle,
}

impl ClusterRoute {
    fn link(&self) -> Result<ActorCallLink> {
        let link = self.link.lock().unwrap_or_else(|p| p.into_inner()).clone();
        link.filter(|l| !l.peer.is_closed())
            .ok_or_else(|| Error::NotFound(format!("actor {:?} is not open", self.name)))
    }

    async fn upload_bundle(&self, (hash, bytes): &(String, Bytes)) -> Result<()> {
        let body = Some(one_row(bytes.clone()).into_batch());
        self.cluster
            .call("upload_bundle", raw(&json!({ "hash": hash }))?, body)
            .await
            .map(|_| ())
    }

    async fn node(&self) -> Result<Arc<Peer>> {
        let c = &self.cluster;
        let open = json!({ "name": self.name, "request": self.request });
        let coord = c.coord.lock().clone();
        if self.call_sites.is_empty() {
            return fg_protocol::transport::node_peer(
                &coord,
                &c.address,
                &c.ca_pem,
                &c.project,
                "actor_open",
                &open,
            )
            .await;
        }
        let body = Some(one_row(self.call_sites.clone()).into_batch());
        let reply = coord.call_frame("actor_open", &open, body).await?;
        let grant: Value = match reply.message {
            Message::Reply { value, .. } => {
                serde_json::from_str(value.get()).map_err(Error::protocol)?
            }
            other => {
                return Err(Error::Protocol(format!(
                    "actor_open: unexpected {}",
                    other.name()
                )));
            }
        };
        let addr = grant["addr"]
            .as_str()
            .ok_or_else(|| Error::Protocol("actor_open without an address".into()))
            .and_then(Address::parse)?;
        let ticket = grant["ticket"].as_str().map(str::to_string);
        let tls = fg_protocol::transport::tls::client_config(&c.ca_pem, None)?;
        let hello = fg_protocol::transport::client_hello("client", &c.project, ticket, "rust");
        match tokio::time::timeout(Duration::from_secs(3), dial(&addr, hello, Some(tls))).await {
            Ok(Ok((conn, h))) => Ok(Peer::start(vec![conn], h).0),
            Ok(Err(e @ Error::PermissionDenied(_))) => Err(e),
            _ => {
                // Direct dial failed or timed out; fall back to `node_peer` (direct + relay)
                // which acquires a fresh ticket for the already-started actor job.
                fg_protocol::transport::node_peer(
                    &coord,
                    &c.address,
                    &c.ca_pem,
                    &c.project,
                    "actor_open",
                    &open,
                )
                .await
            }
        }
    }
}

impl crate::actor::Route for ClusterRoute {
    fn open(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let bundle = self
                .bundle
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            // plan gap: `node_peer` is not on the `Control` pipe, so the upload is awaited first.
            if let Some((b, true)) = &bundle {
                self.upload_bundle(b).await?;
            }
            let peer = match (self.node().await, &bundle) {
                (Err(Error::BundleMissing { .. }), Some((b, _))) => {
                    self.upload_bundle(b).await?;
                    self.node().await?
                }
                (r, _) => r?,
            };
            self.bundle.lock().unwrap_or_else(|p| p.into_inner()).take();
            *self.link.lock().unwrap_or_else(|p| p.into_inner()) = Some(ActorCallLink::new(peer));
            Ok(())
        })
    }

    fn call(
        &self,
        c: crate::actor::Call,
    ) -> BoxFuture<'_, Result<BoxFuture<'static, Result<Reply>>>> {
        let args = json!({ "name": self.name, "handle": c.handle, "client": c.client, "index": c.index, "method": c.method, "hash": c.hash });
        Box::pin(async move { self.link()?.call(args, c.args).await })
    }

    fn stop(&self, handle: &str) -> BoxFuture<'_, Result<()>> {
        let args = json!({ "name": self.name, "handle": handle });
        Box::pin(async move {
            let Ok(link) = self.link() else { return Ok(()) };
            match link.peer.call::<_, Value>("actor_stop", &args).await {
                Ok(_) | Err(Error::NotFound(_)) => Ok(()),
                Err(e) => Err(e),
            }
        })
    }

    fn flush(&self) -> BoxFuture<'_, Result<u64>> {
        Box::pin(async move {
            self.link()?
                .peer
                .call("actor_flush", &json!({ "name": self.name }))
                .await
        })
    }

    fn detach(&self, handle: &str) {
        let (Ok(link), Ok(args)) = (
            self.link(),
            raw(&json!({ "name": self.name, "handle": handle })),
        ) else {
            return;
        };
        let msg = Message::Request {
            seq: link.peer.seq(),
            method: "actor_detach".into(),
            args,
            env: None,
        };
        self.rt
            .spawn(async move { link.peer.send_message(msg).await });
    }
}
