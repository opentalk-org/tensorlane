//! The in-process runtime behind `fg.project(name, store=<dir>)`: coordinator, one node
//! runtime and the SQL engine on a tokio runtime owned by this object.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use fg_coordinator::{JobOutcome, ProjectHost};
use fg_core::{Config, Error};
use fg_node::execution::{ActorCall, ActorMsg, NodeRuntime, Reply};
use fg_protocol::RunRequest;
use futures::StreamExt;
use futures::future::BoxFuture;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::actor::{ActorLink, Route, Sent};
use crate::arrow_ffi::{batch_from_py, to_reader};
use crate::to_py;
use crate::workers::PyWorkerPool;

#[pyclass(module = "fieldgraph._native")]
pub struct Runtime {
    rt: Arc<tokio::runtime::Runtime>,
    host: Arc<ProjectHost>,
    node: Arc<NodeRuntime>,
}

fn block<T>(
    py: Python<'_>,
    rt: &tokio::runtime::Runtime,
    f: impl std::future::Future<Output = fg_core::Result<T>> + Send,
) -> PyResult<T>
where
    T: Send,
{
    py.detach(|| caught(rt, f))
        .map_err(|p| crate::FieldgraphError::new_err(p.to_string()))?
        .map_err(to_py)
}

/// A panic of the runtime while it served a call: a bug, after which the project's
/// in-process state may be inconsistent.
#[derive(Debug)]
struct InternalPanic(String);

impl std::fmt::Display for InternalPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "internal error (a bug in Fieldgraph): {}; recreate the project (fg.project) instead of retrying the call",
            self.0
        )
    }
}

/// Run `f` to completion, a panic inside it returned as `InternalPanic` instead of
/// unwinding into Python (where it would be a `PanicException`).
fn caught<T>(
    rt: &tokio::runtime::Runtime,
    f: impl std::future::Future<Output = T>,
) -> Result<T, InternalPanic> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rt.block_on(f))).map_err(|p| {
        let text = p
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned());
        InternalPanic(text.unwrap_or_else(|| "a panic".into()))
    })
}

/// Test mode commits often so tests see rows quickly; `FG_COMMIT_INTERVAL_MS` sets the
/// interval, as for `fg node`.
fn test_config() -> Config {
    let mut c = Config::test_mode();
    if let Some(ms) = std::env::var("FG_COMMIT_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        c.commit_interval = Duration::from_millis(ms);
    }
    c
}

pub(crate) fn new_tokio() -> PyResult<Arc<tokio::runtime::Runtime>> {
    Ok(Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("fg-runtime")
            .thread_stack_size(fg_core::thread_stack().unwrap_or(2 << 20))
            .build()
            .map_err(|e| to_py(Error::Io(e)))?,
    ))
}

/// Plan and start a job in this process; its id.
async fn start(
    host: &Arc<ProjectHost>,
    node: &Arc<NodeRuntime>,
    req: RunRequest,
) -> fg_core::Result<String> {
    let plan = host.plan(req).await?;
    let job_id = plan.job_id.clone();
    host.own(&job_id)?;
    let (node, host) = (node.clone(), host.clone());
    tokio::spawn(async move {
        let id = plan.job_id.clone();
        let outcome = match node.run(plan, host.control()).await {
            Ok(()) => JobOutcome::Succeeded,
            Err(Error::Cancelled) => JobOutcome::Cancelled,
            Err(e) => JobOutcome::Failed(e.to_string()),
        };
        if let Err(e) = host.finish(&id, outcome).await {
            tracing::error!("recording the end of {id}: {e}");
        }
    });
    Ok(job_id)
}

/// An actor of this process: its calls go straight to its stage.
struct Local {
    host: Arc<ProjectHost>,
    node: Arc<NodeRuntime>,
    name: String,
    request: RunRequest,
}

impl Local {
    fn sender(&self) -> fg_core::Result<tokio::sync::mpsc::Sender<ActorMsg>> {
        self.node
            .actors
            .get(&self.name)
            .map(|(_, tx)| tx)
            .ok_or_else(|| Error::NotFound(format!("actor {:?} is not running", self.name)))
    }
}

/// How long a starting actor may take to take calls.
const START: Duration = Duration::from_secs(120);

impl Route for Local {
    fn open(&self) -> BoxFuture<'_, fg_core::Result<()>> {
        Box::pin(async move {
            if self.node.actors.get(&self.name).is_some() {
                return Ok(());
            }
            let job = start(&self.host, &self.node, self.request.clone()).await?;
            let ready = self.node.actors.wait(&self.name, Some(&job), START);
            tokio::select! {
                tx = ready => tx.map(|_| ()).ok_or_else(|| {
                    Error::Worker(format!("actor {:?} did not start within {START:?}", self.name))
                }),
                status = self.host.wait(&job, None) => {
                    let status = status?;
                    let (_, error) = self.host.status(&job).await?;
                    Err(Error::Worker(format!(
                        "actor {:?} ended ({status}) before taking calls: {}",
                        self.name,
                        error.unwrap_or_default()
                    )))
                }
            }
        })
    }

    fn call(
        &self,
        c: Sent,
    ) -> BoxFuture<'_, fg_core::Result<BoxFuture<'static, fg_core::Result<Reply>>>> {
        Box::pin(async move {
            let tx = self.sender()?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            let name = self.name.clone();
            let args = c.args()?;
            tx.send(ActorMsg::Call(ActorCall {
                handle: c.handle,
                client: c.client,
                index: c.index,
                method: c.method,
                args,
                hash: c.hash,
                reply,
            }))
            .await
            .map_err(|_| Error::NotFound(format!("actor {name:?} is not running")))?;
            Ok(Box::pin(async move {
                rx.await
                    .map_err(|_| Error::NotFound(format!("actor {name:?} stopped")))?
            }) as BoxFuture<'static, _>)
        })
    }

    fn stop(&self, handle: &str) -> BoxFuture<'_, fg_core::Result<()>> {
        let handle = handle.to_string();
        Box::pin(async move {
            let Ok(tx) = self.sender() else { return Ok(()) };
            let (reply, rx) = tokio::sync::oneshot::channel();
            if tx.send(ActorMsg::Stop { handle, reply }).await.is_err() {
                return Ok(());
            }
            rx.await.unwrap_or(Ok(()))
        })
    }

    fn flush(&self) -> BoxFuture<'_, fg_core::Result<u64>> {
        Box::pin(async move {
            let tx = self.sender()?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            tx.send(ActorMsg::Flush { reply })
                .await
                .map_err(|_| Error::NotFound("the actor stopped".into()))?;
            rx.await
                .map_err(|_| Error::NotFound("the actor stopped".into()))?
        })
    }

    fn detach(&self, handle: &str) {
        if let Ok(tx) = self.sender() {
            let _ = tx.try_send(ActorMsg::Detach {
                handle: handle.to_string(),
            });
        }
    }
}

#[pymethods]
impl Runtime {
    /// Open a project in test mode: `store` is a local directory or object-store URL,
    /// `cache_dir` the local blob cache, `worker` the in-process Python worker.
    #[new]
    fn new(
        py: Python<'_>,
        project: String,
        store: String,
        cache_dir: String,
        worker: Py<PyAny>,
    ) -> PyResult<Runtime> {
        let rt = new_tokio()?;
        let memory = fg_core::Budget::of_machine();
        let host = block(py, &rt, async {
            let host = ProjectHost::open(
                &project,
                &store,
                &PathBuf::from(&cache_dir),
                None,
                None,
                memory.clone(),
            )
            .await?;
            host.fail_orphans().await?;
            host.serve_in_process(&memory).await?;
            Ok(host)
        })?;
        let host = Arc::new(host);
        {
            let _in = rt.enter();
            host.retain().map_err(to_py)?;
        }
        let node = Arc::new(NodeRuntime {
            tables: host.tables.clone(),
            sql: host.sql.clone(),
            workers: Arc::new(PyWorkerPool::new(worker)),
            config: test_config(),
            log: None,
            actors: Arc::default(),
            memory,
            split: None,
        });
        Ok(Runtime { rt, host, node })
    }

    #[getter]
    fn store_uri(&self) -> String {
        self.host.store.uri().to_string()
    }

    /// Declare a table (`p.table(name)`), kept in the store root at `location`: its kind
    /// unless editable, and whether machines keep it in their disk cache.
    #[pyo3(signature = (table, location=None, disk_cache=None))]
    fn declare(
        &self,
        py: Python<'_>,
        table: String,
        location: Option<String>,
        disk_cache: Option<bool>,
    ) -> PyResult<(Option<String>, bool)> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.declare(&table, location.as_deref(), disk_cache).await
        })
    }

    /// The store root a definition names, created if needed and checked writable; its URI
    /// as stored (`None`: the project's store).
    fn open_store(&self, py: Python<'_>, uri: String) -> PyResult<Option<String>> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            Ok(h.open_store(&uri).await?.map(|s| s.uri().to_string()))
        })
    }

    /// The `index=` columns of a table (`p.table`, `p.view`).
    fn set_index(&self, py: Python<'_>, table: String, columns: Vec<String>) -> PyResult<()> {
        let h = self.host.clone();
        block(
            py,
            &self.rt,
            async move { h.set_index(&table, &columns).await },
        )
    }

    /// Record the definition of a view that stores no rows (`store=False`), so `p.sql` can
    /// compute it when read.
    fn define_view(
        &self,
        py: Python<'_>,
        name: String,
        sql: String,
        params: String,
    ) -> PyResult<()> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.define_view(&name, &sql, &params).await
        })
    }

    /// Make an editable table hold exactly these literal rows.
    fn sync_literal(
        &self,
        py: Python<'_>,
        table: String,
        rows: &Bound<'_, PyAny>,
        content_hash: String,
    ) -> PyResult<Option<u64>> {
        let batch = batch_from_py(py, rows)?;
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.edit(
                &table,
                fg_store::tables::EditRequest::Literal {
                    rows: batch,
                    hash: content_hash,
                },
            )
            .await
        })
    }

    fn append(
        &self,
        py: Python<'_>,
        table: String,
        rows: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let batch = batch_from_py(py, rows)?;
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.edit(&table, fg_store::tables::EditRequest::Append(batch))
                .await
        })
    }

    fn update(
        &self,
        py: Python<'_>,
        table: String,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let batch = batch_from_py(py, values)?;
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.edit(&table, fg_store::tables::EditRequest::Update(batch))
                .await
        })
    }

    fn delete(&self, py: Python<'_>, table: String, row_id: String) -> PyResult<Option<u64>> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.edit(&table, fg_store::tables::EditRequest::Delete(row_id))
                .await
        })
    }

    /// Plan and start a job; returns its id at once.
    fn submit(&self, py: Python<'_>, request: String) -> PyResult<String> {
        let req: RunRequest = serde_json::from_str(&request)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        let (h, n) = (self.host.clone(), self.node.clone());
        block(py, &self.rt, async move { start(&h, &n, req).await })
    }

    /// The handle `handle` (of this client, `client`) of actor `name`, whose job is
    /// `request`; it starts the actor at its first call.
    fn actor(
        &self,
        name: String,
        request: String,
        handle: String,
        client: String,
    ) -> PyResult<ActorLink> {
        let request: RunRequest = serde_json::from_str(&request)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        let route = Arc::new(Local {
            host: self.host.clone(),
            node: self.node.clone(),
            name,
            request,
        });
        Ok(ActorLink::new(self.rt.clone(), route, handle, client))
    }

    /// `(status, error)` of a job.
    fn status(&self, py: Python<'_>, job_id: String) -> PyResult<(String, Option<String>)> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.status(&job_id).await })
    }

    /// Wait for a job to end (or `timeout` seconds); returns its status.
    #[pyo3(signature = (job_id, timeout=None))]
    fn wait(&self, py: Python<'_>, job_id: String, timeout: Option<f64>) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.wait(&job_id, timeout).await })
    }

    fn cancel(&self, job_id: String) {
        self.host.cancel(&job_id);
    }

    fn pin(&self, py: Python<'_>, job_id: String) -> PyResult<()> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.pin(&job_id).await })
    }

    /// `p.diagram`: the definitions in `graph` (JSON) as `fg graph` prints them.
    fn diagram(&self, py: Python<'_>, graph: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            Ok(h.draw(&graph, 2).await?.to_string())
        })
    }

    /// Per-op counters as JSON.
    fn progress(&self, py: Python<'_>, job_id: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.progress(&job_id).await })
    }

    /// Run a read-only query; returns a streaming `pyarrow.RecordBatchReader`.
    #[pyo3(signature = (query, params=None, recipes=None))]
    fn sql(
        &self,
        py: Python<'_>,
        query: String,
        params: Option<String>,
        recipes: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let h = self.host.clone();
        let stream = block(py, &self.rt, async move {
            h.sql(&query, params.as_deref(), recipes.as_deref()).await
        })?;
        let reader = BlockingReader {
            schema: stream.schema(),
            stream,
            rt: self.rt.clone(),
        };
        to_reader(py, Box::new(reader))
    }

    /// Store a file as a blob; returns its hash.
    fn put_blob(&self, py: Python<'_>, path: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.put_blob(std::path::Path::new(&path)).await
        })
    }

    /// Store bytes as a blob; returns its hash.
    fn put_blob_bytes(&self, py: Python<'_>, data: &[u8]) -> PyResult<String> {
        let (h, data) = (self.host.clone(), data.to_vec());
        block(py, &self.rt, async move { h.put_blob_bytes(data).await })
    }

    /// `put_blob_bytes`: a local store has no upload to defer.
    fn defer_blob(&self, py: Python<'_>, data: &[u8]) -> PyResult<String> {
        self.put_blob_bytes(py, data)
    }

    /// A local path holding a blob.
    fn blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            Ok(h.blob_path(&hash).await?.to_string_lossy().into_owned())
        })
    }

    /// A local path holding a blob that `p.get` returns: it stays in the disk cache.
    fn kept_blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            Ok(h.kept_blob_path(&hash)
                .await?
                .to_string_lossy()
                .into_owned())
        })
    }

    /// The Arrow IPC bytes of the return value of the call with this key base (`.result`).
    fn call_result<'py>(
        &self,
        py: Python<'py>,
        key_base: String,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let h = self.host.clone();
        let bytes = block(py, &self.rt, async move { h.call_result(&key_base).await })?;
        Ok(bytes.map(|b| PyBytes::new(py, &b)))
    }

    /// Lance version of a table (None if never written).
    fn table_version(&self, py: Python<'_>, table: String) -> PyResult<Option<u64>> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.table_version(&table).await })
    }

    /// Uploads in test mode are durable at once (the cluster client settles them here).
    fn settle_uploads(&self) {}

    /// What made a table (`editable`, `view`, `actor`, ...), if it exists.
    fn table_kind(&self, py: Python<'_>, table: String) -> PyResult<Option<String>> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.table_kind(&table).await })
    }

    /// Record a worker process in `fg.workers`.
    #[allow(clippy::too_many_arguments)]
    fn register_worker(
        &self,
        py: Python<'_>,
        name: String,
        process: String,
        host: String,
        env: Option<String>,
        cpu: f64,
        gpu: f64,
        memory: String,
        ops: Vec<String>,
        transport: String,
    ) -> PyResult<()> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.register_worker(&fg_store::catalog::WorkerRow {
                name,
                process,
                host,
                env,
                cpu,
                gpu,
                memory,
                ops: serde_json::to_string(&ops).unwrap_or_default(),
                transport,
                started: fg_store::catalog::now_micros(),
                alive: true,
                status: fg_store::catalog::WorkerStatus::Running,
                reason: None,
            })
            .await
        })
    }

    /// A secret stored with `fg secret set` (None if unset).
    fn secret(&self, py: Python<'_>, name: String) -> PyResult<Option<String>> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.secret(&name).await })
    }

    fn set_secret(&self, py: Python<'_>, name: String, value: String) -> PyResult<()> {
        let h = self.host.clone();
        block(
            py,
            &self.rt,
            async move { h.set_secret(&name, &value).await },
        )
    }

    /// The definitions job `job` was submitted with (JSON `GraphSpec`).
    fn job_graph(&self, py: Python<'_>, job: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.job_graph(&job).await })
    }

    /// The code job `job` runs (JSON `CodeRef`): test mode loads its call sites from it, as
    /// workers do.
    fn job_code(&self, py: Python<'_>, job: String) -> PyResult<Option<String>> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.job_code(&job).await })
    }

    /// `p.gc(target)`: retention (`FG_RETENTION`) now, or every old version of `target` now,
    /// as `fg gc`. Its report as JSON.
    #[pyo3(signature = (target=None))]
    fn gc(&self, py: Python<'_>, target: Option<String>) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            let retention =
                fg_store::cache::retention(std::env::var("FG_RETENTION").ok().as_deref())?;
            Ok(h.collect_now(retention, target.as_deref())
                .await?
                .to_json()
                .to_string())
        })
    }

    /// `p.drop(name)`.
    fn drop_table(&self, py: Python<'_>, name: String) -> PyResult<()> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.drop_table(&name).await })
    }

    /// Remove a column's recipe (`del t["c"]`): its cells read as NULL from now on.
    fn delete_recipe(&self, py: Python<'_>, table: String, column: String) -> PyResult<()> {
        let h = self.host.clone();
        block(py, &self.rt, async move {
            h.delete_recipe(&table, &column).await
        })
    }

    fn table_uri(&self, table: String) -> String {
        self.host.table_uri(&table)
    }
}

/// A `RecordBatchReader` over a DataFusion stream; each `next` waits on the runtime.
pub(crate) struct BlockingReader {
    pub(crate) schema: SchemaRef,
    pub(crate) stream: SendableRecordBatchStream,
    pub(crate) rt: Arc<tokio::runtime::Runtime>,
}

impl Iterator for BlockingReader {
    type Item = Result<RecordBatch, arrow::error::ArrowError>;
    fn next(&mut self) -> Option<Self::Item> {
        let next = self.rt.block_on(self.stream.next())?;
        Some(next.map_err(|e| arrow::error::ArrowError::ExternalError(Box::new(e))))
    }
}

impl RecordBatchReader for BlockingReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panicking_call_is_an_internal_error() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let err = caught(&rt, async { panic!("lanes may be shared") }).unwrap_err();
        let text = err.to_string();
        assert!(text.starts_with("internal error"), "{text}");
        assert!(text.contains("lanes may be shared") && text.contains("recreate the project"));
        assert_eq!(
            caught(&rt, async { 7 }).unwrap(),
            7,
            "the runtime still serves calls"
        );
    }
}
