//! The in-process runtime behind `fg.project(name, store=<dir>)`: coordinator, one node
//! runtime and the SQL engine on a tokio runtime owned by this object.

use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use fg_core::{Config, Error};
use fg_execution::NodeRuntime;
use fg_jobs::{JobOutcome, ProjectHost};
use fg_protocol::RunRequest;
use futures::StreamExt;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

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
    py.detach(|| rt.block_on(f)).map_err(to_py)
}

pub(crate) fn new_tokio() -> PyResult<Arc<tokio::runtime::Runtime>> {
    Ok(Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("fg-runtime")
            .build()
            .map_err(|e| to_py(Error::Io(e)))?,
    ))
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
        let host = block(py, &rt, async {
            let host =
                ProjectHost::open(&project, &store, &PathBuf::from(&cache_dir), None, None).await?;
            host.fail_orphans().await?;
            Ok(host)
        })?;
        let host = Arc::new(host);
        let node = Arc::new(NodeRuntime {
            tables: host.tables.clone(),
            sql: host.sql.clone(),
            workers: Arc::new(PyWorkerPool::new(worker)),
            config: Config::test_mode(),
            log: None,
            memory: {
                let machine = fg_core::machine_memory();
                fg_core::Budget::new(machine - fg_core::headroom(machine))
            },
            split: None,
        });
        Ok(Runtime { rt, host, node })
    }

    #[getter]
    fn store_uri(&self) -> String {
        self.host.store.uri().to_string()
    }

    /// Declare an editable table (`p.table(name)`).
    fn declare(&self, py: Python<'_>, table: String) -> PyResult<()> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.declare(&table).await })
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
            h.sync_literal(&table, &batch, &content_hash).await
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
        block(py, &self.rt, async move { h.append(&table, &batch).await })
    }

    fn update(
        &self,
        py: Python<'_>,
        table: String,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let batch = batch_from_py(py, values)?;
        let h = self.host.clone();
        block(py, &self.rt, async move { h.update(&table, &batch).await })
    }

    fn delete(&self, py: Python<'_>, table: String, row_id: String) -> PyResult<Option<u64>> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.delete(&table, &row_id).await })
    }

    /// Plan and start a job; returns its id at once.
    fn submit(&self, py: Python<'_>, request: String) -> PyResult<String> {
        let req: RunRequest = serde_json::from_str(&request)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        let h = self.host.clone();
        let plan = block(py, &self.rt, async move { h.plan(req).await })?;
        let job_id = plan.job_id.clone();
        self.host.own(&job_id).map_err(to_py)?;
        let (node, host) = (self.node.clone(), self.host.clone());
        self.rt.spawn(async move {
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

    /// Per-op counters as JSON.
    fn progress(&self, py: Python<'_>, job_id: String) -> PyResult<String> {
        let h = self.host.clone();
        block(py, &self.rt, async move { h.progress(&job_id).await })
    }

    /// Run a read-only query; returns a streaming `pyarrow.RecordBatchReader`.
    #[pyo3(signature = (query, params=None))]
    fn sql(&self, py: Python<'_>, query: String, params: Option<String>) -> PyResult<Py<PyAny>> {
        let h = self.host.clone();
        let stream = block(py, &self.rt, async move {
            h.sql(&query, params.as_deref()).await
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
            h.register_worker(&fg_catalog::WorkerRow {
                name,
                process,
                host,
                env,
                cpu,
                gpu,
                memory,
                ops: serde_json::to_string(&ops).unwrap_or_default(),
                transport,
                started: fg_catalog::now_micros(),
                alive: true,
                status: fg_catalog::WorkerStatus::Running,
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
