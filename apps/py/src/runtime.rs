//! The in-process runtime behind `fg.project(name, store=<dir>)`: coordinator, one node
//! runtime and the SQL engine on a tokio runtime owned by this object.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use fg_catalog::Catalog;
use fg_core::{Config, Error, Hasher, Key};
use fg_execution::NodeRuntime;
use fg_jobs::{Coordinator, JobOutcome};
use fg_protocol::{ControlPlane, RunRequest};
use fg_sql::{Params, Snapshot, SqlEngine};
use fg_store::Store;
use fg_tables::Tables;
use futures::StreamExt;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::sync::watch;

use crate::arrow_ffi::{batch_from_py, to_reader};
use crate::to_py;
use crate::workers::PyWorkerPool;

#[pyclass(module = "fieldgraph._native")]
pub struct Runtime {
    rt: Arc<tokio::runtime::Runtime>,
    store: Store,
    catalog: Catalog,
    tables: Arc<Tables>,
    coordinator: Arc<Coordinator>,
    node: Arc<NodeRuntime>,
    sql: Arc<SqlEngine>,
    jobs: Mutex<HashMap<String, watch::Receiver<Option<String>>>>,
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
        let rt = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("fg-runtime")
                .build()
                .map_err(|e| to_py(Error::Io(e)))?,
        );
        let (store, catalog) = block(py, &rt, async {
            let store = Store::open(&store, &PathBuf::from(&cache_dir)).await?;
            let url = match store.local_dir() {
                Some(d) => format!("sqlite://{}", d.join("_catalog.sqlite").display()),
                None => format!(
                    "sqlite://{}",
                    PathBuf::from(&cache_dir)
                        .join(format!("{project}.sqlite"))
                        .display()
                ),
            };
            let catalog = Catalog::open(&url, &project, store.uri()).await?;
            Ok((store, catalog))
        })?;
        let tables = Arc::new(Tables::new(store.clone()));
        let sql = Arc::new(SqlEngine::new(tables.clone(), catalog.clone()));
        let coordinator = Arc::new(Coordinator::new(catalog.clone(), tables.clone()));
        let node = Arc::new(NodeRuntime {
            tables: tables.clone(),
            sql: sql.clone(),
            workers: Arc::new(PyWorkerPool::new(worker)),
            config: Config::test_mode(),
        });
        Ok(Runtime {
            rt,
            store,
            catalog,
            tables,
            coordinator,
            node,
            sql,
            jobs: Mutex::default(),
        })
    }

    #[getter]
    fn store_uri(&self) -> String {
        self.store.uri().to_string()
    }

    /// Declare an editable table (`p.table(name)`).
    fn declare(&self, py: Python<'_>, table: String) -> PyResult<()> {
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            if c.table(&table).await?.is_none() {
                c.ensure_table(&table, "editable").await?;
            }
            Ok(())
        })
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
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            c.ensure_table(&name, "view").await?;
            c.define_view(&fg_catalog::ViewRow {
                name,
                sql,
                params,
                stored: false,
            })
            .await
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
        let (t, c) = (self.tables.clone(), self.catalog.clone());
        block(py, &self.rt, async move {
            let v = t.sync_literal(&c, &table, &batch, &content_hash).await?;
            if let Some(v) = v {
                c.record_commit(&table, v, None, batch.num_rows() as u64)
                    .await?;
            }
            Ok(v)
        })
    }

    fn append(
        &self,
        py: Python<'_>,
        table: String,
        rows: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let batch = batch_from_py(py, rows)?;
        let (t, c) = (self.tables.clone(), self.catalog.clone());
        block(py, &self.rt, async move {
            let v = t.append(&c, &table, &batch).await?;
            if let Some(v) = v {
                c.record_commit(&table, v, None, batch.num_rows() as u64)
                    .await?;
            }
            Ok(v)
        })
    }

    fn update(
        &self,
        py: Python<'_>,
        table: String,
        values: &Bound<'_, PyAny>,
    ) -> PyResult<Option<u64>> {
        let batch = batch_from_py(py, values)?;
        let (t, c) = (self.tables.clone(), self.catalog.clone());
        block(py, &self.rt, async move {
            let v = t.update_row(&table, &batch).await?;
            if let Some(v) = v {
                c.record_commit(&table, v, None, 1).await?;
            }
            Ok(v)
        })
    }

    fn delete(&self, py: Python<'_>, table: String, row_id: String) -> PyResult<Option<u64>> {
        let (t, c) = (self.tables.clone(), self.catalog.clone());
        block(py, &self.rt, async move {
            let v = t.delete_row(&table, &row_id).await?;
            if let Some(v) = v {
                c.record_commit(&table, v, None, 0).await?;
            }
            Ok(v)
        })
    }

    /// Plan and start a job; returns its id at once.
    fn submit(&self, py: Python<'_>, request: String) -> PyResult<String> {
        let req: RunRequest = serde_json::from_str(&request)
            .map_err(|e| to_py(Error::Definition(format!("bad run request: {e}"))))?;
        let coordinator = self.coordinator.clone();
        let plan = block(py, &self.rt, async move { coordinator.submit(req).await })?;
        let job_id = plan.job_id.clone();
        let (tx, rx) = watch::channel(None);
        self.jobs.lock().unwrap().insert(job_id.clone(), rx);
        let (node, coordinator) = (self.node.clone(), self.coordinator.clone());
        self.rt.spawn(async move {
            let id = plan.job_id.clone();
            let control: Arc<dyn ControlPlane> = coordinator.clone();
            let outcome = match node.run(plan, control).await {
                Ok(()) => JobOutcome::Succeeded,
                Err(Error::Cancelled) => JobOutcome::Cancelled,
                Err(e) => JobOutcome::Failed(e.to_string()),
            };
            let status = match &outcome {
                JobOutcome::Succeeded => "succeeded",
                JobOutcome::Failed(_) => "failed",
                JobOutcome::Cancelled => "cancelled",
            };
            if let Err(e) = coordinator.finish(&id, outcome).await {
                tracing::error!("recording the end of {id}: {e}");
            }
            let _ = tx.send(Some(status.to_string()));
        });
        Ok(job_id)
    }

    /// `(status, error)` of a job.
    fn status(&self, py: Python<'_>, job_id: String) -> PyResult<(String, Option<String>)> {
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            let j = c
                .job(&job_id)
                .await?
                .ok_or_else(|| Error::NotFound(format!("job {job_id}")))?;
            Ok((j.status, j.error))
        })
    }

    /// Wait for a job to end (or `timeout` seconds); returns its status.
    #[pyo3(signature = (job_id, timeout=None))]
    fn wait(&self, py: Python<'_>, job_id: String, timeout: Option<f64>) -> PyResult<String> {
        let rx = self.jobs.lock().unwrap().get(&job_id).cloned();
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            let deadline =
                timeout.map(|t| tokio::time::Instant::now() + Duration::from_secs_f64(t));
            if let Some(mut rx) = rx {
                let fut = rx.wait_for(|s| s.is_some());
                match deadline {
                    Some(d) => {
                        let _ = tokio::time::timeout_at(d, fut).await;
                    }
                    None => {
                        let _ = fut.await;
                    }
                }
            } else {
                // A job started by another process: follow its record.
                loop {
                    let j = c
                        .job(&job_id)
                        .await?
                        .ok_or_else(|| Error::NotFound(format!("job {job_id}")))?;
                    if !matches!(j.status.as_str(), "queued" | "running")
                        || deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            Ok(c.job(&job_id).await?.map(|j| j.status).unwrap_or_default())
        })
    }

    fn cancel(&self, job_id: String) {
        self.coordinator.cancel(&job_id);
    }

    fn pin(&self, py: Python<'_>, job_id: String) -> PyResult<()> {
        let c = self.coordinator.clone();
        block(py, &self.rt, async move { c.pin(&job_id).await })
    }

    /// Per-op counters as JSON.
    fn progress(&self, job_id: String) -> String {
        serde_json::to_string(&self.coordinator.progress_of(&job_id)).unwrap_or_default()
    }

    /// Run a read-only query; returns a streaming `pyarrow.RecordBatchReader`.
    #[pyo3(signature = (query, params=None))]
    fn sql(&self, py: Python<'_>, query: String, params: Option<String>) -> PyResult<Py<PyAny>> {
        let params = match params.map(|p| serde_json::from_str::<serde_json::Value>(&p)) {
            None => Params::None,
            Some(Ok(serde_json::Value::Array(a))) => Params::Positional(a),
            Some(Ok(serde_json::Value::Object(o))) => Params::Named(o),
            Some(Ok(serde_json::Value::Null)) => Params::None,
            Some(_) => return Err(to_py(Error::Sql("params must be a list or a dict".into()))),
        };
        let sql = self.sql.clone();
        let stream = block(py, &self.rt, async move {
            sql.query(&query, &params, &Snapshot::default()).await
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
        let s = self.store.clone();
        block(py, &self.rt, async move {
            s.blobs().put_file(std::path::Path::new(&path)).await
        })
    }

    /// A local path holding a blob.
    fn blob_path(&self, py: Python<'_>, hash: String) -> PyResult<String> {
        let s = self.store.clone();
        block(py, &self.rt, async move {
            Ok(s.blobs().path(&hash).await?.to_string_lossy().into_owned())
        })
    }

    /// The Arrow IPC bytes of the return value of the call with this key base (`.result`).
    fn call_result<'py>(
        &self,
        py: Python<'py>,
        key_base: String,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let key =
            Key::from_hex(&key_base).ok_or_else(|| to_py(Error::Definition("bad key".into())))?;
        let call_key = Hasher::new("fg-call").raw(&key.0).finish();
        let (c, s) = (self.coordinator.clone(), self.store.clone());
        let bytes = block(py, &self.rt, async move {
            let Some(call) = c.find_call(call_key).await? else {
                return Ok(None);
            };
            if call.status != fg_protocol::CallStatus::Succeeded {
                return Ok(None);
            }
            match call.result_blob {
                Some(h) => Ok(Some(s.blobs().read(&h).await?)),
                None => Ok(None),
            }
        })?;
        Ok(bytes.map(|b| PyBytes::new(py, &b)))
    }

    /// Lance version of a table (None if never written).
    fn table_version(&self, py: Python<'_>, table: String) -> PyResult<Option<u64>> {
        let t = self.tables.clone();
        block(py, &self.rt, async move { t.latest_version(&table).await })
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
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            c.upsert_worker(&fg_catalog::WorkerRow {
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
            })
            .await
        })
    }

    /// A secret stored with `fg secret set` (None if unset).
    fn secret(&self, py: Python<'_>, name: String) -> PyResult<Option<String>> {
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            fg_secrets::SecretStore::open(c)?.get(&name).await
        })
    }

    fn set_secret(&self, py: Python<'_>, name: String, value: String) -> PyResult<()> {
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            fg_secrets::SecretStore::open(c)?.set(&name, &value).await
        })
    }

    /// Remove a column's recipe (`del t["c"]`): its cells read as NULL from now on.
    fn delete_recipe(&self, py: Python<'_>, table: String, column: String) -> PyResult<()> {
        let c = self.catalog.clone();
        block(py, &self.rt, async move {
            c.define_recipe(
                &table,
                &column,
                "",
                &format!("{}{}", fg_sql::DELETED, fg_catalog::now_micros()),
                None,
            )
            .await
        })
    }

    fn table_uri(&self, table: String) -> String {
        self.tables.uri(&table)
    }
}

/// A `RecordBatchReader` over a DataFusion stream; each `next` waits on the runtime.
struct BlockingReader {
    schema: SchemaRef,
    stream: SendableRecordBatchStream,
    rt: Arc<tokio::runtime::Runtime>,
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
