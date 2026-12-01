//! `Runtime` (a local store, hosted here or by the first process that opened it) and `Client` (a
//! cluster). Each method is one `Rpc`; option dicts arrive in the JSON shapes of `fg_model::rpc`.

use crate::block;
use crate::errors::{FieldgraphError, Raise, job, job_meta, json, run_options, table_options, worker};
use arrow_array::RecordBatch;
use arrow_pyarrow::{FromPyArrow, PyArrowType, ToPyArrow};
use fg_embed::{Answer, Client as Rpcs, Config, Embed, unexpected};
use fg_model::record::JobState;
use fg_model::rpc::Submit;
use fg_model::wire::{Reply, Rpc};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::collections::VecDeque;

#[pyclass(subclass, frozen)]
pub(crate) struct Runtime {
    conn: Conn,
    actors: crate::actor::Sessions,
}

/// This process's own store, or a link to a cluster's coordinator.
enum Conn {
    Local(Embed),
    Cluster(Rpcs),
}

/// A cluster project (MVP 2).
#[pyclass(extends = Runtime, frozen)]
pub(crate) struct Client;

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (name, cluster, store=None))]
    fn new(
        py: Python<'_>,
        name: String,
        cluster: String,
        store: Option<String>,
    ) -> PyResult<PyClassInitializer<Client>> {
        let client = block(py, async {
            let client = Rpcs::new(fg_embed::dial_cluster(&cluster, Some(&name)).await?);
            client.rpc(Rpc::Open { project: name, store }, vec![]).await?;
            Ok(client)
        });
        Ok(PyClassInitializer::from(Runtime {
            conn: Conn::Cluster(client.py()?),
            actors: Default::default(),
        })
        .add_subclass(Client))
    }
}

#[pymethods]
impl Runtime {
    #[new]
    #[pyo3(signature = (name, store=None))]
    fn new(py: Python<'_>, name: String, store: Option<String>) -> PyResult<Runtime> {
        let python: String = py.import("sys")?.getattr("executable")?.extract()?;
        let local = block(py, async {
            let mut config = Config::project(&name, store.as_deref()).await?;
            config.launchers = vec![fg_embed::Launcher::python(&python)];
            let local = Embed::open(config).await?;
            local.rpc(Rpc::Open { project: name, store }, vec![]).await?;
            Ok(local)
        });
        Ok(Runtime { conn: Conn::Local(local.py()?), actors: Default::default() })
    }

    fn declare(&self, py: Python<'_>, name: String, options: &Bound<PyDict>) -> PyResult<()> {
        self.done(py, Rpc::Declare { table: name, options: table_options(options)? }, vec![])
    }

    fn sync(
        &self,
        py: Python<'_>,
        name: String,
        rows: PyArrowType<RecordBatch>,
        blobs: &Bound<PyDict>,
        options: &Bound<PyDict>,
    ) -> PyResult<()> {
        let rows = [vec![rows.0], crate::blobs::blob_rows(Some(blobs))?].concat();
        self.done(py, Rpc::Define { table: name, options: table_options(options)? }, rows)
    }

    fn define_writer(
        &self,
        py: Python<'_>,
        name: String,
        source: String,
        column: Option<String>,
        options: &Bound<PyDict>,
    ) -> PyResult<()> {
        let options = table_options(options)?;
        self.done(py, Rpc::DefineWriter { table: name, source, column, options }, vec![])
    }

    fn define_view(&self, py: Python<'_>, name: String, sql: String, params: &Bound<PyAny>) -> PyResult<()> {
        self.done(py, Rpc::DefineView { name, sql, params: json(params)? }, vec![])
    }

    fn append(
        &self,
        py: Python<'_>,
        name: String,
        rows: PyArrowType<RecordBatch>,
        blobs: &Bound<PyDict>,
    ) -> PyResult<()> {
        let rows = [vec![rows.0], crate::blobs::blob_rows(Some(blobs))?].concat();
        self.done(py, Rpc::Append { table: name }, rows)
    }

    fn update(
        &self,
        py: Python<'_>,
        name: String,
        row_id: String,
        row: PyArrowType<RecordBatch>,
        blobs: &Bound<PyDict>,
    ) -> PyResult<()> {
        let rows = [vec![row.0], crate::blobs::blob_rows(Some(blobs))?].concat();
        self.done(py, Rpc::Update { table: name, id: row_id }, rows)
    }

    fn delete(&self, py: Python<'_>, name: String, row_id: String) -> PyResult<()> {
        self.done(py, Rpc::Delete { table: name, ids: vec![row_id] }, vec![])
    }

    fn delete_recipe(&self, py: Python<'_>, table: String, column: String) -> PyResult<()> {
        self.done(py, Rpc::DeleteRecipe { table, column }, vec![])
    }

    fn rename_column(&self, py: Python<'_>, table: String, old: String, new: String) -> PyResult<()> {
        self.done(py, Rpc::RenameColumn { table, old, new }, vec![])
    }

    fn rename(&self, py: Python<'_>, old: String, new: String) -> PyResult<()> {
        self.done(py, Rpc::Rename { old, new }, vec![])
    }

    fn drop(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.done(py, Rpc::Drop { name }, vec![])
    }

    /// `blobs` (`{hash: path}`): the job's bundle and the files its `Path` constants name, uploaded with it.
    #[pyo3(signature = (ir, workers, options, meta, blobs=None))]
    fn run(
        &self,
        py: Python<'_>,
        ir: Vec<u8>,
        workers: &Bound<PyList>,
        options: &Bound<PyDict>,
        meta: &Bound<PyDict>,
        blobs: Option<&Bound<PyDict>>,
    ) -> PyResult<String> {
        let workers = workers.iter().map(|w| worker(w.cast()?)).collect::<PyResult<_>>()?;
        let submit = Submit { ir, options: run_options(options)?, workers, meta: job_meta(meta)? };
        let rows = crate::blobs::blob_rows(blobs)?;
        match block(py, self.client().rpc(Rpc::Run(Box::new(submit)), rows)).py()?.0 {
            Reply::Job(job) => Ok(job.to_string()),
            other => Err(unexpected(&other)).py(),
        }
    }

    fn diagram<'py>(&self, py: Python<'py>, ir: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        match self.call(py, Rpc::Diagram { ir })? {
            Reply::Diagram(text) => py.import("json")?.call_method1("loads", (text,)),
            other => Err(unexpected(&other)).py(),
        }
    }

    fn job_status(&self, py: Python<'_>, id: &str) -> PyResult<String> {
        match self.call(py, Rpc::Status { job: job(id)? })? {
            Reply::Status { state, .. } => Ok(format!("{state:?}").to_lowercase()),
            other => Err(unexpected(&other)).py(),
        }
    }

    #[pyo3(signature = (id, timeout=None))]
    fn wait(&self, py: Python<'_>, id: &str, timeout: Option<f64>) -> PyResult<String> {
        let timeout_ms = timeout.map(|t| (t.max(0.0) * 1000.0) as u64);
        match self.call(py, Rpc::Wait { job: job(id)?, timeout_ms })? {
            Reply::State(state @ (JobState::Failed | JobState::Partial)) => {
                self.summary(py, id)?;
                Ok(format!("{state:?}").to_lowercase())
            }
            Reply::State(state) => Ok(format!("{state:?}").to_lowercase()),
            other => Err(unexpected(&other)).py(),
        }
    }

    fn cancel(&self, py: Python<'_>, id: &str) -> PyResult<()> {
        self.done(py, Rpc::Cancel { job: job(id)? }, vec![])
    }

    fn pin(&self, py: Python<'_>, id: &str) -> PyResult<()> {
        self.done(py, Rpc::Pin { job: job(id)? }, vec![])
    }

    fn progress(&self, py: Python<'_>, id: &str) -> PyResult<Batches> {
        self.batches(py, Rpc::Progress { job: job(id)? })
    }

    #[pyo3(signature = (id, op=None, follow=false))]
    fn logs(&self, py: Python<'_>, id: &str, op: Option<String>, follow: bool) -> PyResult<Lines> {
        let rows = self.batches(py, Rpc::Logs { job: job(id)?, op, follow })?;
        Ok(Lines { rows, lines: Default::default() })
    }

    #[pyo3(signature = (target=None))]
    fn gc<'py>(&self, py: Python<'py>, target: Option<String>) -> PyResult<Bound<'py, PyDict>> {
        let Reply::Gc(r) = self.call(py, Rpc::Gc { target })? else {
            return Err(FieldgraphError::new_err("gc: unexpected reply"));
        };
        let d = PyDict::new(py);
        let counts = [
            ("jobs_collected", r.jobs_collected),
            ("jobs_forgotten", r.jobs_forgotten),
            ("versions_removed", r.versions_removed),
            ("bytes_removed", r.bytes_removed),
            ("cache_entries_removed", r.cache_entries_removed),
            ("blobs_removed", r.blobs_removed),
            ("copies_removed", r.copies_removed),
            ("workers_removed", r.workers_removed),
        ];
        counts.into_iter().try_for_each(|(k, v)| d.set_item(k, v))?;
        d.set_item("columns_dropped", r.columns_dropped)?;
        Ok(d)
    }

    /// `pending`: the IR of the handle's column definitions no run submitted; they read as
    /// unstored recipes for this query only.
    #[pyo3(signature = (query, params=None, pending=None))]
    fn sql(
        &self,
        py: Python<'_>,
        query: String,
        params: Option<&Bound<PyAny>>,
        pending: Option<Vec<u8>>,
    ) -> PyResult<Batches> {
        let params = params.map(json).transpose()?.unwrap_or_else(|| "null".into());
        self.batches(py, Rpc::Sql { query, params, ir: pending })
    }

    #[pyo3(signature = (table, column, pending=None))]
    fn get_column<'py>(
        &self,
        py: Python<'py>,
        table: String,
        column: String,
        pending: Option<Vec<u8>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        // A table, so the column's field keeps its codec tag (field metadata).
        let rows = self.rows(py, Rpc::Get { table, column, ir: pending })?;
        let batches = rows.iter().map(|b| b.to_pyarrow(py)).collect::<PyResult<Vec<_>>>()?;
        let schema = rows.first().map(|b| b.schema().as_ref().to_pyarrow(py)).transpose()?;
        py.import("pyarrow")?.getattr("Table")?.call_method1("from_batches", (batches, schema))
    }

    fn get_value<'py>(
        &self,
        py: Python<'py>,
        name: String,
        fields: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let rows = self.rows(py, Rpc::GetValue { name: name.clone(), fields })?;
        let first = rows.into_iter().next();
        first.ok_or_else(|| FieldgraphError::new_err(format!("value {name}: no rows")))?.to_pyarrow(py)
    }

    /// Where blob `hash` is stored (`at`) and its length.
    fn get_blob<'py>(&self, py: Python<'py>, hash: String) -> PyResult<(Bound<'py, PyBytes>, u64)> {
        let (at, len) = block(py, crate::blobs::locate(self.client(), hash)).py()?;
        Ok((PyBytes::new(py, &at), len))
    }

    /// Bytes `range` of blob `hash` (stored at `at`, or located first) and its length.
    fn blob_read<'py>(
        &self,
        py: Python<'py>,
        hash: String,
        at: Option<Vec<u8>>,
        range: (u64, u64),
    ) -> PyResult<(Bound<'py, PyBytes>, u64)> {
        let at = at.map(|a| <[u8; 16]>::try_from(a.as_slice())).transpose();
        let at = at.map_err(|_| FieldgraphError::new_err("a blob location is 16 bytes"))?;
        let (data, len) = block(py, crate::blobs::read(self.client(), hash, at, range.0..range.1)).py()?;
        Ok((PyBytes::new(py, &data), len))
    }

    #[pyo3(signature = (name, ir, method, args, idle_s=None, blobs=None))]
    #[allow(clippy::too_many_arguments)]
    fn actor_call(
        &self,
        py: Python<'_>,
        name: &str,
        ir: Vec<u8>,
        method: String,
        args: PyArrowType<RecordBatch>,
        idle_s: Option<u64>,
        blobs: Option<&Bound<PyDict>>,
    ) -> PyResult<crate::actor::ActorReply> {
        self.actors.call(py, self.client(), (name, ir, idle_s), method, args.0, blobs)
    }

    fn actor_stop(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.actors.stop(py, self.client(), name)
    }
}

impl Runtime {
    pub(crate) fn client(&self) -> &Rpcs {
        match &self.conn {
            Conn::Local(e) => e,
            Conn::Cluster(c) => c,
        }
    }

    /// A failed or partial job's summary on stderr (pyi `Job.wait`): its error, then each op's
    /// first row error with the count of failed rows.
    fn summary(&self, py: Python<'_>, id: &str) -> PyResult<()> {
        let mut lines = vec![];
        if let Reply::Status { error: Some(e), .. } = self.call(py, Rpc::Status { job: job(id)? })? {
            lines.push(format!("job {id} failed: {e}"));
        }
        let q = format!(
            "SELECT concat(op, ': ', CAST(count(*) AS VARCHAR), ' rows failed, first: ', min(concat(error_type, ': ', message))) FROM fg.errors WHERE job = '{id}' GROUP BY op ORDER BY op"
        );
        let (params, ir) = ("null".into(), None);
        for b in self.rows(py, Rpc::Sql { query: q, params, ir })? {
            let text = arrow_array::cast::AsArray::as_string_opt::<i32>(b.column(0));
            lines.extend(text.into_iter().flat_map(|a| a.iter().flatten().map(|l| format!("job {id}: {l}"))));
        }
        let stderr = py.import("sys")?.getattr("stderr")?;
        lines.iter().try_for_each(|l| stderr.call_method1("write", (format!("{l}\n"),)).map(drop))
    }

    fn done(&self, py: Python<'_>, rpc: Rpc, rows: Vec<RecordBatch>) -> PyResult<()> {
        matches!(self.conn, Conn::Cluster(_)).then(|| crate::errors::cluster_store(&rpc)).transpose()?;
        block(py, self.client().rpc(rpc, rows)).py().map(drop)
    }

    fn call(&self, py: Python<'_>, rpc: Rpc) -> PyResult<Reply> {
        Ok(block(py, self.client().rpc(rpc, vec![])).py()?.0)
    }

    fn rows(&self, py: Python<'_>, rpc: Rpc) -> PyResult<Vec<RecordBatch>> {
        Ok(block(py, self.client().rpc(rpc, vec![])).py()?.1)
    }

    fn batches(&self, py: Python<'_>, rpc: Rpc) -> PyResult<Batches> {
        let (_, answer) = block(py, self.client().request(rpc, vec![])).py()?;
        Ok(Batches(tokio::sync::Mutex::new(answer)))
    }
}

/// Answer rows as `pyarrow.RecordBatch`es, read with credit.
#[pyclass(frozen)]
pub(crate) struct Batches(tokio::sync::Mutex<Answer>);

#[pymethods]
impl Batches {
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let next = block(py, async { self.0.lock().await.next().await }).py()?;
        next.map(|b| b.to_pyarrow(py)).transpose()
    }
}

/// Log lines: the `line` column of the answer rows.
#[pyclass]
pub(crate) struct Lines {
    rows: Batches,
    lines: VecDeque<String>,
}

#[pymethods]
impl Lines {
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<String>> {
        while self.lines.is_empty() {
            let Some(batch) = self.rows.__next__(py)? else { return Ok(None) };
            let batch = RecordBatch::from_pyarrow_bound(&batch)?;
            let column = batch
                .column_by_name("line")
                .ok_or_else(|| FieldgraphError::new_err("logs: no line column"))?;
            let column = arrow_array::cast::AsArray::as_string_opt::<i32>(column.as_ref());
            let column = column.ok_or_else(|| FieldgraphError::new_err("logs: line is not utf8"))?;
            self.lines.extend(column.iter().map(|l| l.unwrap_or_default().to_owned()));
        }
        Ok(self.lines.pop_front())
    }
}
