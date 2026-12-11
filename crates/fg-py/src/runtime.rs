//! `Runtime` (a local store, hosted here or by the first process that opened it) and `Client` (a
//! cluster). Each method is one `Rpc`; option dicts arrive in the JSON shapes of `fg_model::rpc`.

use crate::blobs::blob_paths;
use crate::errors::{FieldgraphError, Raise, job, json, worker};
use crate::lane::{self, RunLaneArgs};
use crate::{Batches, Hold, Lines, block};
use arrow_array::RecordBatch;
use arrow_pyarrow::{PyArrowType, ToPyArrow};
use fg_embed::{Client as Rpcs, Config, Embed, unexpected};
use fg_model::record::JobState;
use fg_model::wire::{Reply, Rpc};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

#[pyclass(subclass, frozen)]
pub(crate) struct Runtime {
    pub(crate) project: String,
    conn: Conn,
    actors: crate::actor::Sessions,
    hold: Hold, // last: the host and sessions above go while the runtime still runs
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
        let hold = Hold::new();
        let project = name.clone();
        let client = block(py, async {
            let client = Rpcs::new(fg_embed::dial_cluster(&cluster, Some(&name)).await?);
            client.rpc(Rpc::Open { project: name, store }, vec![]).await?;
            Ok(client)
        });
        let rt = Runtime { project, conn: Conn::Cluster(client.py()?), actors: Default::default(), hold };
        Ok(PyClassInitializer::from(rt).add_subclass(Client))
    }
}

#[pymethods]
impl Runtime {
    #[new]
    #[pyo3(signature = (name, store=None))]
    fn new(py: Python<'_>, name: String, store: Option<String>) -> PyResult<Runtime> {
        let python: String = py.import("sys")?.getattr("executable")?.extract()?;
        let hold = Hold::new();
        let project = name.clone();
        let local = block(py, async {
            let mut config = Config::project(&name, store.as_deref()).await?;
            config.launchers = vec![fg_embed::Launcher::python(&python)];
            let local = Embed::open(config).await?;
            local.rpc(Rpc::Open { project: name, store }, vec![]).await?;
            Ok(local)
        });
        Ok(Runtime { project, conn: Conn::Local(local.py()?), actors: Default::default(), hold })
    }

    #[pyo3(signature = (source_id, rows, blobs, replace=false))]
    fn append(
        &self,
        py: Python<'_>,
        source_id: String,
        rows: PyArrowType<RecordBatch>,
        blobs: &Bound<PyDict>,
        replace: bool,
    ) -> PyResult<()> {
        let rpc = Rpc::Append { source_id, options: Default::default(), replace };
        self.done_blobs(py, rpc, &blob_paths(Some(blobs))?, frames(rows.0))
    }

    fn upsert(
        &self,
        py: Python<'_>,
        source_id: String,
        rows: PyArrowType<RecordBatch>,
        blobs: &Bound<PyDict>,
    ) -> PyResult<()> {
        self.done_blobs(py, Rpc::Upsert { source_id }, &blob_paths(Some(blobs))?, frames(rows.0))
    }

    fn delete(&self, py: Python<'_>, source_id: String, ids: Vec<String>) -> PyResult<()> {
        self.done(py, Rpc::Delete { source_id, ids }, vec![])
    }

    fn delete_where(&self, py: Python<'_>, source_id: String, predicate: String) -> PyResult<()> {
        self.done(py, Rpc::DeleteWhere { source_id, predicate }, vec![])
    }

    #[pyo3(signature = (path_or_src, var_files=vec![]))]
    fn resolve_lane<'py>(
        &self,
        py: Python<'py>,
        path_or_src: &str,
        var_files: Vec<String>,
    ) -> PyResult<(Bound<'py, PyBytes>, Bound<'py, PyAny>)> {
        lane::resolve_lane(py, self, path_or_src, var_files)
    }

    #[pyo3(signature = (path_or_src, strict=false))]
    fn check_lane<'py>(
        &self,
        py: Python<'py>,
        path_or_src: &str,
        strict: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        lane::check_lane(py, path_or_src, strict)
    }

    #[pyo3(signature = (path_or_src, target=None))]
    fn plan_lane<'py>(
        &self,
        py: Python<'py>,
        path_or_src: &str,
        target: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        lane::plan_lane(py, self, path_or_src, target)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (path_or_src, target=None, limit=None, follow=false, keep=vec![], refresh=vec![], tag=None, scratch=false, replace=vec![], var_files=vec![], description=None))]
    fn run_lane(
        &self,
        py: Python<'_>,
        path_or_src: &str,
        target: Option<String>,
        limit: Option<u64>,
        follow: bool,
        keep: Vec<String>,
        refresh: Vec<String>,
        tag: Option<String>,
        scratch: bool,
        replace: Vec<String>,
        var_files: Vec<String>,
        description: Option<String>,
    ) -> PyResult<String> {
        let args = RunLaneArgs {
            target,
            limit,
            follow,
            keep,
            refresh,
            tag,
            description,
            scratch,
            replace,
            var_files,
        };
        lane::run_lane(py, self, path_or_src, args)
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
        let waited = self.call(py, Rpc::Wait { job: job(id)?, timeout_ms }).inspect_err(|e| {
            if e.is_instance_of::<pyo3::exceptions::PyKeyboardInterrupt>(py)
                && matches!(&self.conn, Conn::Local(e) if e.hosts())
            {
                drop(self.cancel(py, id)); // ctrl-c stops a job this process hosts; others run on
            }
        });
        match waited? {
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

    fn tag(&self, py: Python<'_>, id: &str, name: String) -> PyResult<()> {
        self.done(py, Rpc::Tag { job: job(id)?, tag: name }, vec![])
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

    #[pyo3(signature = (query, params=None, ir=None))]
    fn sql(
        &self,
        py: Python<'_>,
        query: String,
        params: Option<&Bound<PyAny>>,
        ir: Option<Vec<u8>>,
    ) -> PyResult<Batches> {
        let params = params.map(json).transpose()?.unwrap_or_else(|| "null".into());
        self.batches(py, Rpc::Sql { query, params, ir })
    }

    #[pyo3(signature = (table, column, ir=None))]
    fn get_column<'py>(
        &self,
        py: Python<'py>,
        table: String,
        column: String,
        ir: Option<Vec<u8>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let rows = self.rows(py, Rpc::Get { table, column, ir })?;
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

    #[pyo3(signature = (name, ir, method, args, conn, idle_s=None, blobs=None, workers=None))]
    #[allow(clippy::too_many_arguments)]
    fn actor_call(
        &self,
        py: Python<'_>,
        name: &str,
        ir: Vec<u8>,
        method: String,
        args: PyArrowType<RecordBatch>,
        conn: Py<PyAny>,
        idle_s: Option<u64>,
        blobs: Option<&Bound<PyDict>>,
        workers: Option<&Bound<PyList>>,
    ) -> PyResult<crate::actor::ActorReply> {
        let workers = workers.into_iter().flatten().map(|w| worker(w.cast()?)).collect::<PyResult<_>>()?;
        self.actors.call(py, self.client(), (name, ir, idle_s, workers), method, args.0, blobs, conn)
    }

    #[pyo3(signature = (name, ir, method, args, conn, idle_s=None, blobs=None, workers=None))]
    #[allow(clippy::too_many_arguments)]
    fn actor_call_plain(
        &self,
        py: Python<'_>,
        name: &str,
        ir: Vec<u8>,
        method: String,
        args: &Bound<pyo3::types::PyTuple>,
        conn: Py<PyAny>,
        idle_s: Option<u64>,
        blobs: Option<&Bound<PyDict>>,
        workers: Option<&Bound<PyList>>,
    ) -> PyResult<Option<crate::actor::ActorReply>> {
        let Some(batch) = crate::actor::plain_args(args) else { return Ok(None) };
        let workers = workers.into_iter().flatten().map(|w| worker(w.cast()?)).collect::<PyResult<_>>()?;
        self.actors.call(py, self.client(), (name, ir, idle_s, workers), method, batch, blobs, conn).map(Some)
    }

    fn actor_method(
        &self,
        name: &str,
        method: String,
        conn: Py<PyAny>,
        fallback: Py<PyAny>,
    ) -> Option<crate::actor::ActorMethod> {
        self.actors.bind_method(name, method, conn, fallback)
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

    /// Failed or partial job summary on stderr: its error, then each op's count and first row error.
    fn summary(&self, py: Python<'_>, id: &str) -> PyResult<()> {
        let mut lines = vec![];
        if let Reply::Status { error: Some(e), .. } = self.call(py, Rpc::Status { job: job(id)? })? {
            lines.push(format!("job {id} failed: {e}"));
        }
        let q = format!(
            "SELECT concat(op, ': ', CAST(count(*) AS VARCHAR), ' rows failed, first: ', min(concat(error_type, ': ', message))) FROM fg.errors WHERE job = '{id}' GROUP BY op ORDER BY op"
        );
        for b in self.rows(py, Rpc::Sql { query: q, params: "null".into(), ir: None })? {
            let text = arrow_array::cast::AsArray::as_string_opt::<i32>(b.column(0));
            lines.extend(text.into_iter().flat_map(|a| a.iter().flatten().map(|l| format!("job {id}: {l}"))));
        }
        let stderr = py.import("sys")?.getattr("stderr")?;
        lines.iter().try_for_each(|l| stderr.call_method1("write", (format!("{l}\n"),)).map(drop))
    }

    pub(crate) fn done(&self, py: Python<'_>, rpc: Rpc, rows: Vec<RecordBatch>) -> PyResult<()> {
        self.done_blobs(py, rpc, &[], rows)
    }

    pub(crate) fn done_blobs(
        &self,
        py: Python<'_>,
        rpc: Rpc,
        blobs: &[(String, std::path::PathBuf)],
        rows: Vec<RecordBatch>,
    ) -> PyResult<()> {
        matches!(self.conn, Conn::Cluster(_)).then(|| crate::errors::cluster_store(&rpc)).transpose()?;
        block(py, self.client().rpc_blobs(rpc, blobs, rows)).py().map(drop)
    }

    /// One request; ctrl-c meanwhile raises `KeyboardInterrupt`.
    fn call(&self, py: Python<'_>, rpc: Rpc) -> PyResult<Reply> {
        Ok(crate::block_signals(py, self.client().rpc(rpc, vec![]))?.py()?.0)
    }

    pub(crate) fn rows(&self, py: Python<'_>, rpc: Rpc) -> PyResult<Vec<RecordBatch>> {
        Ok(block(py, self.client().rpc(rpc, vec![])).py()?.1)
    }

    fn batches(&self, py: Python<'_>, rpc: Rpc) -> PyResult<Batches> {
        let (_, answer) = block(py, self.client().request(rpc, vec![])).py()?;
        Ok(Batches { answer: tokio::sync::Mutex::new(answer), _hold: self.hold.clone() })
    }
}

/// Equal slices of at most ~32 MiB so the coordinator syncs as frames arrive (64 MiB frame cap).
fn frames(rows: RecordBatch) -> Vec<RecordBatch> {
    let (n, k) = (rows.num_rows(), rows.get_array_memory_size().div_ceil(32 << 20));
    if k <= 1 || n <= 1 {
        return vec![rows];
    }
    let per = n.div_ceil(k);
    (0..n).step_by(per).map(|i| rows.slice(i, per.min(n - i))).collect()
}
