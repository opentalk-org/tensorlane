//! `Runtime` (a local store, hosted here or by the first process that opened it) and `Client` (a
//! cluster). Each method is one `Rpc`; option dicts arrive in the JSON shapes of `fg_model::rpc`.

use crate::block;
use crate::errors::{FieldgraphError, Raise};
use arrow_array::RecordBatch;
use arrow_pyarrow::{FromPyArrow, PyArrowType, ToPyArrow};
use fg_embed::{Answer, Client as Rpcs, Config, Embed, unexpected};
use fg_model::ids::{JobId, Key};
use fg_model::rpc::{JobMeta, Listing, RunOptions, Slice, Submit, TableOptions, WorkerDef};
use fg_model::wire::{Reply, Rpc};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::collections::VecDeque;

#[pyclass(subclass, frozen)]
pub(crate) struct Runtime {
    local: Embed,
}

/// A cluster project (MVP 2).
#[pyclass(extends = Runtime, frozen)]
pub(crate) struct Client;

#[pymethods]
impl Client {
    #[new]
    #[pyo3(signature = (name, cluster, store=None))]
    fn new(name: String, cluster: String, store: Option<String>) -> PyResult<PyClassInitializer<Client>> {
        let _ = (name, store);
        Err(FieldgraphError::new_err(format!("cluster {cluster}: cluster mode lands with MVP 2")))
    }
}

#[pymethods]
impl Runtime {
    #[new]
    #[pyo3(signature = (name, store=None))]
    fn new(py: Python<'_>, name: String, store: Option<String>) -> PyResult<Runtime> {
        let python: String = py.import("sys")?.getattr("executable")?.extract()?;
        let home = std::env::var("HOME").unwrap_or_default();
        let location = store.clone().unwrap_or_else(|| format!("{home}/.fieldgraph/{name}"));
        let local = block(py, async {
            let mut config = Config::at(&location).await?;
            config.launchers = vec![fg_embed::Launcher::python(&python)];
            let local = Embed::open(config).await?;
            local.rpc(Rpc::Open { project: name, store }, vec![]).await?;
            Ok(local)
        });
        Ok(Runtime { local: local.py()? })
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
        let _ = blobs;
        self.done(py, Rpc::Define { table: name, options: table_options(options)? }, vec![rows.0])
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
        let _ = blobs;
        self.done(py, Rpc::Append { table: name }, vec![rows.0])
    }

    fn update(
        &self,
        py: Python<'_>,
        name: String,
        row_id: String,
        row: PyArrowType<RecordBatch>,
        blobs: &Bound<PyDict>,
    ) -> PyResult<()> {
        let _ = blobs;
        self.done(py, Rpc::Update { table: name, id: row_id }, vec![row.0])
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

    /// `blobs` (`{hash: path}`): local files that `Path` constants in `ir` name (MVP 2 uploads).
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
        let _ = blobs;
        let workers = workers.iter().map(|w| worker(w.cast()?)).collect::<PyResult<_>>()?;
        let submit = Submit { ir, options: run_options(options)?, workers, meta: job_meta(meta)? };
        match self.call(py, Rpc::Run(Box::new(submit)))? {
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

    #[pyo3(signature = (query, params=None))]
    fn sql(&self, py: Python<'_>, query: String, params: Option<&Bound<PyAny>>) -> PyResult<Batches> {
        let params = params.map(json).transpose()?.unwrap_or_else(|| "null".into());
        self.batches(py, Rpc::Sql { query, params })
    }

    fn get_column<'py>(&self, py: Python<'py>, table: String, column: String) -> PyResult<Bound<'py, PyAny>> {
        let rows = self.rows(py, Rpc::Get { table, column })?;
        let chunks =
            rows.iter().map(|b| b.column(0).to_data().to_pyarrow(py)).collect::<PyResult<Vec<_>>>()?;
        let pa = py.import("pyarrow")?;
        let kind = match rows.first() {
            Some(b) => b.schema().field(0).data_type().clone().to_pyarrow(py)?,
            None => pa.call_method0("null")?,
        };
        pa.call_method1("chunked_array", (chunks, kind))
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

    fn get_blob(&self, hash: &str) -> PyResult<String> {
        Err(FieldgraphError::new_err(format!("blob {hash}: blob reads land with MVP 2")))
    }

    fn blob_open(&self, hash: &str) -> PyResult<()> {
        Err(FieldgraphError::new_err(format!("blob {hash}: blob reads land with MVP 2")))
    }

    #[pyo3(signature = (name, ir, method, args, idle_s=None, blobs=None))]
    fn actor_call(
        &self,
        name: &str,
        ir: &Bound<PyBytes>,
        method: &str,
        args: &Bound<PyAny>,
        idle_s: Option<u64>,
        blobs: Option<&Bound<PyDict>>,
    ) -> PyResult<()> {
        let _ = (ir, method, args, idle_s, blobs);
        Err(FieldgraphError::new_err(format!("actor {name}: actors land with MVP 4")))
    }

    fn actor_stop(&self, py: Python<'_>, name: String) -> PyResult<()> {
        self.done(py, Rpc::ActorStop { name }, vec![])
    }
}

impl Runtime {
    fn client(&self) -> &Rpcs {
        &self.local
    }

    fn done(&self, py: Python<'_>, rpc: Rpc, rows: Vec<RecordBatch>) -> PyResult<()> {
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

fn job(id: &str) -> PyResult<JobId> {
    id.parse::<JobId>().py()
}

/// Canonical JSON of a JSON-able value (`separators=(",", ":")`, `ensure_ascii=False`).
fn json(value: &Bound<PyAny>) -> PyResult<String> {
    let kwargs = PyDict::new(value.py());
    kwargs.set_item("separators", (",", ":"))?;
    kwargs.set_item("ensure_ascii", false)?;
    value.py().import("json")?.call_method("dumps", (value,), Some(&kwargs))?.extract()
}

/// A dict item; a missing key reads as `None`.
fn item<'py, T: FromPyObjectOwned<'py>>(d: &Bound<'py, PyDict>, key: &str) -> PyResult<T> {
    let value = d.get_item(key)?.unwrap_or_else(|| d.py().None().into_bound(d.py()));
    value.extract().map_err(Into::into)
}

fn table_options(d: &Bound<PyDict>) -> PyResult<TableOptions> {
    let store = d.get_item("store")?.and_then(|s| s.extract::<String>().ok());
    let index = item::<Option<Vec<String>>>(d, "index")?.unwrap_or_default();
    Ok(TableOptions { store, index, doc: item(d, "doc")?, disk_cache: item(d, "disk_cache")? })
}

fn run_options(d: &Bound<PyDict>) -> PyResult<RunOptions> {
    let list = |k| item::<Option<Vec<String>>>(d, k).map(Option::unwrap_or_default);
    let slices = item::<Option<Vec<Bound<PyDict>>>>(d, "slices")?.unwrap_or_default();
    let slice = |s: Bound<PyDict>| {
        Ok(Slice { op: item(&s, "op")?, sql: item(&s, "sql")?, params: item(&s, "params")? })
    };
    Ok(RunOptions {
        follow: item::<Option<bool>>(d, "follow")?.unwrap_or_default(),
        refresh: list("refresh")?,
        slices: slices.into_iter().map(slice).collect::<PyResult<_>>()?,
        keep: list("keep")?,
        limit: item(d, "limit")?,
        name: item(d, "name")?,
    })
}

fn worker(d: &Bound<PyDict>) -> PyResult<WorkerDef> {
    let ops = item::<Vec<Bound<PyDict>>>(d, "ops")?;
    let listing = |o: Bound<PyDict>| Ok(Listing { op: item(&o, "op")?, graph: item(&o, "graph")? });
    Ok(WorkerDef {
        name: item(d, "name")?,
        ops: ops.into_iter().map(listing).collect::<PyResult<_>>()?,
        env: item(d, "env")?,
        cpu: item(d, "cpu")?,
        gpu: item(d, "gpu")?,
        memory: item(d, "memory")?,
        count: item(d, "count")?,
        hosts: item(d, "hosts")?,
    })
}

fn job_meta(d: &Bound<PyDict>) -> PyResult<JobMeta> {
    let lock = item::<Option<String>>(d, "lock")?.map(|k| k.parse::<Key>()).transpose().py()?;
    Ok(JobMeta {
        bundle: item(d, "bundle")?,
        lock,
        git_commit: item(d, "git_commit")?,
        git_dirty_hash: item(d, "git_dirty_hash")?,
        client_host: item(d, "client_host")?,
        targets: item::<Option<Vec<String>>>(d, "targets")?.unwrap_or_default(),
    })
}
