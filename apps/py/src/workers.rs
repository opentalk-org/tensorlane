//! The in-process worker (test mode, direct-call transport): requests go straight to the
//! Python worker object (`fieldgraph.workers.InProcessWorker`), which calls user functions.

use std::sync::Arc;

use arrow::array::RecordBatch;
use fg_core::{Error, Result};
use fg_node::execution::{
    LogLine, RowError, RowsRequest, RowsResponse, SourceCall, StreamCall, StreamChunk, StreamFeed,
    StreamRequest, WorkerPool, YieldChunk,
};
use futures::future::BoxFuture;
use pyo3::prelude::*;

use crate::arrow_ffi::{batch_from_py, batch_to_reader};

pub struct PyWorkerPool {
    worker: Arc<Py<PyAny>>,
}

impl PyWorkerPool {
    pub fn new(worker: Py<PyAny>) -> PyWorkerPool {
        PyWorkerPool {
            worker: Arc::new(worker),
        }
    }
}

/// The node runtime's side of `Read` / `Rows` for an in-process call: the Python stream
/// iterator asks for rows and waits here, without holding the GIL.
#[pyclass(module = "fieldgraph._native")]
pub struct Feed {
    feed: Arc<dyn StreamFeed>,
    rt: tokio::runtime::Handle,
}

#[pymethods]
impl Feed {
    /// Rows of `param` from `offset` in `pass`, or None at the end of the pass.
    fn read(
        &self,
        py: Python<'_>,
        param: String,
        pass_: u64,
        offset: u64,
    ) -> PyResult<Option<Py<PyAny>>> {
        let (feed, rt) = (self.feed.clone(), self.rt.clone());
        let batch = py
            .detach(move || rt.block_on(async move { feed.read(&param, pass_, offset).await }))
            .map_err(crate::to_py)?;
        batch
            .map(|b| crate::arrow_ffi::batch_to_reader(py, b))
            .transpose()
    }
}

fn feed(f: Option<Arc<dyn StreamFeed>>) -> Option<Feed> {
    f.map(|feed| Feed {
        feed,
        rt: tokio::runtime::Handle::current(),
    })
}

fn perr(e: PyErr) -> Error {
    Python::attach(|py| {
        let tb = e
            .traceback(py)
            .and_then(|t| t.format().ok())
            .unwrap_or_default();
        Error::Worker(format!("{e}\n{tb}"))
    })
}

type Errors = Vec<(u32, u32, String, String, String, bool)>;
type Logs = Vec<(String, String)>;

fn convert(errors: Errors, logs: Logs) -> (Vec<RowError>, Vec<LogLine>) {
    (
        errors
            .into_iter()
            .map(
                |(row, attempt, error_type, message, traceback, out_of_memory)| RowError {
                    row,
                    attempt,
                    error_type,
                    message,
                    traceback,
                    out_of_memory,
                },
            )
            .collect(),
        logs.into_iter()
            .map(|(stream, line)| LogLine { stream, line })
            .collect(),
    )
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce(Python<'_>) -> PyResult<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || Python::attach(f).map_err(perr))
        .await
        .map_err(Error::worker)?
}

impl WorkerPool for PyWorkerPool {
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>> {
        let w = self.worker.clone();
        let streams = feed(req.streams.clone());
        Box::pin(async move {
            blocking(move |py| {
                let input = batch_to_reader(py, req.input)?;
                let (values, errors, logs, worker, seconds): (
                    Py<PyAny>,
                    Errors,
                    Logs,
                    String,
                    f64,
                ) = w
                    .call_method1(
                        py,
                        "call_rows",
                        (req.job_id, req.node, req.op, input, streams),
                    )?
                    .extract(py)?;
                let values = batch_from_py(py, values.bind(py))?;
                let (errors, logs) = convert(errors, logs);
                Ok(RowsResponse {
                    values,
                    errors,
                    logs,
                    worker,
                    compute: std::time::Duration::from_secs_f64(seconds.max(0.0)),
                    in_worker: Some(std::time::Duration::from_secs_f64(seconds.max(0.0))),
                })
            })
            .await
        })
    }

    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>> {
        let w = self.worker.clone();
        let streams = feed(req.streams.clone());
        Box::pin(async move {
            blocking(move |py| {
                let input = batch_to_reader(py, req.input)?;
                let (rows, errors, logs): (Py<PyAny>, Errors, Logs) = w
                    .call_method1(
                        py,
                        "call_expand",
                        (req.job_id, req.node, req.op, input, streams),
                    )?
                    .extract(py)?;
                let rows = batch_from_py(py, rows.bind(py))?;
                let (errors, logs) = convert(errors, logs);
                Ok(YieldChunk { rows, errors, logs })
            })
            .await
        })
    }

    fn call_costs(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<f64>>> {
        let w = self.worker.clone();
        Box::pin(async move {
            blocking(move |py| {
                let input = batch_to_reader(py, req.input)?;
                w.call_method1(py, "call_costs", (req.job_id, req.node, req.op, input))?
                    .extract(py)
            })
            .await
        })
    }

    fn start_source(
        &self,
        job_id: &str,
        node: &str,
        op: &str,
        _call_id: &str,
        seed: u64,
    ) -> BoxFuture<'_, Result<Box<dyn SourceCall>>> {
        let w = self.worker.clone();
        let (job_id, node, op) = (job_id.to_string(), node.to_string(), op.to_string());
        Box::pin(async move {
            let call =
                blocking(move |py| w.call_method1(py, "start_source", (job_id, node, op, seed)))
                    .await?;
            Ok(Box::new(PySource {
                call: Arc::new(call),
            }) as Box<dyn SourceCall>)
        })
    }

    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>> {
        let w = self.worker.clone();
        let feed = feed(Some(req.feed.clone())).unwrap();
        Box::pin(async move {
            let call = blocking(move |py| {
                let opt = |b: Option<RecordBatch>| -> PyResult<Option<Py<PyAny>>> {
                    b.map(|b| crate::arrow_ffi::batch_to_reader(py, b))
                        .transpose()
                };
                let starts: Vec<(String, u64, u64)> = req
                    .starts
                    .iter()
                    .map(|s| (s.param.clone(), s.pass, s.offset))
                    .collect();
                let args = (
                    req.job_id,
                    req.node,
                    req.op,
                    req.call_id,
                    opt(req.row)?,
                    opt(req.values)?,
                    opt(req.resume)?,
                    starts,
                    feed,
                    req.rank,
                    req.ranks,
                );
                let kwargs = pyo3::types::PyDict::new(py);
                kwargs.set_item("seed_value", req.seed)?;
                w.call_method(py, "start_stream", args, Some(&kwargs))
            })
            .await?;
            Ok(Box::new(PyStream {
                call: Arc::new(call),
            }) as Box<dyn StreamCall>)
        })
    }
}

struct PyStream {
    call: Arc<Py<PyAny>>,
}

impl StreamCall for PyStream {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>> {
        let c = self.call.clone();
        Box::pin(async move {
            blocking(move |py| {
                let r: Option<(Py<PyAny>, Errors, Logs, Option<String>)> =
                    c.call_method0(py, "next_chunk")?.extract(py)?;
                match r {
                    None => Ok(None),
                    Some((rows, errors, logs, positions)) => {
                        let rows = batch_from_py(py, rows.bind(py))?;
                        let (errors, logs) = convert(errors, logs);
                        Ok(Some(StreamChunk {
                            chunk: YieldChunk { rows, errors, logs },
                            positions,
                        }))
                    }
                }
            })
            .await
        })
    }

    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        let c = self.call.clone();
        Box::pin(async move {
            blocking(move |py| {
                let r: Option<Py<PyAny>> = c.call_method0(py, "result")?.extract(py)?;
                r.map(|b| batch_from_py(py, b.bind(py))).transpose()
            })
            .await
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        let c = self.call.clone();
        Box::pin(async move {
            let _ = blocking(move |py| c.call_method0(py, "close").map(|_| ())).await;
        })
    }
}

struct PySource {
    call: Arc<Py<PyAny>>,
}

impl SourceCall for PySource {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<YieldChunk>>> {
        let c = self.call.clone();
        Box::pin(async move {
            blocking(move |py| {
                let r: Option<(Py<PyAny>, Errors, Logs)> =
                    c.call_method0(py, "next_chunk")?.extract(py)?;
                match r {
                    None => Ok(None),
                    Some((rows, errors, logs)) => {
                        let rows = batch_from_py(py, rows.bind(py))?;
                        let (errors, logs) = convert(errors, logs);
                        Ok(Some(YieldChunk { rows, errors, logs }))
                    }
                }
            })
            .await
        })
    }

    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        let c = self.call.clone();
        Box::pin(async move {
            blocking(move |py| {
                let r: Option<Py<PyAny>> = c.call_method0(py, "result")?.extract(py)?;
                r.map(|b| batch_from_py(py, b.bind(py))).transpose()
            })
            .await
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        let c = self.call.clone();
        Box::pin(async move {
            let _ = blocking(move |py| c.call_method0(py, "close").map(|_| ())).await;
        })
    }
}
