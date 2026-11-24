use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use crate::tables::Tables;
use arrow::array::{
    Array, ArrayRef, Float64Array, MapBuilder, RecordBatch, StringArray, StringBuilder,
    TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use fg_core::{Error, Key, Result};

/// System tables that only grow: in a continuous job they stream like any live table.
pub const APPENDED_TABLES: [&str; 3] = ["fg.calls", "fg.errors", "fg.logs"];

/// A BTREE on `job` for each of [`APPENDED_TABLES`]: `fg ui` reads them by job, and a
/// continuous job's rows fall in every zone of a zone map.
pub async fn index_by_job(tables: &Tables) -> Result<()> {
    for table in APPENDED_TABLES {
        tables.set_index(table, &["job".to_string()], None).await?;
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct CallEvent {
    pub id: String,
    pub job: String,
    pub op: String,
    pub op_key: String,
    pub call_key: Option<String>,
    pub partition: u32,
    pub worker: String,
    pub attempt: u32,
    pub started: i64,
    pub finished: Option<i64>,
    pub status: String,
    pub rows_in: u64,
    pub rows_out: u64,
    pub rows_cached: u64,
    pub cursor: Option<String>,
    pub gpu_seconds: f64,
    /// Where a per-row call's time went; `None` for other calls.
    pub times: Option<CallTimes>,
    /// `fg.calls.args`: each argument of the call site as text; `None` for a call of no
    /// call site (a feedback loop).
    pub args: Option<Arc<CallArgs>>,
}

/// A call's arguments by parameter, as `fg.calls.args` holds them.
pub type CallArgs = Vec<(String, String)>;

/// Where the time of one per-row call went, in seconds, and the Arrow bytes it moved.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallTimes {
    /// Waiting for a free worker process (or the op's `batch=` queue).
    pub wait: f64,
    /// Fetching its input blobs onto the worker's machine.
    pub blob: f64,
    /// In the worker: reading the batch, the function, writing the reply. `None` (and so
    /// `transfer`) when the worker does not report it.
    pub worker: Option<f64>,
    /// Sending the batch and its reply: framing, copies, network.
    pub transfer: Option<f64>,
    pub bytes_in: u64,
    pub bytes_out: u64,
}

#[derive(Clone, Debug)]
pub struct ErrorEvent {
    pub job: String,
    pub op: String,
    pub call: Option<String>,
    pub row_id: Option<String>,
    /// The attempts the row (or call) made, all failed.
    pub attempts: u32,
    pub error_type: String,
    pub message: String,
    pub traceback: String,
    pub time: i64,
}

#[derive(Clone, Debug)]
pub struct LogEvent {
    pub job: String,
    pub op: String,
    pub worker: String,
    pub process: String,
    pub time: i64,
    pub stream: String,
    pub line: String,
}

#[derive(Default)]
struct Buffers {
    calls: Vec<CallEvent>,
    errors: Vec<ErrorEvent>,
    logs: Vec<LogEvent>,
}

/// Buffers system records and appends them to their Lance tables on `flush`: at each commit
/// of outputs, and every commit interval while records wait (`fg_node::execution`'s run).
pub struct SystemWriter {
    tables: Arc<Tables>,
    /// On a cluster: records go into the node's commit log.
    via: Option<Arc<dyn SystemSink>>,
    buf: Mutex<Buffers>,
    tracebacks: Mutex<HashSet<Key>>,
}

/// Where a node runtime's system records go instead of Lance (its commit log).
pub trait SystemSink: Send + Sync {
    /// Queue rows for `table` (`upsert`: replace rows with the same `_id`); fails with the
    /// error of an earlier write whose log failed.
    fn write<'a>(
        &'a self,
        table: &'a str,
        rows: RecordBatch,
        upsert: bool,
    ) -> futures::future::BoxFuture<'a, Result<()>>;
    /// Resolves once everything queued so far is in Lance.
    fn settle(&self) -> futures::future::BoxFuture<'_, Result<()>>;
}

fn ts() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn s(v: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(v))
}

fn t(v: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
}

impl SystemWriter {
    pub fn new(tables: Arc<Tables>, via: Option<Arc<dyn SystemSink>>) -> SystemWriter {
        SystemWriter {
            tables,
            via,
            buf: Mutex::default(),
            tracebacks: Mutex::default(),
        }
    }

    async fn write(&self, table: &str, b: RecordBatch, upsert: bool) -> Result<()> {
        match (&self.via, upsert) {
            (Some(via), _) => via.write(table, b, upsert).await,
            (None, upsert) => {
                let version = match upsert {
                    true => self.tables.upsert_rows(table, vec![b]).await?,
                    false => self.tables.append_rows(table, vec![b]).await?,
                };
                if version.is_some() {
                    self.tables.appended(table);
                }
                Ok(())
            }
        }
    }

    pub fn call(&self, e: CallEvent) {
        self.buf.lock().unwrap().calls.push(e);
    }
    pub fn error(&self, e: ErrorEvent) {
        self.buf.lock().unwrap().errors.push(e);
    }
    pub fn log(&self, e: LogEvent) {
        self.buf.lock().unwrap().logs.push(e);
    }

    pub fn pending(&self) -> bool {
        let b = self.buf.lock().unwrap();
        !(b.calls.is_empty() && b.errors.is_empty() && b.logs.is_empty())
    }

    /// Flush, and wait until the records are in Lance (a job's end).
    pub async fn settle(&self) -> Result<()> {
        self.flush().await?;
        match &self.via {
            Some(via) => via.settle().await,
            None => Ok(()),
        }
    }

    /// Write the buffered records, each table at the same time.
    pub async fn flush(&self) -> Result<()> {
        let Buffers {
            calls,
            errors,
            logs,
        } = std::mem::take(&mut *self.buf.lock().unwrap());
        let calls = async {
            match calls.is_empty() {
                true => Ok(()),
                false => self.write("fg.calls", calls_batch(&calls)?, false).await,
            }
        };
        let logs = async {
            match logs.is_empty() {
                true => Ok(()),
                false => self.write("fg.logs", logs_batch(&logs)?, false).await,
            }
        };
        tokio::try_join!(calls, self.write_errors(errors), logs)?;
        Ok(())
    }

    /// Errors, after the tracebacks they name.
    async fn write_errors(&self, errors: Vec<ErrorEvent>) -> Result<()> {
        if errors.is_empty() {
            return Ok(());
        }
        let mut new_tb = Vec::new();
        let mut hashes = Vec::with_capacity(errors.len());
        {
            let mut seen = self.tracebacks.lock().unwrap();
            for e in &errors {
                let k = Key::of(e.traceback.as_bytes());
                if seen.insert(k) {
                    new_tb.push((k.to_hex(), e.traceback.clone()));
                }
                hashes.push(k.to_hex());
            }
        }
        if !new_tb.is_empty() {
            let b = RecordBatch::try_from_iter([
                ("_id", s(new_tb.iter().map(|x| Some(x.0.clone())).collect())),
                (
                    "text",
                    s(new_tb.iter().map(|x| Some(x.1.clone())).collect()),
                ),
            ])
            .map_err(Error::storage)?;
            self.write("fg.tracebacks", b, true).await?;
        }
        self.write("fg.errors", errors_batch(&errors, hashes)?, false)
            .await
    }
}

/// An empty batch with the schema of a Lance-backed system table.
pub fn empty_system_table(name: &str) -> Result<RecordBatch> {
    match name {
        "calls" => calls_batch(&[]),
        "errors" => errors_batch(&[], vec![]),
        "logs" => logs_batch(&[]),
        other => Err(Error::NotFound(format!("system table fg.{other}"))),
    }
}

fn calls_batch(c: &[CallEvent]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("job", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("op_key", DataType::Utf8, true),
        Field::new("call_key", DataType::Utf8, true),
        Field::new("partition", DataType::UInt32, true),
        Field::new("worker", DataType::Utf8, true),
        Field::new("attempt", DataType::UInt32, true),
        Field::new("started", ts(), true),
        Field::new("finished", ts(), true),
        Field::new("status", DataType::Utf8, true),
        Field::new("rows_in", DataType::UInt64, true),
        Field::new("rows_out", DataType::UInt64, true),
        Field::new("rows_cached", DataType::UInt64, true),
        Field::new("cursor", DataType::Utf8, true),
        Field::new("gpu_seconds", DataType::Float64, true),
        Field::new("wait_s", DataType::Float64, true),
        Field::new("blob_s", DataType::Float64, true),
        Field::new("worker_s", DataType::Float64, true),
        Field::new("transfer_s", DataType::Float64, true),
        Field::new("bytes_in", DataType::UInt64, true),
        Field::new("bytes_out", DataType::UInt64, true),
        Field::new("args", args_type(), true),
    ]);
    let f = |g: fn(&CallTimes) -> Option<f64>| -> ArrayRef {
        Arc::new(Float64Array::from(
            c.iter()
                .map(|e| e.times.as_ref().and_then(g))
                .collect::<Vec<_>>(),
        ))
    };
    let b = |g: fn(&CallTimes) -> u64| -> ArrayRef {
        Arc::new(UInt64Array::from(
            c.iter()
                .map(|e| e.times.as_ref().map(g))
                .collect::<Vec<_>>(),
        ))
    };
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            s(c.iter().map(|e| Some(e.id.clone())).collect()),
            s(c.iter().map(|e| Some(e.job.clone())).collect()),
            s(c.iter().map(|e| Some(e.op.clone())).collect()),
            s(c.iter().map(|e| Some(e.op_key.clone())).collect()),
            s(c.iter().map(|e| e.call_key.clone()).collect()),
            Arc::new(UInt32Array::from(
                c.iter().map(|e| e.partition).collect::<Vec<_>>(),
            )),
            s(c.iter().map(|e| Some(e.worker.clone())).collect()),
            Arc::new(UInt32Array::from(
                c.iter().map(|e| e.attempt).collect::<Vec<_>>(),
            )),
            t(c.iter().map(|e| Some(e.started)).collect()),
            t(c.iter().map(|e| e.finished).collect()),
            s(c.iter().map(|e| Some(e.status.clone())).collect()),
            Arc::new(UInt64Array::from(
                c.iter().map(|e| e.rows_in).collect::<Vec<_>>(),
            )),
            Arc::new(UInt64Array::from(
                c.iter().map(|e| e.rows_out).collect::<Vec<_>>(),
            )),
            Arc::new(UInt64Array::from(
                c.iter().map(|e| e.rows_cached).collect::<Vec<_>>(),
            )),
            s(c.iter().map(|e| e.cursor.clone()).collect()),
            Arc::new(Float64Array::from(
                c.iter().map(|e| e.gpu_seconds).collect::<Vec<_>>(),
            )),
            f(|t| Some(t.wait)),
            f(|t| Some(t.blob)),
            f(|t| t.worker),
            f(|t| t.transfer),
            b(|t| t.bytes_in),
            b(|t| t.bytes_out),
            args_array(c),
        ],
    )
    .map_err(Error::storage)
}

fn args_builder() -> MapBuilder<StringBuilder, StringBuilder> {
    MapBuilder::new(None, StringBuilder::new(), StringBuilder::new())
}

/// `map<utf8, utf8>`, as `MapBuilder` builds it.
fn args_type() -> DataType {
    args_builder().finish().data_type().clone()
}

fn args_array(c: &[CallEvent]) -> ArrayRef {
    let mut m = args_builder();
    for e in c {
        match &e.args {
            Some(args) => {
                for (k, v) in args.iter() {
                    m.keys().append_value(k);
                    m.values().append_value(v);
                }
                m.append(true)
                    .expect("keys and values are appended in pairs");
            }
            None => m
                .append(false)
                .expect("keys and values are appended in pairs"),
        }
    }
    Arc::new(m.finish())
}

fn errors_batch(e: &[ErrorEvent], hashes: Vec<String>) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("job", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("call", DataType::Utf8, true),
        Field::new("_id", DataType::Utf8, true),
        Field::new("attempts", DataType::UInt32, true),
        Field::new("error_type", DataType::Utf8, true),
        Field::new("message", DataType::Utf8, true),
        Field::new("traceback_hash", DataType::Utf8, true),
        Field::new("time", ts(), true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            s(e.iter().map(|x| Some(x.job.clone())).collect()),
            s(e.iter().map(|x| Some(x.op.clone())).collect()),
            s(e.iter().map(|x| x.call.clone()).collect()),
            s(e.iter().map(|x| x.row_id.clone()).collect()),
            Arc::new(UInt32Array::from(
                e.iter().map(|x| x.attempts).collect::<Vec<_>>(),
            )),
            s(e.iter().map(|x| Some(x.error_type.clone())).collect()),
            s(e.iter().map(|x| Some(x.message.clone())).collect()),
            s(hashes.into_iter().map(Some).collect()),
            t(e.iter().map(|x| Some(x.time)).collect()),
        ],
    )
    .map_err(Error::storage)
}

fn logs_batch(l: &[LogEvent]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("job", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("worker", DataType::Utf8, true),
        Field::new("process", DataType::Utf8, true),
        Field::new("time", ts(), true),
        Field::new("stream", DataType::Utf8, true),
        Field::new("line", DataType::Utf8, true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            s(l.iter().map(|x| Some(x.job.clone())).collect()),
            s(l.iter().map(|x| Some(x.op.clone())).collect()),
            s(l.iter().map(|x| Some(x.worker.clone())).collect()),
            s(l.iter().map(|x| Some(x.process.clone())).collect()),
            t(l.iter().map(|x| Some(x.time)).collect()),
            s(l.iter().map(|x| Some(x.stream.clone())).collect()),
            s(l.iter().map(|x| Some(x.line.clone())).collect()),
        ],
    )
    .map_err(Error::storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tracebacks_stored_once() {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Arc::new(Tables::new(store));
        let w = SystemWriter::new(tables.clone(), None);
        for i in 0..3 {
            w.error(ErrorEvent {
                job: "j".into(),
                op: "o".into(),
                call: None,
                row_id: Some(format!("r{i}")),
                attempts: 3,
                error_type: "ValueError".into(),
                message: "bad".into(),
                traceback: "same tb".into(),
                time: 0,
            });
        }
        w.flush().await.unwrap();
        let tb = tables.latest("fg.tracebacks").await.unwrap().unwrap();
        assert_eq!(tb.count_rows(None).await.unwrap(), 1);
        let er = tables.latest("fg.errors").await.unwrap().unwrap();
        assert_eq!(er.count_rows(None).await.unwrap(), 3);
    }
}
