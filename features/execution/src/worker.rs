//! The node runtime's view of worker processes. A `WorkerPool` hides the transport: in test
//! mode it is a direct call into the in-process Python worker; with process workers the same
//! requests travel as FGP `Batch` / `Result` / `Yield` / `Return` messages.

use std::sync::Arc;

use arrow::array::RecordBatch;
use fg_core::Result;
use futures::future::BoxFuture;

/// One failed row (or call) after all its attempts.
#[derive(Clone, Debug)]
pub struct RowError {
    /// Index of the row in the request batch (0 for a call).
    pub row: u32,
    pub attempt: u32,
    pub error_type: String,
    pub message: String,
    pub traceback: String,
    /// The worker reported running out of memory: the batch is split and retried.
    pub out_of_memory: bool,
}

#[derive(Clone, Debug)]
pub struct LogLine {
    pub stream: String,
    pub line: String,
}

/// Rows for a per-row call: one column per parameter that reads the row (named by the
/// parameter; a `Rows` parameter is a struct of the row's user columns).
#[derive(Clone)]
pub struct RowsRequest {
    pub job_id: String,
    pub node: String,
    pub op: String,
    pub input: RecordBatch,
    /// Stream parameters of a per-row op, read in full for each row.
    pub streams: Option<Arc<dyn StreamFeed>>,
    /// Leading `_id` segments that name writers, before a row's root (`root_skip`).
    pub root_skip: usize,
}

/// The writer segments that start the `_id`s of the rows a per-row call reads: 1 when it
/// reads a table with writers, else 0.
pub fn root_skip(graph: &fg_protocol::GraphSpec, node: &str) -> usize {
    use fg_protocol::{ArgValue, NodeKind, TableSource};
    let Some(NodeKind::Call {
        args, row_table, ..
    }) = graph.nodes.iter().find(|n| n.id == node).map(|n| &n.kind)
    else {
        return 0;
    };
    let table = row_table.as_deref().or_else(|| {
        args.iter().find_map(|a| match &a.value {
            ArgValue::Column { table, .. } => Some(table.as_str()),
            _ => None,
        })
    });
    table.and_then(|t| graph.table(t)).map_or(0, |t| {
        usize::from(matches!(t.source, TableSource::Writers { .. }))
    })
}

/// Results of a 1→1 call: column `value`, one row per input row (failed rows are null and
/// listed in `errors`).
#[derive(Clone, Debug)]
pub struct RowsResponse {
    pub values: RecordBatch,
    pub errors: Vec<RowError>,
    pub logs: Vec<LogLine>,
    pub worker: String,
    /// How long the worker took, from sending the batch to its reply: not the wait for a
    /// free process.
    pub compute: std::time::Duration,
    /// Of `compute`, the time the worker reported spending on the batch; the rest is
    /// transfer. `None` when a worker does not report it.
    pub in_worker: Option<std::time::Duration>,
}

/// Yielded records. Columns: `__fg_row` (UInt32: input row index; 0 for sources),
/// `__fg_index` (UInt32: yield index within that row's call), `__fg_idval` (Utf8: the
/// record's `key` field, if any), `type` (Utf8: the record's type), then the record fields.
#[derive(Clone, Debug)]
pub struct YieldChunk {
    pub rows: RecordBatch,
    pub errors: Vec<RowError>,
    pub logs: Vec<LogLine>,
}

/// Rows of a running call's stream parameters (the `Read` / `Rows` messages). Each pass is
/// numbered by the worker: `iter()` over a parameter starts the next pass at offset 0.
pub trait StreamFeed: Send + Sync {
    /// Rows of `param` from `offset` in `pass`, in table order; `None` at the end of the pass.
    fn read(
        &self,
        param: &str,
        pass: u64,
        offset: u64,
    ) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
}

/// Where a stream parameter starts: a resumed call continues a pass at an offset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamStart {
    pub param: String,
    pub pass: u64,
    pub offset: u64,
}

/// A call that reads whole streams (N→M, N→1), a value call, or a per-row call with a
/// live stream inside a feedback loop.
pub struct StreamRequest {
    pub job_id: String,
    pub node: String,
    pub op: String,
    pub call_id: String,
    /// The worker seeds the call's RNGs with this (from its call key).
    pub seed: u64,
    /// The row a per-row call runs on (one column per parameter, as in `RowsRequest`).
    pub row: Option<RecordBatch>,
    /// Values of `Value` arguments: one row, one column per parameter.
    pub values: Option<RecordBatch>,
    /// The `resume=` argument's replacement: one row, column `value` (design §5).
    pub resume: Option<RecordBatch>,
    pub starts: Vec<StreamStart>,
    pub feed: Arc<dyn StreamFeed>,
    /// DDP rank and group size (1 without a group).
    pub rank: u32,
    pub ranks: u32,
    /// The process of a `by=` op's worker that runs this bucket's call (0 without `by=`).
    pub partition: u32,
}

/// A running generator call with no table input (a source).
pub trait SourceCall: Send {
    /// The next yields, `None` when the generator finished.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<YieldChunk>>>;
    /// The return value (column `value`, one row) after `next` returned `None`.
    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    /// Stop early (`limit=`, cancel).
    fn close(&mut self) -> BoxFuture<'_, ()>;
    /// Stop the call by ending the process that runs it (a DDP group restarts as a whole:
    /// a rank blocked in a collective never returns otherwise). In-process: `close`.
    fn abort(&mut self) -> BoxFuture<'_, ()> {
        self.close()
    }
}

/// A running call that reads streams. `next` yields chunks whose rows carry `__fg_cursor`
/// (JSON of the read positions when the value was yielded).
pub trait StreamCall: Send {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>>;
    /// The return value (column `value`, one row) after `next` returned `None`.
    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    fn close(&mut self) -> BoxFuture<'_, ()>;
    /// Stop the call by ending the process that runs it (a DDP group restarts as a whole:
    /// a rank blocked in a collective never returns otherwise). In-process: `close`.
    fn abort(&mut self) -> BoxFuture<'_, ()> {
        self.close()
    }
}

#[derive(Clone, Debug)]
pub struct StreamChunk {
    pub chunk: YieldChunk,
    /// Read positions when the chunk ended, JSON `{"positions": [...], "row": <_id>}`:
    /// `row` is the stream row the function was processing, so a failure names its row.
    pub positions: Option<String>,
}

pub trait WorkerPool: Send + Sync {
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>>;
    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>>;
    /// `Batch(cost=fn)`: the cost of each row, the function called by the worker over the
    /// whole request.
    fn call_costs(&self, req: RowsRequest) -> BoxFuture<'_, Result<Vec<f64>>> {
        Box::pin(async move {
            Err(fg_core::Error::Worker(format!(
                "op {}: this worker cannot evaluate Batch(cost=<function>)",
                req.op
            )))
        })
    }
    /// `seed`: the call's RNG seed (from its call key).
    fn start_source(
        &self,
        job_id: &str,
        node: &str,
        op: &str,
        call_id: &str,
        seed: u64,
    ) -> BoxFuture<'_, Result<Box<dyn SourceCall>>>;
    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    /// The code version a worker in another language declared for `op` in its `Hello`;
    /// it joins the op's key (design §3.8). Python ops have none: their code is in the key.
    fn code_version(&self, _op: &str) -> Result<Option<String>> {
        Ok(None)
    }
    /// Put the blobs `hashes` that a batch of `op` opens in the disk cache, all at once: its
    /// worker opening them one by one would wait one store round trip after another.
    fn fetch_blobs<'a>(
        &'a self,
        _op: &'a str,
        blobs: &'a fg_store::BlobStore,
        hashes: &'a [String],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(blobs.fetch_many(hashes))
    }
    /// GPU handles (`fg_protocol::HANDLES` columns) no reader will open, sent back to the
    /// worker process that exported them, which releases them. Only process workers export.
    fn discard(&self, producer: &str, handles: arrow::array::ArrayRef) -> BoxFuture<'_, ()> {
        let _ = (producer, handles);
        Box::pin(async {})
    }
}
