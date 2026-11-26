//! The node runtime's view of worker processes (spec §7 types); a `WorkerPool` hides the transport.

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use fg_core::{Key, Result};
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
    /// The worker reported running out of memory: the batch is split and retried (spec 7.4).
    pub out_of_memory: bool,
}

#[derive(Clone, Debug)]
pub struct LogLine {
    pub stream: String,
    pub line: String,
}

/// Rows for a per-row call: one column per parameter (a `Rows` parameter: a struct of user columns).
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

/// Writer segments leading the `_id`s a per-row call reads: 1 for a table with writers, else 0.
pub fn root_skip(graph: &fg_protocol::GraphSpec, node: &str) -> usize {
    use fg_protocol::{ArgValue, NodeKind, TableSource};
    let Some(NodeKind::Call {
        args, row_table, ..
    }) = graph.node(node).map(|n| &n.kind)
    else {
        return 0;
    };
    let column = args.iter().find_map(|a| match &a.value {
        ArgValue::Column { table, .. } => Some(table.as_str()),
        _ => None,
    });
    let table = row_table.as_deref().or(column);
    table.and_then(|t| graph.table(t)).map_or(0, |t| {
        usize::from(matches!(t.source, TableSource::Writers { .. }))
    })
}

/// Results of a 1→1 call: column `value`, one row per input row (failed rows null, in `errors`).
#[derive(Clone, Debug)]
pub struct RowsResponse {
    pub values: RecordBatch,
    pub errors: Vec<RowError>,
    pub logs: Vec<LogLine>,
    pub worker: String,
    /// From sending the batch to its reply (not the wait for a free process).
    pub compute: std::time::Duration,
    /// Of `compute`, the time the worker reported on the batch (the rest is transfer).
    pub in_worker: Option<std::time::Duration>,
    /// GPU time of the batch (spec 7.26); 0 without `gpu=`.
    pub gpu_seconds: f64,
}

/// Yielded records: `__fg_row`, `__fg_index` (UInt32), `__fg_idval`, `type` (Utf8), then the record fields.
#[derive(Clone, Debug)]
pub struct YieldChunk {
    pub rows: RecordBatch,
    pub errors: Vec<RowError>,
    pub logs: Vec<LogLine>,
    /// The process (`name@host:pid`) that ran the call.
    pub worker: String,
    /// Sum of the call's `Yield.gpu_seconds` in this chunk (spec 7.26).
    pub gpu_seconds: f64,
}

/// Rows of a running call's stream parameters (`Read` / `Rows`); each `iter()` starts a new pass.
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

/// A stream-reading call (N→M, N→1), a value call, or a per-row call with a live stream in a loop.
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
    /// The `resume=` argument's replacement: one row, column `value`.
    pub resume: Option<RecordBatch>,
    pub starts: Vec<StreamStart>,
    pub feed: Arc<dyn StreamFeed>,
    /// DDP rank and group size (1 without a group).
    pub rank: u32,
    pub ranks: u32,
    /// The process of a `by=` op's worker that runs this bucket's call (0 without `by=`).
    pub partition: u32,
}

/// A running generator call: stream-reading (chunks carry `__fg_cursor`) or a source (`positions: None`).
pub trait StreamCall: Send {
    /// The next yields, `None` when the generator finished.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamChunk>>>;
    /// The return value (column `value`, one row) after `next` returned `None`.
    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    /// Stop early (`limit=`, cancel).
    fn close(&mut self) -> BoxFuture<'_, ()>;
    /// Stop the call by ending its process (a DDP group restarts whole); in-process: `close`.
    fn abort(&mut self) -> BoxFuture<'_, ()> {
        self.close()
    }
}

#[derive(Clone, Debug)]
pub struct StreamChunk {
    pub chunk: YieldChunk,
    /// Read positions at the chunk's end, JSON `{"positions": [...], "row": <_id>}`; None for a source.
    pub positions: Option<String>,
}

pub trait WorkerPool: Send + Sync {
    fn call_rows(&self, req: RowsRequest) -> BoxFuture<'_, Result<RowsResponse>>;
    fn call_expand(&self, req: RowsRequest) -> BoxFuture<'_, Result<YieldChunk>>;
    /// `fg.Batch(cost=<function>)`: each row's cost, run by the worker (spec 3.31 `BatchMode::Costs`).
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
        job: &str,
        node: &str,
        op: &str,
        call_id: &str,
        seed: u64,
    ) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    fn start_stream(&self, req: StreamRequest) -> BoxFuture<'_, Result<Box<dyn StreamCall>>>;
    /// Puts the blobs a batch of `op` opens in the disk cache, all at once.
    fn fetch_blobs<'a>(
        &'a self,
        op: &'a str,
        blobs: &'a fg_store::blobs::Blobs,
        hashes: &'a [Key],
    ) -> BoxFuture<'a, Result<()>>;
    /// CUDA handles no reader will open, sent back to their exporting process (`N/pool.rs:75`).
    fn discard(&self, producer: &str, handles: ArrayRef) -> BoxFuture<'_, ()> {
        let _ = (producer, handles);
        Box::pin(async {})
    }
    // plan gap: spec 7.21 names no caller of `NodeHost::input_ended`; a stage calls this when its input ended.
    fn input_ended(&self, job: &str, op: &str) {
        let _ = (job, op);
    }
    // plan gap: test mode's in-process pool holds no job state; `NodeRuntime::run` hands it each lease.
    // The lease's context also gives test mode its `Blobs` and publisher for the worker
    // requests `value`, `secret`, `put_blob` and `Fetch` (spec 6.47, 7.23). Called once the
    // context exists, before any stage runs.
    fn lease(&self, ctx: &Arc<crate::execution::Ctx>) {
        let _ = ctx;
    }
}
