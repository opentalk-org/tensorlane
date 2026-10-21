//! The node runtime's view of worker processes. A `WorkerPool` hides the transport: in test
//! mode it is a direct call into the in-process Python worker; with process workers the same
//! requests travel as FGP `Batch` / `Result` / `Yield` / `Return` messages.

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
#[derive(Clone, Debug)]
pub struct RowsRequest {
    pub job_id: String,
    pub node: String,
    pub op: String,
    pub input: RecordBatch,
}

/// Results of a 1→1 call: column `value`, one row per input row (failed rows are null and
/// listed in `errors`).
#[derive(Clone, Debug)]
pub struct RowsResponse {
    pub values: RecordBatch,
    pub errors: Vec<RowError>,
    pub logs: Vec<LogLine>,
    pub worker: String,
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

/// A running generator call with no table input (a source).
pub trait SourceCall: Send {
    /// The next yields, `None` when the generator finished.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<YieldChunk>>>;
    /// The return value (column `value`, one row) after `next` returned `None`.
    fn result(&mut self) -> BoxFuture<'_, Result<Option<RecordBatch>>>;
    /// Stop early (`limit=`, cancel).
    fn close(&mut self) -> BoxFuture<'_, ()>;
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
    fn start_source(
        &self,
        job_id: &str,
        node: &str,
        op: &str,
    ) -> BoxFuture<'_, Result<Box<dyn SourceCall>>>;
}
