//! The disposable value index as an executor sees it.
use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use tl_core::Result;

/// One verified computed row to index under an executable.
pub struct ValueEntry {
    pub arg_digest: String,
    pub key_bytes: Vec<u8>,
    pub output: RecordBatch,
}

/// The index as seen by an executor, independent of the object store. A found
/// batch without rows tells that an entry was lost or was too large to keep:
/// the caller computes, and takes no older answer for it either.
pub trait ValueLookup: Send + Sync {
    /// One reply per query: a row is the answer, and `None` means that no
    /// answer was recorded. A batch without rows is an answer that was
    /// recorded and is lost. It is a miss too, and hides any older answer.
    fn probe<'a>(
        &'a self,
        op: &'a str,
        queries: &'a [(String, Vec<u8>)],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>>;
    fn record<'a>(&'a self, op: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>>;
    /// Store entries at once, or fail: none of them may go missing unnoticed.
    fn commit<'a>(&'a self, op: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>>;
    /// At the end of a job: persist rows no result pack carried.
    fn flush(&self) -> BoxFuture<'_, Result<()>>;
    /// Per-row compute cost in ns last remembered for an executable.
    fn measured<'a>(&'a self, op: &'a str) -> BoxFuture<'a, Result<Option<u64>>>;
    fn remember<'a>(&'a self, op: &'a str, ns: u64) -> BoxFuture<'a, Result<()>>;
}
