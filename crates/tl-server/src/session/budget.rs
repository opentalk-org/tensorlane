//! What a limited token gets for one query: at most so many rows and bytes,
//! and the files in them. A larger answer fails and is never cut short.
use crate::identity::{Files, Keys};
use arrow_array::{Array, RecordBatch};
use arrow_ipc::reader::StreamDecoder;
use bytes::Bytes;
use std::sync::Arc;
use tl_coord::QueryResult;
use tl_core::{Result, Set, invalid, runtime};
use tl_run::Caller;

pub(crate) struct Budget {
    caller: Caller,
    files: Arc<Files>,
    computed: Option<Set<String>>,
    rows: Option<u64>,
    bytes: Option<u64>,
    /// Frames of a hosted query, decoded only to be counted.
    frames: StreamDecoder,
}

impl Budget {
    pub(super) fn of<T>(caller: &Caller, keys: &Keys, result: &QueryResult<T>) -> Self {
        let limits = caller.scope.limits;
        Budget {
            caller: caller.clone(),
            files: keys.files.clone(),
            computed: result.computed.clone(),
            rows: limits.rows,
            bytes: limits.bytes,
            frames: Default::default(),
        }
    }

    fn free(&self) -> bool {
        (self.rows, self.bytes) == (None, None) && self.caller.scope.reads_all()
    }

    pub(super) fn batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.free() {
            return Ok(());
        }
        spend(&mut self.rows, "rows", || Ok(batch.num_rows()))?;
        spend(&mut self.bytes, "bytes", || {
            let sizes = batch.columns().iter().map(|column| column.to_data().get_slice_memory_size());
            sizes.sum::<std::result::Result<usize, _>>().map_err(runtime)
        })?;
        if let Some(computed) = &self.computed {
            self.files.answered(&self.caller, batch, computed);
        }
        Ok(())
    }

    pub(crate) fn frame(&mut self, frame: Bytes) -> Result<()> {
        if self.free() {
            return Ok(());
        }
        let mut input = frame.into();
        while let Some(batch) = self.frames.decode(&mut input).map_err(runtime)? {
            self.batch(&batch)?;
        }
        Ok(())
    }
}

fn spend(left: &mut Option<u64>, of: &str, used: impl FnOnce() -> Result<usize>) -> Result<()> {
    let Some(left) = left else { return Ok(()) };
    *left = left
        .checked_sub(used()? as u64)
        .ok_or_else(|| invalid(format!("the answer has more {of} than this token allows; ask for less")))?;
    Ok(())
}
