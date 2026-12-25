//! A page without a hit has nothing to splice: stream every row as the worker
//! emits it (docs: deliver values immediately) and fill the index from a copy.
use super::{Binding, KEY_BYTES, Output, Reuse, Streams, WorkerCall, helpers, keys::PageKeys, remap_gaps};
use arrow_array::RecordBatch;
use arrow_select::concat::concat_batches;
use std::sync::Arc;
use tl_core::{Error, Result, runtime};

/// Forward every emission at once, keeping a copy for the index fill, so
/// value reuse never withholds a live row that had no hit. A variable-width
/// result keeps at most `budget` bytes: past it the page is not filled, as in
/// `scatter::Scatter`, so a page of large strings or lists stays bounded.
struct Tee<'o, O> {
    inner: &'o mut O,
    kept: Option<Vec<RecordBatch>>,
    budget: Option<usize>,
}

impl<O: Output> Output for Tee<'_, O> {
    fn consumed(&mut self) -> Option<&mut Option<tl_work::IteratorPositions>> {
        self.inner.consumed()
    }
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.inner.missing()
    }
    async fn emit(&mut self, item: crate::Emission) -> Result<()> {
        if let Some(kept) = &mut self.kept
            && item.batch.num_rows() > 0
        {
            let left = self.budget.map(|b| b.checked_sub(item.batch.get_array_memory_size()));
            match left {
                Some(None) => self.kept = None,
                Some(Some(left)) => {
                    self.budget = Some(left);
                    kept.push(item.batch.clone());
                }
                None => kept.push(item.batch.clone()),
            }
        }
        self.inner.emit(item).await
    }
}

pub(super) struct Page<'k> {
    pub(super) keys: &'k PageKeys,
    pub(super) rows: usize,
    pub(super) offset: usize,
    pub(super) fill: bool,
    pub(super) op_key: Option<String>,
}

impl Reuse {
    pub(super) async fn stream(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: super::Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        inputs: &impl Streams,
        page: Page<'_>,
    ) -> Result<(usize, usize, Option<Error>)> {
        let Page { keys, rows, offset, fill, op_key } = page;
        let prev_gaps = output.missing().map_or(0, |m| m.len());
        let budget = self.dynamic.then_some(KEY_BYTES);
        let mut tee = Tee { inner: output, kept: fill.then(Vec::new), budget };
        let base = self.base + offset as u64;
        let sink = &mut super::legs::join(&self.legs, &mut tee);
        let err = binding.projected(batches).invoke_at(worker, sink, base).await.map(|_| ()).err();
        let kept = tee.kept.take();
        remap_gaps(output.missing(), prev_gaps, offset)?;
        if err.is_some() {
            return Ok((rows, 0, err));
        }
        self.cost.record(rows, worker.compute_sample());
        if !fill {
            self.cache.clear();
            return Ok((rows, 0, None));
        }
        let fresh = match kept.as_deref() {
            None | Some([]) => None,
            Some([one]) => Some(one.clone()),
            Some(all) => Some(concat_batches(&all[0].schema(), all).map_err(runtime)?),
        };
        // A row map emits exactly one row per input, so rows align to keys.
        if let Some(fresh) = fresh
            && fresh.num_rows() == rows
        {
            let all: Vec<usize> = (0..keys.unique.len()).collect();
            let key = op_key.as_deref();
            helpers::store_batch(self, &keys.unique, &keys.first, &all, &fresh, false, key, inputs).await?;
        }
        Ok((rows, 0, None))
    }
}
