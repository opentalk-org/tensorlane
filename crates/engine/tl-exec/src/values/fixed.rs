//! A page of fixed-width results with a hit or an in-page alias: call the
//! misses, then gather every row in input order from both sources.
use super::{
    Arc, Binding, Emission, Error, Output, RecordBatch, Result, Reuse, Slots, Streams, UInt32Array,
    WorkerCall, gather, helpers, interleave_record_batch, legs, merge_sparse, runtime, scatter::Splice,
    stream::Page, take_record_batch,
};

impl Reuse {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn fixed(
        &mut self,
        binding: &Arc<Binding<'_>>,
        batches: Slots,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        inputs: &impl Streams,
        page: Page<'_>,
        plan: Splice,
    ) -> Result<(usize, usize, Option<Error>)> {
        let Page { keys, rows, offset, fill, op_key } = page;
        let Splice { prior, order, misses, miss_uids, reused } = plan;
        let accept_gaps = output.missing().is_some();
        let (fresh_opt, call_err, failed_local): (Option<RecordBatch>, Option<Error>, helpers::Failed) =
            if misses.is_empty() {
                (None, None, helpers::Failed::new())
            } else {
                let called = misses.len();
                let selected = if called == rows {
                    batches
                } else {
                    gather(batches, &self.shared, UInt32Array::from(misses.clone()))?
                };
                let mut cells = helpers::cells(accept_gaps);
                let err = binding
                    .projected(selected)
                    .invoke_at(worker, &mut legs::join(&self.legs, &mut cells), self.base + offset as u64)
                    .await
                    .map(|_| ())
                    .err();
                let gaps = std::mem::take(&mut cells.gaps);
                let mut failed_set = helpers::Failed::new();
                if let Some(ref error) = err {
                    if let (Error::Call(_), Some(out_gaps)) = (error, output.missing())
                        && !gaps.is_empty()
                    {
                        failed_set.extend(gaps.into_iter().map(|(pos, msg)| (pos as usize, msg)));
                        out_gaps.extend(helpers::gap_rows(&order, &failed_set, offset)?);
                    } else {
                        return Ok((rows, reused, Some(error.clone())));
                    }
                } else {
                    self.cost.record(called, worker.compute_sample());
                }
                let fresh = if cells.batches.is_empty() { None } else { Some(cells.finish()?) };
                (fresh, err, failed_set)
            };
        if let Some(ref fresh) = fresh_opt
            && fill
            && failed_local.is_empty()
        {
            let compact_fresh = !miss_uids.is_empty() && miss_uids.len() == fresh.num_rows();
            helpers::store_batch(
                self,
                &keys.unique,
                &keys.first,
                &miss_uids,
                fresh,
                compact_fresh,
                op_key.as_deref(),
                inputs,
            )
            .await?;
        }
        let result = if !failed_local.is_empty() {
            let kept = helpers::successes(&order, misses.len(), &failed_local);
            match merge_sparse(fresh_opt.as_ref(), prior.as_ref(), &kept)? {
                Some(b) => b,
                None => return Ok((rows, reused, call_err)),
            }
        } else if misses.is_empty() {
            let idx = UInt32Array::from_iter_values(order.iter().map(|&(_, i)| i as u32));
            take_record_batch(prior.as_ref().ok_or(Error::PlanStale)?, &idx).map_err(runtime)?
        } else {
            let fresh = fresh_opt.ok_or(Error::PlanStale)?;
            if misses.len() == rows {
                fresh
            } else {
                let mut sources = vec![&fresh];
                if let Some(ref old) = prior {
                    sources.push(old);
                }
                interleave_record_batch(&sources, &order).map_err(runtime)?
            }
        };
        if !fill && failed_local.is_empty() {
            self.cache.clear();
        }
        output.emit(Emission { group: None, port: None, parent: None, batch: result }).await?;
        Ok((rows, reused, call_err))
    }
}
