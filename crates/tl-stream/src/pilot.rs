//! Deferred-commit cold-start pilot sampling for `PersistMode::Auto`.
//! Samples two non-overlapping windows strictly after live-consumer forwarding
//! and strictly before block encoding so live consumers never stall and a
//! dropped stage never uploads a single byte to object storage.
use arrow_array::RecordBatch;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tl_columns::visible_blobs;
use tl_core::{Error, Result, Set};
use tl_pack::WorkerBlobs;
use tl_run::{CostPricing, CostSample};

pub(crate) const WINDOW_ROWS: u64 = 32;
pub(crate) const WINDOW_INLINE_BYTES: u64 = 16 << 20;
pub(crate) const WINDOW_BLOB_BYTES: u64 = 64 << 20;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum PilotDecision {
    Store,
    Drop([CostSample; 2]),
}

enum PilotState {
    Window1,
    Window2(CostSample),
    Locked(PilotDecision),
}

pub(crate) struct AutoPilot {
    pricing: CostPricing,
    state: PilotState,
    buffer: Vec<RecordBatch>,
    win_start: Instant,
    win_wait_start_ns: u64,
    win_rows: u64,
    win_inline_bytes: u64,
    win_blob_bytes: u64,
    win_rows_cached: u64,
    total_own_blob_bytes: u64,
}

impl AutoPilot {
    pub(crate) fn new(pricing: CostPricing, now: Instant, wait_ns: u64) -> Self {
        Self {
            pricing,
            state: PilotState::Window1,
            buffer: Vec::new(),
            win_start: now,
            win_wait_start_ns: wait_ns,
            win_rows: 0,
            win_inline_bytes: 0,
            win_blob_bytes: 0,
            win_rows_cached: 0,
            total_own_blob_bytes: 0,
        }
    }

    pub(crate) fn decision(&self) -> Option<PilotDecision> {
        match self.state {
            PilotState::Locked(d) => Some(d),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn own_blob_bytes(&self) -> u64 {
        self.total_own_blob_bytes
    }

    pub(crate) fn remaining_rows(&self) -> u64 {
        WINDOW_ROWS.saturating_sub(self.win_rows)
    }

    pub(crate) fn interpolate(
        &self,
        now: Instant,
        wait_ns: u64,
        take: usize,
        total: usize,
    ) -> (Instant, u64) {
        let elapsed = now.saturating_duration_since(self.win_start).as_nanos();
        let waited = wait_ns.saturating_sub(self.win_wait_start_ns) as u128;
        let part_elapsed = ((elapsed * take as u128) / total as u128).min(u64::MAX as u128) as u64;
        let part_waited = ((waited * take as u128) / total as u128).min(u64::MAX as u128) as u64;
        (
            self.win_start + std::time::Duration::from_nanos(part_elapsed),
            self.win_wait_start_ns.saturating_add(part_waited),
        )
    }

    /// Observe one batch during the pilot phase. Returns `Some((decision, buffered))`
    /// on the exact batch that locks the decision; `None` while still sampling
    /// (or if already locked).
    pub(crate) fn observe(
        &mut self,
        batch: RecordBatch,
        own_blob_bytes: u64,
        rows_cached: u64,
        now: Instant,
        wait_ns: u64,
    ) -> Option<(PilotDecision, Vec<RecordBatch>)> {
        self.total_own_blob_bytes = self.total_own_blob_bytes.saturating_add(own_blob_bytes);
        if matches!(self.state, PilotState::Locked(_)) {
            return None;
        }
        let inline_bytes = tl_columns::visible_bytes(&batch) as u64;
        self.win_rows = self.win_rows.saturating_add(batch.num_rows() as u64);
        self.win_inline_bytes = self.win_inline_bytes.saturating_add(inline_bytes);
        self.win_blob_bytes = self.win_blob_bytes.saturating_add(own_blob_bytes);
        self.win_rows_cached = self.win_rows_cached.saturating_add(rows_cached);
        self.buffer.push(batch);

        if self.win_rows < WINDOW_ROWS
            && self.win_inline_bytes < WINDOW_INLINE_BYTES
            && self.win_blob_bytes < WINDOW_BLOB_BYTES
        {
            return None;
        }

        let elapsed_ns =
            now.saturating_duration_since(self.win_start).as_nanos().min(u64::MAX as u128) as u64;
        let waited_ns = wait_ns.saturating_sub(self.win_wait_start_ns);
        let compute_ns = elapsed_ns.saturating_sub(waited_ns);
        let sample = CostSample {
            rows: self.win_rows,
            rows_cached: self.win_rows_cached,
            worker_s: compute_ns as f64 / 1e9,
            bytes: self.win_inline_bytes.saturating_add(self.win_blob_bytes),
            usd: 0.0,
            upload_s: 0.0,
            upload_bytes: 0,
        };
        let drop = !self.pricing.should_store(&sample);
        match self.state {
            PilotState::Window1 => {
                if !drop {
                    self.state = PilotState::Locked(PilotDecision::Store);
                    return Some((PilotDecision::Store, std::mem::take(&mut self.buffer)));
                }
                self.state = PilotState::Window2(sample);
                self.win_start = now;
                self.win_wait_start_ns = wait_ns;
                self.win_rows = 0;
                self.win_inline_bytes = 0;
                self.win_blob_bytes = 0;
                self.win_rows_cached = 0;
                None
            }
            PilotState::Window2(first) => {
                let decision = if drop { PilotDecision::Drop([first, sample]) } else { PilotDecision::Store };
                self.state = PilotState::Locked(decision);
                Some((decision, std::mem::take(&mut self.buffer)))
            }
            PilotState::Locked(_) => None,
        }
    }

    /// Flush any buffered pilot batches on stream EOF. If fewer than two
    /// windows completed, conservatively lock to `Store`.
    pub(crate) fn finish(&mut self) -> Option<(PilotDecision, Vec<RecordBatch>)> {
        if matches!(self.state, PilotState::Locked(_)) {
            return None;
        }
        self.state = PilotState::Locked(PilotDecision::Store);
        Some((PilotDecision::Store, std::mem::take(&mut self.buffer)))
    }
}

pub(crate) fn count_own_blobs(
    batch: &RecordBatch,
    lookup: impl Fn(&[u8; 52]) -> Result<Option<u64>>,
    seen: &mut Set<[u8; 52]>,
) -> Result<u64> {
    let mut total = 0u64;
    for bytes in batch.columns().iter().flat_map(visible_blobs) {
        let d: [u8; 52] = bytes.try_into().map_err(|_| Error::PlanStale)?;
        if seen.insert(d)
            && let Some(len) = lookup(&d)?
        {
            total = total.saturating_add(len);
        }
    }
    Ok(total)
}

pub struct PilotHooks<'a, FWait, FDrop> {
    pub pricing: CostPricing,
    pub blob_temp: Arc<AtomicBool>,
    pub wait_ns: FWait,
    pub on_drop: FDrop,
    pub blobs: Option<WorkerBlobs<'a>>,
}

/// Drive a stream through `AutoPilot`, invoking `on_drop` before yielding the
/// first batch on `Drop` or flipping `blob_temp = false` and promoting pilot
/// blobs before yielding the first batch on `Store`.
pub fn drive_pilot<'a, S, FWait, FDrop, FDropFut>(
    batches: S,
    hooks: PilotHooks<'a, FWait, FDrop>,
) -> BoxStream<'a, Result<RecordBatch>>
where
    S: Stream<Item = Result<RecordBatch>> + Send + 'a,
    FWait: Fn() -> u64 + Send + 'a,
    FDrop: FnMut([CostSample; 2]) -> FDropFut + Send + 'a,
    FDropFut: Future<Output = Result<()>> + Send + 'a,
{
    let pilot = AutoPilot::new(hooks.pricing, Instant::now(), (hooks.wait_ns)());
    let state = (
        batches.boxed(),
        pilot,
        hooks.blob_temp,
        hooks.wait_ns,
        hooks.on_drop,
        hooks.blobs,
        Set::<[u8; 52]>::new(),
        std::collections::VecDeque::<RecordBatch>::new(),
        false,
    );
    stream::try_unfold(
        state,
        |(
            mut stream,
            mut pilot,
            blob_temp,
            wait_ns,
            mut on_drop,
            mut blobs,
            mut seen,
            mut ready,
            mut done,
        )| async move {
            loop {
                if let Some(batch) = ready.pop_front() {
                    return Ok(Some((
                        batch,
                        (stream, pilot, blob_temp, wait_ns, on_drop, blobs, seen, ready, done),
                    )));
                }
                if done {
                    return Ok(None);
                }
                match stream.try_next().await? {
                    Some(batch) => {
                        if pilot.decision().is_some() {
                            ready.push_back(batch);
                            continue;
                        }
                        let batch_now = Instant::now();
                        let batch_wait = wait_ns();
                        let mut rem = Some(batch);
                        while let Some(mut part) = rem.take() {
                            if let Some(decision) = pilot.decision() {
                                if decision == PilotDecision::Store
                                    && let Some(worker) = &mut blobs
                                {
                                    worker.promote_batch(&mut part).await?;
                                }
                                ready.push_back(part);
                                continue;
                            }
                            let need = pilot.remaining_rows() as usize;
                            let total = part.num_rows();
                            let (head, end_now, end_wait) = if need > 0 && total > need {
                                rem = Some(part.slice(need, total - need));
                                let (t, w) = pilot.interpolate(batch_now, batch_wait, need, total);
                                (part.slice(0, need), t, w)
                            } else {
                                (part, batch_now, batch_wait)
                            };
                            let blob_bytes = match &blobs {
                                Some(worker) => {
                                    count_own_blobs(&head, |d| worker.own_blob_size(d), &mut seen)?
                                }
                                None => 0,
                            };
                            if let Some((decision, buffered)) =
                                pilot.observe(head, blob_bytes, 0, end_now, end_wait)
                            {
                                match decision {
                                    PilotDecision::Drop(samples) => {
                                        on_drop(samples).await?;
                                        ready.extend(buffered);
                                    }
                                    PilotDecision::Store => {
                                        blob_temp.store(false, Ordering::Release);
                                        for mut item in buffered {
                                            if let Some(worker) = &mut blobs {
                                                worker.promote_batch(&mut item).await?;
                                            }
                                            ready.push_back(item);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    None => {
                        done = true;
                        if let Some((PilotDecision::Store, buffered)) = pilot.finish() {
                            blob_temp.store(false, Ordering::Release);
                            for mut item in buffered {
                                if let Some(worker) = &mut blobs {
                                    worker.promote_batch(&mut item).await?;
                                }
                                ready.push_back(item);
                            }
                        }
                    }
                }
            }
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests;
