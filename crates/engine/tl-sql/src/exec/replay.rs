//! A CTE can make DataFusion scan the same ordered input multiple times.
//! Keep just the lag between consumers, charged to the query memory pool.
//! A single scan takes the original stream and bypasses the queue entirely.
//! Batches are cut to the union of all readers' projections before queueing,
//! so a column no reader uses is released as soon as its batch arrives.
use crate::exec::Input;
use arrow_array::RecordBatch;
use datafusion::execution::{
    TaskContext,
    memory_pool::{MemoryConsumer, MemoryReservation},
};
use futures::{StreamExt, TryStreamExt, lock::Mutex, stream};
use std::{
    collections::VecDeque,
    sync::{Arc, MutexGuard, PoisonError},
};
use tl_core::{Result, invalid, runtime};

pub(crate) struct Pipeline {
    input: Option<Input>,
    readers: usize,
    // Sorted, distinct input ordinals that at least one reader projects.
    columns: Vec<usize>,
    replay: Option<Arc<Shared>>,
}
struct Shared {
    replay: Mutex<Replay>,
    // The next batch of each reader that was dropped. A drop cannot wait for
    // `replay`, which another reader holds while it waits for the input.
    dropped: std::sync::Mutex<Vec<u64>>,
}
struct Replay {
    input: Input,
    memory: MemoryReservation,
    readers: usize,
    start: u64,
    // Each batch with the readers that still need it and its reserved bytes.
    queue: VecDeque<(RecordBatch, usize, usize)>,
}
/// One scan of the input. Dropped early, as by a LIMIT, it needs no more
/// batches, and those it alone held back are released.
struct Reader {
    shared: Arc<Shared>,
    next: u64,
}
impl Pipeline {
    pub fn new(input: Input) -> Self {
        Self { input: Some(input), readers: 0, columns: Vec::new(), replay: None }
    }
    /// Every scan registers during planning, before any reader opens.
    pub fn register(&mut self, columns: &[usize]) {
        self.readers += 1;
        self.columns.extend_from_slice(columns);
        self.columns.sort_unstable();
        self.columns.dedup();
    }
    /// The returned batches hold only the registered union of columns, in
    /// ascending input order; readers remap their own ordinals into it.
    pub fn open(&mut self, ctx: &TaskContext) -> Result<(Input, Vec<usize>)> {
        let columns = self.columns.clone();
        if let Some(input) = self.input.take() {
            let union = columns.clone();
            // An empty union still keeps each batch's row count.
            let input = input
                .map(move |batch| {
                    let batch = batch?;
                    if union.iter().copied().eq(0..batch.num_columns()) {
                        return Ok(batch);
                    }
                    batch.project(&union).map_err(runtime)
                })
                .boxed();
            if self.readers == 1 {
                return Ok((input, columns));
            }
            let memory = MemoryConsumer::new("SQL repeated input").register(ctx.memory_pool());
            let input = input.fuse().boxed();
            let replay = Replay { input, memory, readers: self.readers, start: 0, queue: VecDeque::new() };
            self.replay = Some(Arc::new(Shared { replay: Mutex::new(replay), dropped: Default::default() }));
        }
        let shared = self.replay.clone().ok_or_else(|| invalid("SQL input already consumed"))?;
        let replayed = stream::try_unfold(Reader { shared, next: 0 }, |mut reader| async move {
            Ok(reader.read().await?.map(|batch| (batch, reader)))
        });
        Ok((replayed.boxed(), columns))
    }
}
impl Shared {
    fn dropped(&self) -> MutexGuard<'_, Vec<u64>> {
        self.dropped.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
impl Reader {
    async fn read(&mut self) -> Result<Option<RecordBatch>> {
        let mut replay = self.shared.replay.lock().await;
        replay.release(&mut self.shared.dropped());
        let offset = usize::try_from(self.next - replay.start).map_err(runtime)?;
        if offset == replay.queue.len() {
            let Some(batch) = replay.input.try_next().await? else { return Ok(None) };
            replay.release(&mut self.shared.dropped());
            self.next += 1;
            replay.push(batch.clone())?;
            return Ok(Some(batch));
        }
        self.next += 1;
        let (batch, remaining, _) = &mut replay.queue[offset];
        let batch = batch.clone();
        *remaining -= 1;
        replay.trim();
        Ok(Some(batch))
    }
}
impl Drop for Reader {
    fn drop(&mut self) {
        self.shared.dropped().push(self.next);
        // Whoever holds the lock releases for this reader with its next read.
        if let Some(mut replay) = self.shared.replay.try_lock() {
            replay.release(&mut self.shared.dropped());
        }
    }
}
impl Replay {
    /// Keep a batch that one reader has just taken for all the others.
    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if self.readers == 1 {
            self.start += 1;
            return Ok(());
        }
        let bytes = batch.get_array_memory_size() + size_of::<(RecordBatch, usize, usize)>();
        self.memory.try_grow(bytes).map_err(runtime)?;
        self.queue.push_back((batch, self.readers - 1, bytes));
        Ok(())
    }
    fn release(&mut self, dropped: &mut Vec<u64>) {
        for next in dropped.drain(..) {
            self.readers -= 1;
            for (index, (_, remaining, _)) in (self.start..).zip(&mut self.queue) {
                *remaining -= usize::from(index >= next);
            }
        }
        self.trim();
    }
    /// Readers go in order, so a batch that none needs is at the front.
    fn trim(&mut self) {
        while let Some((_, _, bytes)) = self.queue.pop_front_if(|(_, remaining, _)| *remaining == 0) {
            self.memory.shrink(bytes);
            self.start += 1;
        }
    }
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
