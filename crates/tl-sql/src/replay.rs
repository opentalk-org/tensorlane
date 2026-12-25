//! A CTE can make DataFusion scan the same ordered input multiple times.
//! Keep just the lag between consumers, charged to the query memory pool.
//! A single scan takes the original stream and bypasses the queue entirely.
//! Batches are cut to the union of all readers' projections before queueing,
//! so a column no reader uses is released as soon as its batch arrives.
use super::input::Input;
use arrow_array::RecordBatch;
use datafusion::execution::{
    TaskContext,
    memory_pool::{MemoryConsumer, MemoryReservation},
};
use futures::{StreamExt, TryStreamExt, lock::Mutex, stream};
use std::{collections::VecDeque, sync::Arc};
use tl_core::{Result, invalid, runtime};

pub(super) struct Pipeline {
    input: Option<Input>,
    readers: usize,
    // Sorted, distinct input ordinals that at least one reader projects.
    columns: Vec<usize>,
    replay: Option<Arc<Mutex<Replay>>>,
}
struct Replay {
    input: Input,
    memory: MemoryReservation,
    readers: usize,
    start: u64,
    queue: VecDeque<(RecordBatch, usize, usize)>,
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
            self.replay = Some(Arc::new(Mutex::new(Replay {
                input: input.fuse().boxed(),
                memory,
                readers: self.readers,
                start: 0,
                queue: VecDeque::new(),
            })));
        }
        let source = self.replay.clone().ok_or_else(|| invalid("SQL input already consumed"))?;
        let replayed = stream::try_unfold((source, 0u64), |(source, index)| async move {
            let item = source.lock().await.read(index).await?;
            Ok(item.map(|batch| (batch, (source, index + 1))))
        });
        Ok((replayed.boxed(), columns))
    }
}
impl Replay {
    async fn read(&mut self, index: u64) -> Result<Option<RecordBatch>> {
        let offset = usize::try_from(index - self.start).map_err(runtime)?;
        if offset == self.queue.len() {
            let Some(batch) = self.input.try_next().await? else { return Ok(None) };
            let bytes = batch.get_array_memory_size() + std::mem::size_of::<(RecordBatch, usize, usize)>();
            self.memory.try_grow(bytes).map_err(runtime)?;
            self.queue.push_back((batch, self.readers, bytes));
        }
        let (batch, remaining, bytes) = &mut self.queue[offset];
        *remaining -= 1;
        if *remaining == 0 {
            self.memory.shrink(*bytes);
            self.start += 1;
            return Ok(self.queue.pop_front().map(|(batch, _, _)| batch));
        }
        Ok(Some(batch.clone()))
    }
}
