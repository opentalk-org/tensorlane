//! A CTE can make DataFusion scan the same ordered input multiple times.
//! Keep just the lag between consumers, charged to the query memory pool.
//! A single scan takes the original stream and bypasses the queue entirely.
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
        Self { input: Some(input), readers: 0, replay: None }
    }
    pub fn register(&mut self) {
        self.readers += 1;
    }
    pub fn open(&mut self, ctx: &TaskContext) -> Result<Input> {
        if let Some(input) = self.input.take() {
            if self.readers == 1 {
                return Ok(input);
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
        Ok(stream::try_unfold((source, 0u64), |(source, index)| async move {
            let item = source.lock().await.read(index).await?;
            Ok(item.map(|batch| (batch, (source, index + 1))))
        })
        .boxed())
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
