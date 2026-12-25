//! Bridge the driver's independent cursors to the same spool as peer feeds.
use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use tl_core::Result;
use tl_exec::Lag;

struct Slots(tl_stream::LagQueue);

pub(super) fn queue(domains: usize, disk: u64) -> Box<dyn Lag> {
    Box::new(Slots(tl_stream::LagQueue::new(domains, disk)))
}

impl Lag for Slots {
    fn push(&mut self, slot: usize, page: RecordBatch) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.0.push(slot, page))
    }

    fn pop(&mut self, slot: usize) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(self.0.pop(slot))
    }

    fn discard(&mut self, slot: usize) {
        self.0.discard(slot);
    }
}
