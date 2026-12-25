//! Durable promotion of worker-produced values. Frames that are already waiting are promoted as
//! one group, so their values share packs instead of costing a request per emission
//! (storage.md: "avoid a file per key, call or emission"). Gathering never waits for a frame
//! that is not ready yet, so a short tail is flushed promptly.
use super::*;
use futures::{FutureExt, Stream, stream::BoxStream};
use std::collections::VecDeque;
use tl_graph::Schema;

/// Frames promoted together at most, and their total in-memory size.
const GROUP_FRAMES: usize = 64;
const GROUP_BYTES: usize = 64 << 20;

/// Stream state: pending output, a deferred error and whether the source ended.
struct Gathered<T> {
    queue: VecDeque<T>,
    error: Option<Error>,
    finished: bool,
}

impl<T> Gathered<T> {
    fn new() -> Self {
        Self { queue: VecDeque::new(), error: None, finished: false }
    }

    /// Next item to emit, or `None` when a new group must be gathered.
    fn next(&mut self) -> Option<Result<Option<T>>> {
        if let Some(item) = self.queue.pop_front() {
            return Some(Ok(Some(item)));
        }
        if let Some(error) = self.error.take() {
            return Some(Err(error));
        }
        self.finished.then_some(Ok(None))
    }

    /// Awaits one item, then takes every item already ready within the group bounds. An error
    /// of a later item is emitted after the earlier items, never in place of them.
    async fn gather(
        &mut self,
        source: &mut BoxStream<'_, Result<T>>,
        size: impl Fn(&T) -> usize,
    ) -> Result<Vec<T>> {
        let Some(first) = source.try_next().await? else {
            self.finished = true;
            return Ok(Vec::new());
        };
        let mut bytes = size(&first);
        let mut group = vec![first];
        while group.len() < GROUP_FRAMES && bytes < GROUP_BYTES {
            match source.try_next().now_or_never() {
                None => break,
                Some(Ok(Some(item))) => {
                    bytes += size(&item);
                    group.push(item);
                }
                Some(Ok(None)) => {
                    self.finished = true;
                    break;
                }
                Some(Err(error)) => {
                    self.error = Some(error);
                    self.finished = true;
                    break;
                }
            }
        }
        Ok(group)
    }
}

impl<'a> WorkerBlobs<'a> {
    /// Uploads the values `batches` reference, packed together, before any of them is released.
    pub(crate) async fn promote<'x>(
        &mut self,
        batches: impl IntoIterator<Item = &'x mut RecordBatch>,
    ) -> Result<()> {
        if self.is_temp() {
            return Ok(());
        }
        let Some(pool) = self.pool.clone() else { return Ok(()) };
        let mut items = Map::new();
        for batch in batches {
            pool.inline(batch)?;
            for bytes in batch.columns().iter().flat_map(visible_blobs) {
                let d: Descriptor = bytes.try_into().map_err(|_| Error::PlanStale)?;
                if !self.allowed.contains(&d)
                    && let Some(item) = pool.lookup(&d)?
                {
                    items.insert(d, item);
                }
            }
        }
        // Acquire in digest order across the whole group. Sibling consumers can reference
        // the same files in opposite orders. Release the group only after durable upload.
        let mut pending: Vec<tokio::sync::MutexGuard<'_, bool>> = Vec::new();
        for (d, item) in &items {
            let mut done = item.durable.lock().await;
            if *done && matches!(&self.transfer, Transfer::Local(_)) {
                continue;
            }
            let len = u64::from_le_bytes(d[44..].try_into().unwrap());
            let bytes = match &item.value {
                Data::Memory(data) => data.clone(),
                Data::Joined(..) => pool.read(d, 0..len).await?.ok_or(Error::PlanStale)?,
                Data::File(file, ram) if *ram != 0 => {
                    if &self.file_inner(file.reopen().map_err(runtime)?, len, *ram, false).await? != d {
                        return Err(Error::PlanStale);
                    }
                    *done = true;
                    continue;
                }
                Data::File(file, _) => {
                    let mut file = file.reopen().map_err(runtime)?;
                    tokio::task::spawn_blocking(move || {
                        let mut bytes = vec![0; len as usize];
                        file.read_exact(&mut bytes).map_err(runtime)?;
                        Ok::<_, Error>(Bytes::from(bytes))
                    })
                    .await
                    .map_err(runtime)??
                }
            };
            if &tl_columns::blob_descriptor(&bytes) != d {
                return Err(Error::PlanStale);
            }
            if self.pending.len() >= 4096
                || self.bytes + bytes.len() > crate::blobs::PACK_BYTES
                || bytes.len() > crate::blobs::PACKED_BYTES
            {
                self.flush().await?;
                for mut guard in pending.drain(..) {
                    *guard = true;
                }
            }
            self.register(*d)?;
            self.bytes += bytes.len();
            let standalone = bytes.len() > crate::blobs::PACKED_BYTES;
            self.pending.push(bytes);
            if standalone {
                self.flush().await?;
                *done = true;
            } else {
                pending.push(done);
            }
        }
        self.flush().await?;
        for mut guard in pending {
            *guard = true;
        }
        Ok(())
    }

    pub fn promoting_frames<'b>(
        self,
        frames: impl Stream<Item = Result<crate::OutputFrame>> + Send + 'b,
    ) -> BoxStream<'b, Result<crate::OutputFrame>>
    where
        'a: 'b,
    {
        if self.pool.is_none() {
            return frames.boxed();
        }
        let size = |frame: &crate::OutputFrame| match frame {
            crate::OutputFrame::Batch { batch, .. } => batch.get_array_memory_size(),
            _ => 0,
        };
        stream::try_unfold(
            (self, frames.boxed(), Map::<String, Set<_>>::new(), Gathered::new()),
            move |(mut worker, mut frames, mut sent, mut state)| async move {
                loop {
                    if let Some(next) = state.next() {
                        return Ok(next?.map(|frame| (frame, (worker, frames, sent, state))));
                    }
                    let mut group = state.gather(&mut frames, size).await?;
                    worker
                        .promote(group.iter_mut().filter_map(|frame| match frame {
                            crate::OutputFrame::Batch { batch, .. } => Some(batch),
                            _ => None,
                        }))
                        .await?;
                    for frame in &group {
                        if let crate::OutputFrame::Batch { batch, port, .. } = frame
                            && worker.share.contains(port)
                        {
                            worker.share(port, batch, sent.entry(port.clone()).or_default()).await?;
                        }
                    }
                    state.queue.extend(group);
                }
            },
        )
        .boxed()
    }

    pub fn promoting<'b>(
        self,
        batches: impl Stream<Item = Result<RecordBatch>> + Send + 'b,
        file: Option<&'b Schema>,
    ) -> BoxStream<'b, Result<RecordBatch>>
    where
        'a: 'b,
    {
        let file = file.filter(|schema| schema.iter().any(|f| f.ty.contains_blob()));
        if self.pool.is_none() && file.is_none() {
            return batches.boxed();
        }
        stream::try_unfold(
            (self, batches.boxed(), Set::new(), Gathered::new()),
            move |(mut worker, mut batches, mut sent, mut state)| async move {
                loop {
                    if let Some(next) = state.next() {
                        return Ok(next?.map(|batch| (batch, (worker, batches, sent, state))));
                    }
                    let mut group = state.gather(&mut batches, RecordBatch::get_array_memory_size).await?;
                    if let Some(schema) = file {
                        for batch in &mut group {
                            // External files contain raw Binary values only. Apply
                            // the SDK's recursive layout rule before live delivery.
                            worker.reset();
                            *batch =
                                super::super::upload_blobs(&mut worker, schema, batch.clone(), false).await?;
                            worker.flush().await?;
                        }
                    }
                    worker.promote(group.iter_mut()).await?;
                    if worker.share.contains("") {
                        for batch in &group {
                            worker.share("", batch, &mut sent).await?;
                        }
                    }
                    state.queue.extend(group);
                }
            },
        )
        .boxed()
    }
}
