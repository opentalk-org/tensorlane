//! Pack per-port data on the joined worker. Boundaries between parents
//! never force a PUT and independent physical ordering cannot change routing.
use super::*;
use tl_pack::OutputFrame;
use tl_stream::{PortMessage, PortSpan};

#[derive(Default)]
struct Buffer {
    parts: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    index: usize,
    copies: Option<BoxStream<'static, Result<(u64, RecordBatch)>>>,
    next: Option<(u64, RecordBatch)>,
}

impl Buffer {
    async fn copy(&mut self, stream: &Remote<'_>, port: &str, parent: u64, held: &mut usize) -> Result<()> {
        loop {
            let item = if let Some(item) = self.next.take() {
                item
            } else if let Some(copies) = &mut self.copies {
                let Some(item) = copies.try_next().await? else {
                    self.copies = None;
                    return Ok(());
                };
                item
            } else {
                return Ok(());
            };
            if item.0 > parent {
                self.next = Some(item);
                return Ok(());
            }
            self.push(stream, port, item.1, held).await?;
        }
    }

    async fn push(
        &mut self,
        stream: &Remote<'_>,
        port: &str,
        batch: RecordBatch,
        held: &mut usize,
    ) -> Result<()> {
        crate::host_values(&batch)?;
        let mut from = 0;
        while from < batch.num_rows() {
            self.restore(stream, port).await?;
            let width = stream.inputs.widths.get(self.index).copied().unwrap_or(2048);
            if !(1..=2048).contains(&width) {
                return Err(invalid("invalid port block width"));
            }
            let count = (width - self.rows).min(batch.num_rows() - from);
            let part = batch.slice(from, count);
            let size = part.get_array_memory_size();
            *held = held
                .checked_add(size)
                .filter(|n| *n <= 128 << 20)
                .ok_or_else(|| invalid("output bundle exceeds memory grant"))?;
            self.bytes += size;
            self.parts.push(part);
            self.rows += count;
            from += count;
            if self.rows == width {
                *held -= self.bytes;
                self.flush(stream, port).await?;
            }
        }
        Ok(())
    }

    async fn restore(&mut self, stream: &Remote<'_>, port: &str) -> Result<()> {
        // Undo-only blocks have no computed rows on any output port.
        while stream.inputs.widths.get(self.index) == Some(&0) {
            self.flush(stream, port).await?;
        }
        Ok(())
    }

    async fn flush(&mut self, stream: &Remote<'_>, port: &str) -> Result<()> {
        let schema = &stream.task.operation.outputs[port];
        let parts = std::mem::take(&mut self.parts);
        let (info, data) =
            BlockInfo::port(schema, &stream.inputs, port, self.index, parts, stream.files()?).await?;
        let temporary = stream.task.operation.persist == tl_graph::PersistMode::Ephemeral;
        let ranges = info.ranges().map(|(h, r)| (h, data.slice(r))).collect();
        let queued = (!temporary).then(tl_pack::queue_upload);
        let _guard = stream.lane.exchange.lock().await;
        send(stream.lane, Ok(PortMessage::Block(port.to_owned(), info))).await?;
        if !temporary {
            let grant: WriteGrant = receive(stream.lane).await?;
            drop(queued);
            send(stream.lane, Ok(stream.upload(grant, data).await?)).await?;
        }
        stream.cache.publish(stream.run, ranges, stream.inputs.deferred(port)).await?;
        self.rows = 0;
        self.bytes = 0;
        self.index += 1;
        Ok(())
    }
}

pub(super) async fn persist(
    stream: &Remote<'_>,
    frames: impl Stream<Item = Result<OutputFrame>> + Send,
) -> Result<Map<String, PortReceipt>> {
    let mut frames = stream.inputs.publisher(stream.files()?).promoting_frames(frames);
    let mut pending = stream
        .task
        .operation
        .outputs
        .iter()
        .map(|(p, s)| (p.clone(), Buffer { copies: Some(stream.inputs.copies(p, s)), ..Buffer::default() }))
        .collect::<Map<_, _>>();
    let mut spans = Vec::new();
    let mut held = 0usize;
    let mut rows = 0;
    let scopes = loop {
        match frames.try_next().await?.ok_or_else(|| invalid("missing port terminal"))? {
            OutputFrame::Closed { scopes } => break scopes,
            OutputFrame::Burst(_) => continue,
            OutputFrame::Batch { port, parent, group, batch } => {
                let buffer = pending.get_mut(&port).ok_or_else(|| invalid("unknown output port"))?;
                spans.push(PortSpan::bind(stream.task.operation, &port, parent, group, &batch)?);
                rows += batch.num_rows();
                if spans.len() == 1024 || rows >= 2048 {
                    let _guard = stream.lane.exchange.lock().await;
                    send(stream.lane, Ok(PortMessage::<BlockInfo>::Spans(std::mem::take(&mut spans))))
                        .await?;
                    rows = 0;
                }
                if let Some(parent) = parent {
                    buffer.copy(stream, &port, parent, &mut held).await?;
                }
                buffer.push(stream, &port, batch, &mut held).await?;
            }
        }
    };
    if frames.try_next().await?.is_some() {
        return Err(invalid("output after terminal"));
    }
    if !spans.is_empty() {
        send(stream.lane, Ok(PortMessage::<BlockInfo>::Spans(spans))).await?;
    }
    for (port, mut buffer) in pending {
        buffer.copy(stream, &port, scopes, &mut held).await?;
        if buffer.next.is_some() {
            return Err(invalid("replay exceeds completed scopes"));
        }
        if buffer.rows != 0 {
            buffer.flush(stream, &port).await?;
        }
        buffer.restore(stream, &port).await?;
    }
    stream.checkpoint().await?;
    send(stream.lane, Ok(PortMessage::<BlockInfo>::Closed(scopes))).await?;
    receive(stream.lane).await
}
