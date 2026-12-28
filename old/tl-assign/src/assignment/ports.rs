//! Preserve parent and route order independently of physical port blocks.
use crate::assignment::*;
use tl_pack::WriteGrant;
use tl_stream::{PortMessage, PortSpan};
use tl_table::{Frame, Table};

impl<S> JobAccess<S> {
    /// Workers stream bundled ports, otherwise one dense output table.
    pub fn has_bundle(&self) -> bool {
        self.bundle.is_some()
    }
}

impl<S: ObjectStore> JobAccess<S> {
    pub async fn receive_ports<F: Future<Output = Result<String>> + Send>(
        &self,
        frames: impl Stream<Item = Result<PortMessage<ReceivedBlock>>> + Send,
        upload: impl FnMut(WriteGrant) -> F + Send,
    ) -> Result<Map<String, PortReceipt>> {
        current(&self.state)?;
        let bundle = self.bundle.as_ref().ok_or(Error::PlanStale)?;
        if self.refresh.is_some() || self.feed.by_completion() {
            return Err(invalid("expected resolved output assignment"));
        }
        let writers = bundle
            .outputs
            .iter()
            .map(|(port, schema)| {
                let namespace = bundle.namespace(&self.write.output.output.node, port);
                Ok((port.clone(), self.open_block(Table::new(&namespace, schema)?, port)?))
            })
            .collect::<Result<Map<_, _>>>()?;
        self.begin()?;
        let state = Some((frames.boxed(), writers, upload, Vec::<PortSpan>::new().into_iter()));
        let records = stream::try_unfold(state, |state| async move {
            let Some((mut frames, mut writers, mut upload, mut spans)) = state else { return Ok(None) };
            loop {
                if let Some(span) = spans.next() {
                    return Ok(Some((Frame::Bound(span), Some((frames, writers, upload, spans)))));
                }
                match frames.try_next().await?.ok_or_else(|| invalid("missing output terminal"))? {
                    PortMessage::Spans(records) if (1..=1024).contains(&records.len()) => {
                        spans = records.into_iter()
                    }
                    PortMessage::Spans(_) => return Err(invalid("invalid output span count")),
                    PortMessage::Actor(receipt) => self.accept_actor(receipt, &mut upload).await?,
                    PortMessage::Block(port, info) => {
                        let writer = writers.remove(&port).ok_or(Error::PlanStale)?;
                        if writer.temporary() {
                            writers.insert(port, writer.retain(info)?);
                            continue;
                        }
                        let (pending, grant) = writer.reserve(info)?;
                        writers.insert(port, pending.accept(upload(grant).await?).await?);
                    }
                    PortMessage::Closed(scopes) => {
                        let tables = writers
                            .into_iter()
                            .map(|(p, w)| Ok((p, w.finish_table()?)))
                            .collect::<Result<_>>()?;
                        return Ok(Some((Frame::Tables(scopes, tables), None)));
                    }
                }
            }
        });
        let written = self.write.outputs(&self.store, bundle, records, || current(&self.state)).await?;
        let ports = written.ports.clone();
        self.complete(written)?;
        self.outbox.seal()?;
        Ok(ports)
    }
}
