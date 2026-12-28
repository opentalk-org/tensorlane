//! Preserve worker ordering. Fill absent alternatives only after the parent
//! has closed, so A, B, A can never become A, A, B by port aggregation.
use super::{Emission, Map, Output, RecordBatch, Result, Stream, mpsc, runtime, stream};
use std::sync::Arc;
use tl_core::Set;
use tl_graph::{OpNode, PortId};
use tl_pack::OutputFrame;

pub(super) struct Outputs {
    ready: bool,
    pub(super) reused: u64,
    tx: mpsc::Sender<OutputFrame>,
    alternatives: Map<PortId, RecordBatch>,
    seen: Set<PortId>,
    parent: Option<u64>,
}

pub(super) fn pipe(
    op: &OpNode,
    ready: bool,
) -> Result<(Outputs, impl Stream<Item = Result<OutputFrame>> + Send + use<>)> {
    let (tx, rx) = mpsc::channel(1);
    let mut alternatives = Map::new();
    if op.routes_alternatives() {
        for (port, schema) in &op.outputs {
            let fields = tl_exec::worker_fields(schema)?;
            let empty = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::new(fields)));
            alternatives.insert(port.clone(), empty);
        }
    }
    let frames = stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|frame| (Ok(frame), rx)) });
    let sink = Outputs { ready, reused: 0, tx, alternatives, seen: Set::new(), parent: None };
    Ok((sink, frames))
}

impl Outputs {
    async fn send(&self, frame: OutputFrame) -> Result<()> {
        self.tx.send(frame).await.map_err(|_| runtime("output stream closed"))
    }

    async fn close_parent(&mut self) -> Result<()> {
        let Some(parent) = self.parent.take() else { return Ok(()) };
        for (port, batch) in &self.alternatives {
            if !self.seen.contains(port) {
                self.send(OutputFrame::Batch {
                    group: None,
                    parent: Some(parent),
                    port: port.clone(),
                    batch: batch.clone(),
                })
                .await?;
            }
        }
        self.seen.clear();
        Ok(())
    }

    pub(super) async fn finish(mut self, scopes: u64) -> Result<()> {
        self.close_parent().await?;
        self.send(OutputFrame::Closed { scopes }).await
    }
}

impl Output for Outputs {
    fn reused(&mut self, rows: u64) {
        self.reused += rows;
    }
    fn completion_order(&self) -> bool {
        self.ready
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        super::activity::output(&item.batch);
        let port = item.port.unwrap_or_default();
        if !self.alternatives.is_empty() {
            if self.parent != item.parent {
                self.close_parent().await?;
                self.parent = item.parent;
            }
            self.seen.insert(port.clone());
        }
        self.send(OutputFrame::Batch { group: item.group, port, parent: item.parent, batch: item.batch })
            .await
    }
    async fn burst(&mut self, open: bool) -> Result<()> {
        self.send(OutputFrame::Burst(open)).await
    }
}
