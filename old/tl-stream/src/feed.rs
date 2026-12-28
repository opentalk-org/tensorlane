//! Live output frames of one running producer. Each subscriber slot sees
//! exactly the projected columns named by its input edge.
mod burst;
pub(crate) mod fanout;
pub(crate) mod live;
pub(crate) use live::End;
pub(crate) use live::{FeedLink, FeedPipes, LinkedFeed};

use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::sync::{Arc, Mutex};
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::SlotKey;
use tokio::sync::{
    mpsc::{self, Receiver, Sender},
    watch,
};

pub type Message = Option<RecordBatch>;
pub type Reader = BoxStream<'static, Result<RecordBatch>>;
pub type Readers<K = SlotKey> = Map<K, Mutex<Option<Reader>>>;

async fn receive<T>(rx: &mut Receiver<T>) -> Result<T> {
    rx.recv().await.ok_or_else(|| invalid("stream interrupted before terminal"))
}

pub fn independent_reader(rx: Receiver<Message>) -> Reader {
    stream::try_unfold(rx, |mut rx| async move { Ok(receive(&mut rx).await?.map(|batch| (batch, rx))) })
        .boxed()
}

pub fn project_frame(batch: &RecordBatch, name: &str, column: Option<usize>) -> Result<RecordBatch> {
    let Some(column) = column else {
        return tl_columns::count_batch(batch.num_rows());
    };
    let field = batch.schema_ref().fields.get(column).ok_or(Error::PlanStale)?;
    let schema = Arc::new(ArrowSchema::new(vec![field.as_ref().clone().with_name(name)]));
    RecordBatch::try_new(schema, vec![batch.column(column).clone()]).map_err(tl_core::runtime)
}

#[derive(Default)]
pub struct Feed {
    pub deferred: Option<fanout::Buffer>,
    pub ready: Option<watch::Sender<u64>>,
    pub ports: Map<String, FeedPort>,
    // A completion-ordered subscriber and canonical readers share the same
    // fanout memory, spill and credit limit, but advance on different frames.
    // Readers with the same window width or rank count share a queue.
    pub arrival: Map<tl_graph::InvocationScope, FeedPort>,
    pub routes: Option<Sender<Option<usize>>>,
    burst: burst::Burst,
}

#[derive(Default)]
pub struct FeedPort {
    pub last: Option<watch::Sender<Message>>,
    pub index: usize,
    pub slots: Vec<(SlotKey, Option<usize>, Sender<Message>)>,
    pub root: Option<watch::Sender<Option<TableRoot>>>,
}

impl Feed {
    pub fn is_empty(&self) -> bool {
        self.ports.is_empty() && self.arrival.is_empty()
    }
    pub fn by_completion(&self) -> bool {
        !self.arrival.is_empty()
    }
    pub fn destinations(&self) -> impl Iterator<Item = &FeedPort> {
        self.ports.values().chain(self.arrival.values())
    }
    pub fn port(&mut self, name: &str, subscriber: Option<tl_graph::InvocationScope>) -> &mut FeedPort {
        let index = self.ports.len() + self.arrival.len();
        let create = || FeedPort { index, ..Default::default() };
        if let Some(scope) = subscriber {
            return self.arrival.entry(scope).or_insert_with(create);
        }
        self.ports.entry(name.into()).or_insert_with(create)
    }
    pub(crate) async fn push(&self, name: Option<&str>, batch: &RecordBatch) -> Result<()> {
        if let Some(name) = name {
            if let Some(port) = self.ports.get(name) {
                self.send(port, batch).await?;
            }
        } else {
            for port in self.arrival.values() {
                self.send(port, batch).await?;
            }
        }
        Ok(())
    }
    pub(crate) async fn send(&self, port: &FeedPort, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if let Some(last) = &port.last {
            // Only the final non-empty page survives. The owner releases
            // this consumer after the producer's durable seal is accepted.
            last.send_replace(Some(batch.slice(batch.num_rows() - 1, 1)));
        }
        if port.slots.is_empty() {
            return Ok(());
        }
        for (slot, (name, column, tx)) in port.slots.iter().enumerate() {
            if tx.is_closed() {
                continue;
            }
            let page = project_frame(batch, name, *column)?;
            let Some(page) = self.hold(port.index, slot, page)? else { continue };
            // A successful early return detaches. The owner still requires
            // both completed leases, including the producer's full suffix.
            let _ = tx.send(Some(page)).await;
        }
        if let Some(routes) = &self.routes {
            let _ = routes.send(Some(port.index)).await;
        }
        if let Some(buffer) = &self.deferred {
            // Publish the new generation under the cursor lock. Otherwise
            // a live sibling could claim the same frame as the writer.
            let mut buffer = buffer.lock().await;
            buffer.advance(None).await?;
            self.notify();
        } else {
            self.notify();
        }
        Ok(())
    }

    pub fn publish(&self, roots: &Map<String, TableRoot>) -> Result<()> {
        for (port, feed) in &self.ports {
            if let Some(tx) = &feed.root {
                tx.send_replace(Some(roots.get(port).ok_or(Error::PlanStale)?.clone()));
            }
        }
        Ok(())
    }

    pub async fn close(&self) {
        for port in self.destinations() {
            for (_, _, tx) in &port.slots {
                let _ = tx.send(None).await;
            }
        }
        if let Some(routes) = &self.routes {
            let _ = routes.send(None).await;
        }
        self.notify();
    }

    fn notify(&self) {
        if let Some(ready) = &self.ready {
            ready.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    pub fn frames<'a>(
        &'a self,
        frames: impl Stream<Item = Result<tl_pack::OutputFrame>> + Send + 'a,
    ) -> impl Stream<Item = Result<tl_pack::OutputFrame>> + Send + 'a {
        frames.and_then(move |frame| async move {
            match &frame {
                tl_pack::OutputFrame::Batch { port, batch, .. } => self.push(Some(port), batch).await?,
                tl_pack::OutputFrame::Burst(open) => self.burst(*open).await?,
                tl_pack::OutputFrame::Closed { .. } => {}
            }
            Ok(frame)
        })
    }

    pub fn batches<'a>(
        &'a self,
        frames: impl Stream<Item = Result<RecordBatch>> + Send + 'a,
    ) -> impl Stream<Item = Result<RecordBatch>> + Send + 'a {
        frames.and_then(move |frame| async move {
            if self.by_completion() {
                self.push(None, &frame).await?;
            }
            self.push(Some(""), &frame).await?;
            Ok(frame)
        })
    }
}
