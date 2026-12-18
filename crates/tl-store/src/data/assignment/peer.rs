//! A single-use subscription. Only the producer's scoped writer can send
//! frames. The consumer sees exactly the columns named by its input grant.
mod fanout;
use super::*;
use arrow_schema::Schema as ArrowSchema;
use tokio::sync::{
    mpsc::{self, Receiver, Sender},
    watch,
};

type Message = Option<RecordBatch>;
type Reader = BoxStream<'static, Result<RecordBatch>>;
type Readers<K = SlotKey> = Map<K, Mutex<Option<Reader>>>;

pub struct Peer {
    owner: super::super::Writers,
    run: String,
    pub(super) parents: Vec<tl_graph::NodeId>,
    child: tl_graph::NodeId,
    inputs: Map<SlotKey, tl_graph::InputRef>,
    operation: tl_core::Hash,
    pub(super) fields: Map<SlotKey, Field>,
    pub(super) parent_root: Option<watch::Receiver<Option<TableRoot>>>,
    readers: Readers,
}

impl Peer {
    pub(super) fn check<S>(&self, store: &Store<S>, run: &str, op: &OpNode) -> Result<()> {
        if self.run != run
            || self.operation != op.op_hash
            || !Arc::ptr_eq(&self.owner, &store.writers)
            || self.child != op.id
            || self.inputs != op.inputs
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub(super) fn open(&self, name: &str) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        self.readers
            .get(name)
            .ok_or_else(|| invalid("unassigned stream slot"))?
            .lock()
            .map_err(|_| Error::PlanStale)?
            .take()
            .ok_or_else(|| invalid("stream already opened"))
    }
}

async fn receive(rx: &mut Receiver<Message>) -> Result<Message> {
    rx.recv().await.ok_or_else(|| invalid("stream interrupted before terminal"))
}

fn independent(rx: Receiver<Message>) -> Reader {
    stream::try_unfold(rx, |mut rx| async move { Ok(receive(&mut rx).await?.map(|batch| (batch, rx))) })
        .boxed()
}

#[derive(Default)]
pub(super) struct Feed {
    deferred: Option<fanout::Buffer>,
    ready: Option<watch::Sender<u64>>,
    slots: Vec<(SlotKey, Option<usize>, Sender<Message>)>,
    root: Option<watch::Sender<Option<TableRoot>>>,
}

impl<S> JobAccess<S> {
    /// One subscriber for each assigned child, in the same order. Only
    /// consumers of the very same producers can share their lag queues.
    pub fn subscribe(
        sources: &mut [(&mut Self, &JobGrant)],
        children: &[&OpNode],
        deferred: bool,
    ) -> Result<Vec<JobBase<'static>>> {
        let (_, first) = sources.first().ok_or(Error::PlanStale)?;
        let owner = first.owner.clone();
        let run = first.run.clone();
        let mut parents: Vec<_> = sources.iter().map(|(_, grant)| grant.node.clone()).collect();
        parents.sort();
        let mut peers = Vec::with_capacity(children.len());
        let mut ids = tl_core::Set::new();
        if children.is_empty() {
            return Err(Error::PlanStale);
        }
        for child in children {
            if !ids.insert(&child.id) || !child.pulls_from(&parents) {
                return Err(Error::PlanStale);
            }
            peers.push(Peer {
                owner: owner.clone(),
                run: run.clone(),
                parents: parents.clone(),
                child: child.id.clone(),
                inputs: child.inputs.clone(),
                operation: child.op_hash.clone(),
                fields: Map::new(),
                parent_root: None,
                readers: Map::new(),
            });
        }
        for (writer, grant) in sources {
            if !Arc::ptr_eq(&owner, &grant.owner)
                || grant.run != run
                || !Arc::ptr_eq(&writer.state, &grant.state)
                || !writer.feed.is_empty()
            {
                return Err(Error::PlanStale);
            }
            let mut channels = Map::new();
            let mut shared = children.len() > 1;
            for (index, (child, peer)) in children.iter().zip(&mut peers).enumerate() {
                let sql = matches!(child.kind, OpKind::Sql(_));
                let aligned = sql
                    || matches!(child.kind, OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. });
                if aligned {
                    let root = writer.feed.root.get_or_insert_with(|| watch::channel(None).0);
                    peer.parent_root = Some(root.subscribe());
                }
                shared |= matches!(&child.kind,OpKind::Compute {call,..} if
                    call.participants().filter(|s|child.inputs[*s].node==grant.node).take(2).count()==2);
                for (slot, source) in child.inputs.iter().filter(|(_, r)| r.node == grant.node) {
                    if let Some(column) = source.column {
                        let field = writer.write.schema.get(column).ok_or(Error::PlanStale)?;
                        if sql {
                            peer.fields.insert(slot.clone(), field.clone());
                        }
                    }
                    if source.column.is_some() || aligned {
                        let (tx, rx) = mpsc::channel(1);
                        writer.feed.slots.push((slot.clone(), source.column, tx));
                        channels.insert((index, slot.clone()), rx);
                    }
                }
            }
            if shared || deferred {
                let ready = if children.len() > 1 && !deferred {
                    let (tx, rx) = watch::channel(0);
                    writer.feed.ready = Some(tx);
                    Some(rx)
                } else {
                    None
                };
                let (streams, buffer) = fanout::readers(channels, ready);
                for ((i, slot), stream) in streams {
                    peers[i].readers.insert(slot, stream);
                }
                if deferred {
                    writer.feed.deferred = Some(buffer);
                }
            } else {
                for ((i, slot), rx) in channels {
                    peers[i].readers.insert(slot, Mutex::new(Some(independent(rx))));
                }
            }
        }
        Ok(peers.into_iter().map(|p| JobBase::Peer(Box::new(p))).collect())
    }
}

impl Feed {
    pub(super) fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }
    pub(super) async fn push(&self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        for (name, column, tx) in &self.slots {
            if tx.is_closed() {
                continue;
            }
            let Some(column) = column else {
                let _ = tx.send(Some(super::super::reader::counts(batch.num_rows())?)).await;
                continue;
            };
            let field = batch.schema_ref().fields.get(*column).ok_or(Error::PlanStale)?;
            let schema = Arc::new(ArrowSchema::new(vec![field.as_ref().clone().with_name(name)]));
            let page = RecordBatch::try_new(schema, vec![batch.column(*column).clone()])
                .map_err(tl_core::runtime)?;
            // A successful early return detaches. The owner still requires
            // both completed leases, including the producer's full suffix.
            let _ = tx.send(Some(page)).await;
        }
        self.notify();
        if let Some(buffer) = &self.deferred {
            buffer.lock().await.advance(None).await?;
        }
        Ok(())
    }

    pub(super) fn publish(&self, roots: &Map<String, TableRoot>) -> Result<()> {
        if let Some(tx) = &self.root {
            tx.send_replace(Some(roots.get("").ok_or(Error::PlanStale)?.clone()));
        }
        Ok(())
    }

    pub(super) async fn close(&self) {
        for (_, _, tx) in &self.slots {
            let _ = tx.send(None).await;
        }
        self.notify();
    }

    fn notify(&self) {
        if let Some(ready) = &self.ready {
            ready.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    pub(super) fn frames<'a>(
        &'a self,
        frames: impl Stream<Item = Result<crate::OutputFrame>> + Send + 'a,
    ) -> impl Stream<Item = Result<crate::OutputFrame>> + Send + 'a {
        frames.and_then(move |frame| async move {
            if let crate::OutputFrame::Batch { batch, .. } = &frame {
                self.push(batch).await?;
            }
            Ok(frame)
        })
    }

    pub(super) fn batches<'a>(
        &'a self,
        frames: impl Stream<Item = Result<RecordBatch>> + Send + 'a,
    ) -> impl Stream<Item = Result<RecordBatch>> + Send + 'a {
        frames.and_then(move |frame| async move {
            self.push(&frame).await?;
            Ok(frame)
        })
    }
}

impl JobGrant {
    /// Resolve the exact producer set after all its units were accepted.
    /// The provisional receipt remains bound to its original lease.
    pub fn bind_parents(
        &mut self,
        producers: &[tl_graph::NodeId],
        dependencies: &str,
        open: &UnitKey,
        closed: &UnitKey,
    ) -> Result<()> {
        let Some((id, snapshot)) = &mut self.parent else {
            return Err(Error::PlanStale);
        };
        if id.as_slice() != producers || dependencies.is_empty() || snapshot.is_some() || &self.unit != open {
            return Err(Error::PlanStale);
        }
        self.unit.clone_from(closed);
        *snapshot = Some(dependencies.to_owned());
        Ok(())
    }
}
