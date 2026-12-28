//! A single-use subscription. Only the producer's scoped writer can send
//! frames. The consumer sees exactly the columns named by its input grant.
pub(super) mod live;
mod merge;
use crate::assignment::*;
use tl_owner::Payloads;
use tl_stream::{Readers, independent_reader, project_frame};
use tokio::sync::{mpsc, watch};

pub struct LiveInputs {
    pub(super) remote: Map<SlotKey, (Option<usize>, deferred::Buffer)>,
    owner: tl_owner::Writers,
    run: String,
    pub(super) parents: Vec<tl_graph::NodeId>,
    child: tl_graph::NodeId,
    inputs: Map<SlotKey, tl_graph::InputRef>,
    operation: tl_core::Hash,
    pub(super) fields: Map<SlotKey, Field>,
    pub(super) parent_root: Option<watch::Receiver<Option<TableRoot>>>,
    /// A stored table with the blocks the row parent will have.
    pub(super) cuts: Option<TableRoot>,
    /// The row root of each open writer of a spread, by its slot.
    pub(super) writers: Map<SlotKey, watch::Receiver<Option<TableRoot>>>,
    /// Whether the row parent is, or an auto-drop made it, transient.
    pub(super) parent_transient: Option<Arc<std::sync::atomic::AtomicBool>>,
    readers: Readers,
    /// Its reader must not wait for the end of this job, so the rows of a
    /// concurrent map keep input order (`order_barrier` in tl-plan).
    pub(super) temporary: bool,
    pub(super) arrival: Map<SlotKey, tl_graph::InvocationScope>,
    pub(super) ordered: Map<SlotKey, (ready::Replay, u64)>,
}

impl LiveInputs {
    pub(super) fn check<S>(&self, payloads: &Payloads<S>, run: &str, op: &OpNode) -> Result<()> {
        if self.run != run
            || self.operation != op.op_hash
            || !Arc::ptr_eq(&self.owner, payloads.writers())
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

impl<S> JobAccess<S> {
    /// Each subscriber sees only the producers named by its input edges.
    /// The other producers in a fanout have independent lag queues.
    pub fn subscribe(
        sources: &mut [(&mut Self, &JobGrant)],
        children: &[&OpNode],
        deferred: bool,
    ) -> Result<Vec<JobBase<'static>>> {
        let (_, first) = sources.first().ok_or(Error::PlanStale)?;
        let owner = first.owner.clone();
        let run = first.run.clone();
        let producers: tl_core::Set<_> = sources.iter().map(|(_, grant)| &grant.node).collect();
        let mut used = tl_core::Set::new();
        let mut peers = Vec::with_capacity(children.len());
        let mut ids = tl_core::Set::new();
        if children.is_empty() || producers.len() != sources.len() {
            return Err(Error::PlanStale);
        }
        for child in children {
            let parents = child
                .inputs
                .values()
                .map(|r| &r.node)
                .filter(|id| producers.contains(*id))
                .cloned()
                .collect::<tl_core::Set<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            used.extend(parents.iter().cloned());
            if !ids.insert(&child.id) || !child.pulls_from(&parents) {
                return Err(Error::PlanStale);
            }
            peers.push(LiveInputs {
                remote: Map::new(),
                owner: owner.clone(),
                run: run.clone(),
                parents,
                child: child.id.clone(),
                inputs: child.inputs.clone(),
                operation: child.op_hash.clone(),
                fields: Map::new(),
                parent_root: None,
                cuts: None,
                writers: Map::new(),
                parent_transient: None,
                readers: Map::new(),
                temporary: false,
                arrival: Map::new(),
                ordered: Map::new(),
            });
        }
        if used.iter().ne(producers) {
            return Err(Error::PlanStale);
        }
        for (writer, grant) in sources {
            if !Arc::ptr_eq(&owner, &grant.owner)
                || grant.run != run
                || !Arc::ptr_eq(&writer.state, &grant.state)
                || grant.step.is_some()
                || grant.refresh.is_some()
                || !writer.feed.is_empty()
            {
                return Err(Error::PlanStale);
            }
            let mut channels = Map::new();
            let mut shared = children.len() > 1;
            for (index, (child, peer)) in children.iter().zip(&mut peers).enumerate() {
                if peer.parents.binary_search(&grant.node).is_err() {
                    continue;
                }
                peer.temporary |= writer.write.is_transient();
                let union = matches!(child.kind, OpKind::Union);
                shared |= union;
                let driver = child.stream_driver().filter(|s| child.inputs[*s].node == grant.node);
                let driver_port = driver.and_then(|s| child.inputs[s].port.as_deref());
                shared |= matches!(&child.kind,OpKind::Compute {call,..} if
                    call.participants().filter(|s|child.inputs[*s].node==grant.node).take(2).count()==2);
                let mut side = false;
                let mut driving = false;
                for (slot, source) in child.inputs.iter().filter(|(_, r)| r.node == grant.node) {
                    let name = source.port.as_deref().unwrap_or_default();
                    let delivery = child.input_delivery(slot);
                    let is_side = delivery.is_some_and(Delivery::shared);
                    let schema = match &writer.bundle {
                        Some(bundle) => bundle.projection(name, driver_port.filter(|_| !is_side))?,
                        None if source.port.is_none() => &writer.write.schema,
                        _ => return Err(Error::PlanStale),
                    };
                    if let Some(column) = source.column {
                        let field = schema.get(column).ok_or(Error::PlanStale)?;
                        if union || matches!(child.kind, OpKind::Sql(_)) {
                            peer.fields.insert(slot.clone(), field.clone());
                        }
                    }
                    let rows = driver == Some(slot.as_str());
                    if source.column.is_none() && !rows && !is_side && !union {
                        continue;
                    }
                    peer.remote.insert(slot.clone(), (source.column, writer.outbox.queue(name)));
                    let arrival = (!is_side && writer.concurrent_map).then(|| child.ready_scope()).flatten();
                    if let Some(scope) = arrival {
                        peer.arrival.insert(slot.clone(), scope);
                    }
                    let port = writer.feed.port(name, arrival);
                    if delivery == Some(Delivery::Latest) {
                        if writer.write.is_transient() {
                            return Err(invalid("a sample requires a durable producer"));
                        }
                        let last = port.last.get_or_insert_with(|| watch::channel(None).0).subscribe();
                        let name = slot.clone();
                        let index = source.column;
                        let reader = stream::once(async move {
                            let sample = last.borrow();
                            let row = sample.as_ref().ok_or_else(|| invalid("latest requires a live row"))?;
                            project_frame(row, &name, index)
                        })
                        .boxed();
                        peer.readers.insert(slot.clone(), Mutex::new(Some(reader)));
                        continue;
                    }
                    side |= is_side;
                    driving |= !is_side;
                    if union && source.column.is_none() {
                        let root = port.root.get_or_insert_with(|| watch::channel(None).0);
                        peer.writers.insert(slot.clone(), root.subscribe());
                    }
                    if rows {
                        let root = port.root.get_or_insert_with(|| watch::channel(None).0);
                        peer.parent_root = Some(root.subscribe());
                        peer.cuts = writer.write.cuts(&writer.store)?;
                        peer.parent_transient = Some(writer.write.effective_transient.clone());
                    }
                    let (tx, rx) = mpsc::channel(1);
                    port.slots.push((slot.clone(), source.column, tx));
                    channels.insert((index, slot.clone()), (port.index, rx));
                }
                shared |= side && driving;
            }
            if channels.is_empty() {
                continue;
            }
            // An ordinary subscriber can exit early, or wait for a sample
            // from another producer. A sampled writer must always be able
            // to return its own credits and reach the durable seal.
            let buffered = deferred || writer.feed.ports.values().any(|p| p.last.is_some());
            let routed = writer.feed.destinations().filter(|p| !p.slots.is_empty()).nth(1).is_some();
            if shared || buffered || routed {
                let routes = routed.then(|| {
                    let (tx, rx) = mpsc::channel(1);
                    writer.feed.routes = Some(tx);
                    rx
                });
                // A fresh reader can run beside a deferred one. It must
                // release the cursor lock while the writer pumps the lag.
                let ready = if deferred || children.len() > 1 || routed {
                    let (tx, rx) = watch::channel(0);
                    writer.feed.ready = Some(tx);
                    Some(rx)
                } else {
                    None
                };
                let (streams, buffer) = tl_stream::fan_out(channels, ready, routes);
                for ((i, slot), stream) in streams {
                    peers[i].readers.insert(slot, stream);
                }
                if buffered {
                    writer.feed.deferred = Some(buffer);
                }
            } else {
                for ((i, slot), (_, rx)) in channels {
                    peers[i].readers.insert(slot, Mutex::new(Some(independent_reader(rx))));
                }
            }
        }
        Ok(peers.into_iter().map(|p| JobBase::Peer(Box::new(p), None)).collect())
    }
}
