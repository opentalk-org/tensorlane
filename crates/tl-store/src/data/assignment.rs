//! A node can open only named input slots and its assigned outputs. The owner
//! retains the grant. Dropping it revokes future reads and receipt delivery.
mod peer;
mod persist;
mod read;
mod refresh;
use super::{
    Store,
    writer::{Bundle, Layout, WriteUnit, Written},
};
use crate::{ArtifactReader, ArtifactWriter, AssignedStreams, Head};
use arrow_array::RecordBatch;
use futures::{Stream, StreamExt, TryStreamExt, stream, stream::BoxStream};
use std::sync::{Arc, Mutex};
use tl_catalog::{ResolvedTable, TableRoot};
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{Delivery, Field, InputSpec, OpKind, OpNode, Schema, SlotKey, TargetPort};
use tl_storage::ObjectStore;
use tl_work::{Coverage, Destination, PortReceipt, Scan, UnitKey};

enum State {
    Open,
    Writing,
    Written(Box<Written>),
    Revoked,
}

/// Immutable planner input required for a literal or a selected map.
pub enum JobBase<'a> {
    Peer(Box<peer::Peer>),
    Literal(TableRoot),
    Actor(&'a tl_core::Hash),
    Refresh(&'a tl_catalog::Completion, &'a [tl_work::SliceAction]),
    Selected(Box<super::MapStep>, &'a tl_catalog::Completion),
}

pub struct JobGrant {
    pub(crate) parent: Option<(Vec<tl_graph::NodeId>, Option<tl_core::Hash>)>,
    state: Arc<Mutex<State>>,
    pub(crate) run: String,
    pub(crate) refresh: Option<(tl_core::Hash, TableRoot)>,
    pub(crate) step: Option<(Box<super::MapStep>, (tl_core::Hash, tl_core::Hash))>,
    owner: super::Writers,
    node: tl_graph::NodeId,
    operation: tl_core::Hash,
    unit: UnitKey,
}
impl Drop for JobGrant {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock() {
            *state = State::Revoked;
        }
    }
}

impl JobGrant {
    pub(crate) fn matches<S>(&self, store: &Store<S>, node: &OpNode, receipt: &tl_work::UnitReceipt) -> bool {
        Arc::ptr_eq(&self.owner, &store.writers)
            && self.node == node.id
            && self.operation == node.op_hash
            && receipt.node == self.node
            && self.unit == receipt.unit
            && receipt.ports.keys().eq(node.outputs.keys())
    }

    pub(crate) fn accept(
        self,
        receipt: &Map<String, PortReceipt>,
        coverage: &Coverage,
    ) -> Result<(Map<String, TableRoot>, Option<tl_catalog::Changes>)> {
        let mut guard = self.state.lock().map_err(|_| Error::PlanStale)?;
        match std::mem::replace(&mut *guard, State::Revoked) {
            State::Written(actual) if &actual.ports == receipt && &actual.coverage == coverage => {
                Ok((actual.roots, actual.changes))
            }
            _ => Err(invalid("receipt does not match the live output grant")),
        }
    }
}

struct Slot {
    root: TableRoot,
    schema: Schema,
    projection: Vec<usize>,
    delivery: Option<Delivery>,
}

impl Slot {
    fn shared(&self) -> bool {
        matches!(self.delivery, Some(Delivery::Value | Delivery::Broadcast | Delivery::Latest))
    }
}

pub struct JobAccess<S> {
    state: Arc<Mutex<State>>,
    store: Store<S>,
    write: WriteUnit,
    single_scope: bool,
    feedback: Option<Box<super::writer::Loop>>,
    refresh: Option<Box<refresh::StartingView>>,
    journal: Option<crate::actor::Journal>,
    bundle: Option<Bundle>,
    unit: UnitKey,
    slots: Map<SlotKey, Slot>,
    feed: peer::Feed,
    peer: Option<Box<peer::Peer>>,
}

impl<S> Store<S> {
    pub fn grant_job<'a>(
        &self,
        head: &Head,
        run: &str,
        node: &OpNode,
        unit: &UnitKey,
        inputs: impl Fn(&str) -> Option<&'a ResolvedTable>,
        base: Option<JobBase<'_>>,
    ) -> Result<(JobGrant, JobAccess<S>)>
    where
        Self: Clone,
    {
        if node.outputs.is_empty() || !unit.matches(node) {
            return Err(invalid("expected a stored job"));
        }
        let (previous, base) = match (node.actor_parent(), base) {
            (Some(id), Some(JobBase::Actor(execution)))
                if !node.actors.is_empty() && !execution.is_empty() && id != &node.id =>
            {
                (Some((id.clone(), execution.clone())), None)
            }
            (Some(_), _) | (_, Some(JobBase::Actor(_))) => return Err(invalid("invalid actor predecessor")),
            (_, base) => (None, base),
        };
        if !node.actors.is_empty() && (!node.scalar_actor() || base.is_some()) {
            return Err(invalid("actor journal requires complete scalar output"));
        }
        let feedback = super::writer::Loop::bind(node, unit)?;
        let bundle = if feedback.is_some() { None } else { Bundle::bind(node)? };
        let schema = node.outputs.values().next().ok_or(Error::PlanStale)?.clone();
        let (peer, base) = match base {
            Some(JobBase::Peer(receiver)) => {
                receiver.check(self, run, node)?;
                (Some(receiver), None)
            }
            other => (None, other),
        };
        let mut slots = Map::new();
        for (name, input) in
            node.inputs.iter().filter(|(name, _)| peer.is_none() && *name != tl_graph::ACTOR_STATE)
        {
            let table = inputs(name).ok_or_else(|| invalid("unassigned input slot"))?;
            let root = table.root.clone().ok_or(Error::PlanStale)?;
            let projection = input.column.into_iter().collect();
            slots.insert(
                name.clone(),
                Slot { root, schema: table.schema.clone(), projection, delivery: node.input_delivery(name) },
            );
        }
        let mut step = None;
        let mut refresh = None;
        let layout = match (&node.kind, base) {
            (OpKind::Input(InputSpec::Inline(rows)), Some(JobBase::Literal(root)))
                if node.inputs.is_empty()
                    && unit.key() == node.id.0
                    && root == TableRoot::inline(&node.id, rows.len() as u64) =>
            {
                Layout::Literal(root, rows.clone())
            }
            (_, Some(JobBase::Selected(mut page, before))) if bundle.is_none() => {
                let slot = node.selection_slot().ok_or(Error::PlanStale)?;
                let parent = &slots.get(slot).ok_or(Error::PlanStale)?.root;
                if slots.values().any(|slot| {
                    !slot.shared() && (slot.root.domain != parent.domain || slot.root.rows != parent.rows)
                }) {
                    return Err(invalid("misaligned selected map input"));
                }
                let (prior, previous) =
                    page.resume(&self.writers, run, node, before, parent, head.eviction_epoch)?;
                let filter =
                    matches!(&node.kind, OpKind::Sql(spec) if spec.filtered()).then_some(&before.ports[""]);
                let patch = super::patch::Patch::bind(parent, unit, &page, prior, previous, filter)?;
                step = Some((page, (parent.content.clone(), before.ports[""].content.clone())));
                Layout::Patch(Box::new(patch))
            }
            (
                OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. },
                Some(JobBase::Refresh(before, actions)),
            ) if bundle.is_none() => {
                let parent = &slots.get("row").ok_or(Error::PlanStale)?.root;
                refresh =
                    Some(Box::new(refresh::StartingView::bind(self, node, parent, &slots, before, actions)?));
                Layout::Aligned(parent.clone())
            }
            (OpKind::Input(_), _) | (_, Some(_)) => return Err(invalid("invalid input source grant")),
            (OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. } | OpKind::Sql(_), _)
                if peer.is_some() =>
            {
                Layout::Live {
                    parent: peer.as_ref().and_then(|p| p.parent_root.clone()).ok_or(Error::PlanStale)?,
                    filtered: matches!(&node.kind, OpKind::Sql(spec) if spec.filtered()),
                    transient: node.persist == tl_graph::PersistMode::Ephemeral,
                }
            }
            (OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. }, _) => {
                let parent = &slots.get("row").ok_or(Error::PlanStale)?.root;
                if node.persist == tl_graph::PersistMode::Ephemeral && bundle.is_none() {
                    Layout::Transient(Some(parent.clone()))
                } else if node.routes_alternatives() {
                    Layout::Expansion(parent.clone())
                } else {
                    Layout::Aligned(parent.clone())
                }
            }
            (OpKind::Compute { shape: tl_graph::ComputeShape::Expand1ToN, .. }, _) => {
                Layout::Expansion(slots.get("row").ok_or(Error::PlanStale)?.root.clone())
            }
            (OpKind::Sql(spec), _) if spec.aligned && !spec.filtered() => {
                Layout::Aligned(slots.get("$in0").ok_or(Error::PlanStale)?.root.clone())
            }
            (OpKind::Sql(spec), _) if spec.filtered() => {
                Layout::Filtered(slots.get("$in0").ok_or(Error::PlanStale)?.root.clone())
            }
            _ if node.persist == tl_graph::PersistMode::Ephemeral => Layout::Transient(None),
            _ => Layout::New,
        };
        if node.persist == tl_graph::PersistMode::Ephemeral
            && !matches!(layout, Layout::Transient(_) | Layout::Live { transient: true, .. })
        {
            return Err(invalid("temporary output requires an assigned stream"));
        }
        let output =
            Destination { output: TargetPort { node: node.id.clone(), port: None }, unit: unit.clone() };
        let write = self.reserve_write(Some(head), run, output, schema, layout)?;
        let grant = JobGrant {
            parent: peer.as_ref().map(|p| (p.parents.clone(), None)),
            step,
            refresh: refresh.as_ref().map(|view| view.binding()),
            state: Arc::new(Mutex::new(State::Open)),
            run: run.into(),
            owner: self.writers.clone(),
            node: node.id.clone(),
            operation: node.op_hash.clone(),
            unit: unit.clone(),
        };
        let single_scope = matches!(&node.kind, OpKind::Compute{call,..} if matches!(call.scope,tl_graph::InvocationScope::Once|tl_graph::InvocationScope::Global));
        let access = JobAccess {
            peer,
            feed: Default::default(),
            single_scope,
            feedback,
            // A whole-domain refresh still keeps its original but consumes
            // the normal unfiltered streams with no predicate pass.
            refresh: refresh.filter(|view| !view.actions.is_empty()),
            journal: node.actors.first().map(|actor| crate::actor::Journal::new(actor, previous)),
            bundle,
            state: grant.state.clone(),
            store: self.clone(),
            write,
            unit: unit.clone(),
            slots,
        };
        Ok((grant, access))
    }
}

fn current(state: &Mutex<State>) -> Result<()> {
    match *state.lock().map_err(|_| Error::PlanStale)? {
        State::Open | State::Writing => Ok(()),
        _ => Err(Error::PlanStale),
    }
}
impl<S> JobAccess<S> {
    fn feedback(&self) -> Result<&super::writer::Loop> {
        self.feedback.as_deref().ok_or(Error::PlanStale)
    }
    /// The scoped writer creates the coverage from the durable root.
    /// A driver must close the exact number of assigned logical scopes.
    pub fn coverage(&self, scopes: u64) -> Result<Coverage> {
        match &*self.state.lock().map_err(|_| Error::PlanStale)? {
            State::Written(result) if result.coverage.scopes == scopes => Ok(result.coverage.clone()),
            _ => Err(invalid("unsealed or incomplete scope coverage")),
        }
    }
}
impl<S: ObjectStore + Clone + 'static> AssignedStreams for JobAccess<S> {
    async fn loop_snapshot(&self) -> Result<Option<(u32, Map<String, RecordBatch>)>> {
        self.begin()?;
        self.feedback()?.resume(&self.write, &self.store, || current(&self.state)).await
    }
    fn loop_literal(&self, id: &tl_graph::NodeId) -> Result<RecordBatch> {
        current(&self.state)?;
        self.feedback()?.literal(id)
    }
    async fn seal_iteration(
        &self,
        iteration: u32,
        snapshot: &Map<String, RecordBatch>,
        stop: bool,
    ) -> Result<Option<Map<String, PortReceipt>>> {
        let written = self
            .feedback()?
            .seal(&self.write, &self.store, iteration, snapshot, stop, || current(&self.state))
            .await?;
        let Some(written) = written else { return Ok(None) };
        let ports = written.ports.clone();
        self.complete(written)?;
        Ok(Some(ports))
    }
    fn input(&self, slot: &str, unit: &UnitKey) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        self.open_input(slot, unit)
    }
    fn selection_input(
        &self,
        actions: &[tl_work::SliceAction],
        projection: &[usize],
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        self.previous(actions, projection)
    }
    async fn select(
        &mut self,
        decisions: futures::stream::BoxStream<'_, Result<Vec<i8>>>,
    ) -> Result<tl_work::ChangedUnit> {
        self.apply(decisions).await
    }

    async fn actor_state(&self, actor: &tl_graph::ActorId, execution: &str) -> Result<Vec<u8>> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let journal = self.journal.as_ref().ok_or_else(|| invalid("no actor assigned"))?;
        let state = journal.load(&self.store, actor, execution).await?;
        current(&self.state)?;
        self.write.live(&self.store)?;
        Ok(state)
    }
    async fn actor_states(&self, scopes: u64, states: Vec<u8>) -> Result<()> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let journal = self.journal.as_ref().ok_or_else(|| invalid("no actor assigned"))?;
        journal.stage(&self.store, scopes, states).await?;
        current(&self.state)?;
        self.write.live(&self.store)
    }

    async fn persist_outputs(
        &self,
        unit: UnitKey,
        frames: impl Stream<Item = Result<crate::OutputFrame>> + Send,
    ) -> Result<Map<String, PortReceipt>> {
        let bundle = self
            .bundle
            .as_ref()
            .filter(|_| self.unit == unit)
            .ok_or_else(|| invalid("unassigned output bundle"))?;
        self.begin()?;
        let written = self
            .write
            .outputs(&self.store, bundle, self.feed.frames(frames), || current(&self.state))
            .await?;
        let ports = written.ports.clone();
        self.complete(written)?;
        self.feed.close().await;
        Ok(ports)
    }

    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        let pages = self.write.literal()?;
        self.commit(destination, stream::iter(pages)).await
    }
}
