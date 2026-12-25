//! A node can open only named input slots and its assigned outputs. The owner
//! retains the grant. Dropping it revokes future reads and receipt delivery.
pub(crate) mod blobs;
pub(crate) mod block;
mod deferred;
pub(crate) mod inventory;
pub(crate) mod transfer;
pub(crate) use block::{BlockWriter, ReceivedBlock};
pub(crate) mod peer;
mod persist;
mod ports;
pub(crate) mod read;
mod recovery;
mod verification;
pub(crate) use read::IssuedInputs;
mod ready;
mod refresh;
mod replay;
mod streams;
use arrow_array::RecordBatch;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::sync::{Arc, Mutex};
use tl_catalog::{ResolvedTable, TableRoot};
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{Delivery, Field, InputSpec, OpKind, OpNode, Schema, SlotKey, TargetPort};
use tl_owner::{Head, Owner};
use tl_pack::{ArtifactReader, ArtifactWriter, AssignedStreams, WorkerBlobs};
use tl_storage::ObjectStore;
use tl_stream::Feed;
use tl_table::{Bundle, Layout, Parent, WriteUnit, Written};
use tl_work::{Coverage, Destination, PortReceipt, Scan, UnitKey};

enum State {
    Open,
    Writing,
    Written(Box<Written>),
    Revoked,
}

/// Immutable planner input required for a literal or a selected map.
pub enum JobBase<'a> {
    /// Rows kept by a failed run, beside what the assignment itself starts from.
    Recover(&'a tl_catalog::SavedRows, Option<Box<JobBase<'a>>>),
    Peer(Box<peer::LiveInputs>, Option<&'a tl_catalog::Completion>),
    Literal(TableRoot),
    Actors(Map<SlotKey, &'a tl_core::Hash>, Option<Box<peer::LiveInputs>>),
    Refresh(&'a tl_catalog::Completion, &'a [tl_work::SliceAction], &'a crate::assignment::Predicates),
    Selected(Box<tl_table::MapStep>, &'a tl_catalog::Completion),
}

pub struct JobGrant {
    pub parent: Option<(Vec<tl_graph::NodeId>, Option<tl_core::Hash>)>,
    state: Arc<Mutex<State>>,
    pub run: String,
    pub auto_droppable: bool,
    pub refresh: Option<(tl_core::Hash, tl_history::Original<tl_catalog::Completion>)>,
    pub step: Option<(Box<tl_table::MapStep>, (tl_core::Hash, tl_core::Hash))>,
    /// The execution that this one replaces, and whether by a whole REFRESH.
    pub replaces: Option<(tl_core::Hash, bool)>,
    /// The tables that a grouped or windowed call read, for a later comparison.
    pub sources: Map<SlotKey, tl_core::Hash>,
    /// Execution of the result that a refresh starts from.
    pub refreshed: Option<tl_core::Hash>,
    owner: tl_owner::Writers,
    node: tl_graph::NodeId,
    operation: tl_core::Hash,
    unit: UnitKey,
}
struct Slot {
    ready: Option<ready::Replay>,
    root: TableRoot,
    schema: Schema,
    projection: Vec<usize>,
    delivery: Option<Delivery>,
    pin: bool,
}
pub struct JobAccess<S> {
    diagnostics: Mutex<Vec<tl_work::LogLine>>,
    recovery: recovery::Rows,
    state: Arc<Mutex<State>>,
    store: Owner<S>,
    write: WriteUnit,
    auto: persist::AutoState,
    single_scope: bool,
    concurrent_map: bool,
    pin_blobs: bool,
    refresh: Option<Box<refresh::StartingView>>,
    kept: Option<Box<refresh::Kept>>,
    journal: Option<tl_history::Journal>,
    bundle: Option<Bundle>,
    unit: UnitKey,
    slots: Map<SlotKey, Slot>,
    feed: Feed,
    outbox: deferred::Outbox,
    peer: Option<Box<peer::LiveInputs>>,
}

impl<S> JobAccess<S> {
    /// Lease one unit of `node` under the checked head. The job owns its
    /// handle to the store, limited to the node's residency.
    pub fn grant<'a>(
        mut owner: Owner<S>,
        head: &Head,
        run: &str,
        node: &OpNode,
        unit: &UnitKey,
        inputs: impl Fn(&str) -> Option<&'a ResolvedTable>,
        base: Option<JobBase<'_>>,
    ) -> Result<(JobGrant, Self)> {
        if node.outputs.is_empty() || !unit.matches(node) {
            return Err(invalid("expected a stored job"));
        }
        // The owner seals a compiled loop without a lease. Only its
        // per-iteration stages, stop decisions included, become jobs.
        if matches!(node.kind, OpKind::Loop { .. }) && node.loop_stage().is_none() {
            return Err(invalid("a compiled loop is sealed without a lease"));
        }
        let (mut predecessors, base) = match base {
            Some(JobBase::Actors(grants, live)) => (grants, live.map(|peer| JobBase::Peer(peer, None))),
            other => (Map::new(), other),
        };
        let mut parents = Map::new();
        for (slot, input) in node.inputs.iter().filter(|(k, _)| tl_graph::is_actor_slot(k)) {
            let actor = node.actor_input(slot).ok_or(Error::PlanStale)?;
            let execution = predecessors.remove(slot).filter(|s| !s.is_empty()).ok_or(Error::PlanStale)?;
            if input.node == node.id
                || parents.insert(actor.clone(), (input.node.clone(), execution.clone())).is_some()
            {
                return Err(invalid("invalid actor predecessor"));
            }
        }
        if !predecessors.is_empty() {
            return Err(invalid("unassigned actor predecessor"));
        }
        let previous = node.actors.first().and_then(|id| parents.remove(id));
        if !node.actors.is_empty()
            && (!node.scalar_actor() || !matches!(base, None | Some(JobBase::Peer(_, None))))
        {
            return Err(invalid("actor journal requires a complete assignment of serial calls"));
        }
        let (recovery, base) = recovery::Rows::bind(base);
        let schema = node.outputs.values().next().ok_or(Error::PlanStale)?.clone();
        let mut original = None;
        let (mut peer, base) = match base {
            Some(JobBase::Peer(receiver, prior)) => {
                receiver.check(owner.payloads(), run, node)?;
                if let Some(before) = prior {
                    let saved = owner.read(|tx, f| tl_history::refresh_base(tx, f, node, before))?;
                    original = Some((before.dependencies.clone(), saved));
                }
                (Some(receiver), None)
            }
            other => (None, other),
        };
        let mut slots = Map::new();
        for (name, input) in node.inputs.iter().filter(|(name, r)| {
            !tl_graph::is_actor_slot(name) && peer.as_ref().is_none_or(|p| !p.parents.contains(&r.node))
        }) {
            let table = inputs(name).ok_or_else(|| invalid("unassigned input slot"))?;
            slots.insert(name.clone(), Slot::bind(node, name, table, input.column)?);
        }
        ready::bind(node, &mut slots, peer.as_deref_mut())?;
        // A refreshed singleton patches its sole row through the dense writer.
        let patch = node.one_row_scope() && matches!(base, Some(JobBase::Refresh(..)));
        let bundle = if patch { None } else { Bundle::bind(node)? };
        let (mut step, mut refreshed) = (None, None);
        let (mut refresh, mut kept) = (None, None);
        let transient = !node.persist.durable();
        let layout = match (&node.kind, base) {
            (_, Some(JobBase::Literal(root))) => refresh::literal(node, unit, root)?,
            (_, Some(JobBase::Selected(mut page, before))) => {
                let slot = node.selection_slot().ok_or(Error::PlanStale)?;
                let parent = &slots.get(slot).ok_or(Error::PlanStale)?.root;
                if slots.values().any(|slot| {
                    !slot.shared() && (slot.root.domain != parent.domain || slot.root.rows != parent.rows)
                }) {
                    return Err(invalid("misaligned selected map input"));
                }
                let prior =
                    page.resume(owner.payloads().writers(), run, node, before, parent, head.eviction_epoch)?;
                let filter = if matches!(&node.kind, OpKind::Sql(spec) if spec.filtered()) {
                    Some(before.ports.get("").ok_or(Error::PlanStale)?)
                } else {
                    None
                };
                let layout =
                    page.layout(parent, unit, prior, filter, bundle.is_some() && !node.splits_rows())?;
                kept = refresh::Kept::bind(&owner, node, before, page.completes())?;
                step = Some((page, (parent.content.clone(), before.execution.clone())));
                layout
            }
            (_, Some(JobBase::Refresh(before, actions, predicates))) => {
                let mut view = refresh::StartingView::bind(&owner, node, &slots, before, actions)?;
                view.authorize(&owner, run, predicates)?;
                let layout = view.layout(node, unit)?;
                refresh = Some(Box::new(view));
                refreshed = Some(before.execution.clone());
                layout
            }
            (OpKind::Input(InputSpec::External { .. }), None) if node.inputs.is_empty() => {
                if transient {
                    Layout::Transient(None)
                } else {
                    Layout::New
                }
            }
            (OpKind::Input(_), _) | (_, Some(_)) => return Err(invalid("invalid input source grant")),
            (OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. } | OpKind::Sql(_), _)
                if peer.as_ref().is_some_and(|p| p.parent_root.is_some()) && !node.routes_alternatives() =>
            {
                Layout::Live {
                    parent: peer.as_ref().and_then(|p| p.parent_root.clone()).ok_or(Error::PlanStale)?,
                    cuts: peer.as_ref().and_then(|p| p.cuts.clone()),
                    filtered: matches!(&node.kind, OpKind::Sql(spec) if spec.filtered()),
                    transient,
                }
            }
            (OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. }, _)
                if !node.routes_alternatives() =>
            {
                Layout::aligned(&slots.get("row").ok_or(Error::PlanStale)?.root, transient)
            }
            (
                OpKind::Compute {
                    shape: tl_graph::ComputeShape::Expand1ToN | tl_graph::ComputeShape::Map1To1,
                    ..
                },
                _,
            ) => {
                let driver = match peer.as_ref().and_then(|p| p.parent_root.clone()) {
                    Some(root) => Parent::Stream(root),
                    None => Parent::Closed(slots.get("row").ok_or(Error::PlanStale)?.root.clone()),
                };
                Layout::Expansion { driver, transient }
            }
            (OpKind::Sql(spec), _) if spec.aligned && !spec.filtered() => {
                Layout::aligned(&slots.get("$in0").ok_or(Error::PlanStale)?.root, transient)
            }
            (OpKind::Sql(spec), _) if spec.filtered() => Layout::Filtered {
                parent: slots.get("$in0").ok_or(Error::PlanStale)?.root.clone(),
                transient,
            },
            _ if transient => Layout::Transient(None),
            (OpKind::Union, _) => Layout::spread(
                node,
                |slot| slots.get(slot).map(|input| input.root.clone()),
                |slot| peer.as_ref().and_then(|p| p.writers.get(slot).cloned()),
            )?,
            _ => Layout::New,
        };
        if transient && !layout.transient() {
            return Err(invalid("temporary output requires an assigned stream"));
        }
        let output =
            Destination { output: TargetPort { node: node.id.clone(), port: None }, unit: unit.clone() };
        let write = tl_table::tables(&owner).reserve_write(Some(head), run, output, schema, layout)?;
        let grant = JobGrant {
            parent: peer.as_ref().map(|p| (p.parents.clone(), None)),
            step,
            refreshed,
            replaces: None,
            sources: Map::new(),
            refresh: original
                .or_else(|| refresh.as_ref().filter(|_| !write.is_literal()).map(|view| view.binding())),
            state: Arc::new(Mutex::new(State::Open)),
            run: run.into(),
            auto_droppable: false,
            owner: owner.payloads().writers().clone(),
            node: node.id.clone(),
            operation: node.op_hash.clone(),
            unit: unit.clone(),
        };
        let temporary = peer.as_ref().is_some_and(|peer| peer.temporary);
        let single_scope = matches!(&node.kind, OpKind::Compute{call,..} if matches!(call.scope,tl_graph::InvocationScope::Once|tl_graph::InvocationScope::Global));
        owner.set_residency(tl_pack::Residency::from_persist(node.persist));
        let access = Self {
            diagnostics: Mutex::default(),
            recovery,
            feed: Feed::default(),
            outbox: deferred::Outbox::with_sources(peer.as_deref())?,
            peer,
            single_scope,
            concurrent_map: node.concurrent_map()
                && refresh.is_none()
                && !temporary
                && matches!(&write.layout, Layout::Aligned(parent) if parent.rows > 0),
            pin_blobs: node.persist == tl_graph::PersistMode::Disk,
            // A whole-domain refresh still keeps its original but consumes
            // the normal unfiltered streams with no predicate pass.
            refresh: refresh.filter(|view| !view.actions.is_empty()),
            kept,
            journal: node.actors.first().map(|actor| tl_history::Journal::new(actor, previous)),
            bundle,
            state: grant.state.clone(),
            store: owner,
            auto: persist::AutoState::new(write.is_transient()),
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

#[cfg(test)]
#[path = "assignment/tests/issued.rs"]
mod issued;

/// Table names in a SQL predicate resolve at the immutable starting commit.
pub struct Predicates {
    pub alias: String,
    pub inputs: Map<String, Map<String, tl_graph::PortRef>>,
}
