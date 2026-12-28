//! One lease across all ports. Frames are in logical parent order. Only
//! a verified terminal and clean EOF can move the lease to written.
mod parents;
mod replay;
mod splice;
use crate::{
    identity::{Children, Driver},
    writer::{
        Buffer, Layout, Parent, WriteUnit, Written,
        offsets::{Offsets, Replay, Tags},
    },
};
use futures::{Stream, TryStreamExt};
use splice::Splice;
use std::sync::{Arc, atomic::Ordering};
use tl_core::{Error, Map, Result, digest, invalid};
use tl_db::Relation;
use tl_graph::{ComputeShape, InvocationScope, LineageId, OpKind, OpNode, OutputDelivery, PortId, Schema};
use tl_owner::Owner;
use tl_pack::{MIB, OutputFrame};
use tl_storage::ObjectStore;

pub struct Replacement {
    pub prior: tl_catalog::Completion,
    pub selected: Arc<crate::positions::Positions>,
    pub undo: Option<(tl_catalog::Completion, crate::positions::Positions)>,
}

pub enum Frame {
    Local(OutputFrame),
    Bound(tl_stream::PortSpan),
    Tables(u64, Map<PortId, (crate::writer::Table, crate::writer::TableDelta)>),
}

pub struct Bundle {
    pub outputs: Map<PortId, Schema>,
    delivery: OutputDelivery,
    routes: bool,
    keyed: bool,
    keys: Map<PortId, Vec<usize>>,
}

impl Bundle {
    fn aligned(&self) -> bool {
        self.delivery != OutputDelivery::Independent && !self.routes
    }

    pub fn projection(&self, port: &str, driver: Option<&str>) -> Result<&Schema> {
        if driver.is_some_and(|p| p != port) && !self.aligned() {
            return Err(Error::PlanStale);
        }
        self.outputs.get(port).ok_or(Error::PlanStale)
    }

    pub fn namespace(&self, node: &LineageId, port: &str) -> LineageId {
        if !self.aligned() { LineageId(digest("output-port", [node.0.as_str(), port])) } else { node.clone() }
    }

    pub fn bind(node: &OpNode) -> Result<Option<Self>> {
        let OpKind::Compute { call, shape, .. } = &node.kind else {
            if node.outputs.len() != 1 || !node.outputs.contains_key("") {
                return Err(invalid("missing output schema"));
            }
            return Ok(None);
        };
        if node.outputs.len() == 1
            && node.outputs.contains_key("")
            && matches!(shape, ComputeShape::Map1To1 | ComputeShape::Once | ComputeShape::Source)
        {
            return Ok(None);
        }
        let mut keys = Map::new();
        for (port, schema) in &node.outputs {
            let positions = call
                .key
                .iter()
                .map(|name| {
                    schema.iter().position(|f| &f.name == name).ok_or_else(|| invalid("missing output key"))
                })
                .collect::<Result<_>>()?;
            keys.insert(port.clone(), positions);
        }
        Ok(Some(Self {
            outputs: node.outputs.clone(),
            delivery: call.output,
            routes: node.routes_alternatives(),
            keyed: matches!(
                call.scope,
                InvocationScope::Keyed { .. } | InvocationScope::Window { keys: 1.., .. }
            ),
            keys,
        }))
    }
}

struct Leg {
    buffer: Buffer,
    tag: usize,
    count: Option<u64>,
    offsets: Offsets,
    emitted: u64,
    selected: Option<Offsets>,
    keys: Map<String, String>,
    order: Option<crate::writer::keys::Keys>,
    prior: tl_owner::Tree,
    children: Option<Children>,
}
struct Parents {
    metadata_only: bool,
    legs: Map<PortId, Leg>,
    tags: Option<Tags>,
    parent: Option<u64>,
    dense: bool,
    driver: Option<Driver>,
    scope: Vec<u8>,
    ordinal: u64,
}

impl WriteUnit {
    pub(super) fn check(&self) -> Result<()> {
        if !self.authorized.load(Ordering::Acquire) {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
    pub async fn outputs<S: ObjectStore>(
        &self,
        store: &Owner<S>,
        spec: &Bundle,
        frames: impl Stream<Item = Result<Frame>> + Send,
        current: impl Fn() -> Result<()> + Sync,
    ) -> Result<Written> {
        let mut pending = Parents::open(self, store, spec)?;
        let mut frames = std::pin::pin!(frames);
        let mut closed = None;
        let mut tables = None;
        let mut key_bytes = 0;
        let active = || {
            current()?;
            self.check()
        };
        let mut splice = Splice::open(self, store, &mut pending, &active)?;
        let mut selected_tags = (splice.is_some() && spec.routes).then(|| Tags::new(spec.outputs.len()));
        while let Some(frame) = frames.try_next().await? {
            active()?;
            if closed.is_some() {
                return Err(invalid("output after terminal"));
            }
            pending.metadata_only = matches!(&frame, Frame::Bound(_) | Frame::Tables(..));
            let (port, parent, group, batch, n, checked) = match frame {
                Frame::Local(OutputFrame::Burst(_)) => continue,
                Frame::Local(OutputFrame::Closed { scopes }) => {
                    pending.finish(store, spec, self, scopes)?;
                    closed = Some(scopes);
                    continue;
                }
                Frame::Tables(scopes, ready) => {
                    pending.finish(store, spec, self, scopes)?;
                    closed = Some(scopes);
                    tables = Some(ready);
                    continue;
                }
                Frame::Local(OutputFrame::Batch { port, parent, group, batch }) => {
                    let n = batch.num_rows();
                    (port, parent, group, Some(batch), n, None)
                }
                Frame::Bound(tl_stream::PortSpan { port, parent, group, rows, keys }) => {
                    if rows > 2048
                        || keys.len()
                            != if spec.keys.get(&port).is_some_and(|k| !k.is_empty()) { rows } else { 0 }
                        || keys.iter().any(|key| blake3::Hash::from_hex(key).is_err())
                    {
                        return Err(invalid("invalid output span"));
                    }
                    (port, parent, group, None, rows, Some(keys))
                }
            };
            pending.advance(&mut splice, store, spec, self, parent, group).await?;
            let available = pending.available();
            let leg = pending.legs.get_mut(&port).ok_or_else(|| invalid("unassigned output port"))?;
            leg.buffer.limit = available + leg.buffer.bytes;
            if !pending.dense && leg.count.is_some_and(|prior| prior == 0 || n == 0) {
                return Err(invalid("duplicate or contradictory empty port"));
            }
            let count = leg.count.get_or_insert(0);
            let start = if let Some(tags) = &mut pending.tags {
                tags.append(store, leg.tag, n)?;
                if let Some(selected) = &mut selected_tags {
                    selected.append(store, leg.tag, n)?;
                }
                let start = pending.ordinal;
                pending.ordinal = start.checked_add(n as u64).ok_or(Error::PlanStale)?;
                start
            } else {
                *count
            };
            *count = count.checked_add(n as u64).ok_or(Error::PlanStale)?;
            let names = &spec.keys[&port];
            if !names.is_empty() {
                let keys = match checked {
                    Some(keys) => keys,
                    None => tl_stream::PortSpan::keys(batch.as_ref().ok_or(Error::PlanStale)?, names)?,
                };
                for key in keys {
                    if leg.keys.insert(key.clone(), "1".into()).is_some() {
                        return Err(invalid("duplicate output key in parent"));
                    }
                    if leg.keys.len() == tl_owner::LOOKUP_BATCH {
                        store.write(|tx, _| leg.prior.insert_unique(tx, std::mem::take(&mut leg.keys)))?;
                    }
                    if let Some(order) = &mut leg.order {
                        order.push(&key, &mut key_bytes).await?;
                    } else {
                        leg.children.as_mut().ok_or(Error::PlanStale)?.append(
                            store,
                            &pending.scope,
                            key.as_bytes(),
                        )?;
                    }
                }
            } else if let Some(children) = &mut leg.children {
                for i in 0..n {
                    children.append(store, &pending.scope, &(start + i as u64).to_le_bytes())?;
                }
            }
            if let Some(batch) = batch {
                leg.buffer.push(self, store, batch, None).await?;
            } else {
                leg.buffer.total = leg.buffer.total.checked_add(n as u64).ok_or(Error::PlanStale)?;
            }
        }
        let scopes = closed.ok_or_else(|| invalid("missing output terminal"))?;
        let total = if let Some(mut selection) = splice {
            if selection.advance(store, self, &mut pending).await?.is_some() {
                return Err(Error::PlanStale);
            }
            selection.finish(store, scopes)?
        } else {
            scopes
        };
        let mut ready = Map::new();
        if let Layout::Expansion { driver: Parent::Stream(parent), .. } = &self.layout {
            active()?;
            // Only a completed driver supplies the exact parent identities.
            let root = parent.borrow().clone().ok_or(Error::PlanStale)?;
            if root.rows != scopes {
                return Err(invalid("live expansion differs from its closed driver"));
            }
            let mut legs = pending
                .legs
                .iter_mut()
                .map(|(port, leg)| {
                    let namespace = spec.namespace(&self.output.output.node, port);
                    Replay::new(
                        &leg.offsets,
                        leg.buffer.total,
                        leg.order.take(),
                        leg.children.insert(Children::new(&namespace)),
                    )
                })
                .collect::<Vec<_>>();
            Replay::run(&mut legs, store, &root, pending.tags.as_ref(), active).await?;
        }
        for (port, leg) in pending.legs {
            active()?;
            let (table, changes) = if let Some(tables) = &mut tables {
                let (table, changes) = tables.remove(&port).ok_or(Error::PlanStale)?;
                let emitted = match &self.layout {
                    Layout::Patch(patch) => patch.change.rows,
                    _ => table.root.rows,
                };
                if emitted != leg.buffer.total {
                    return Err(invalid("port coverage differs from verified blocks"));
                }
                (table, changes)
            } else {
                leg.buffer.finish(self, store).await?
            };
            ready.insert(port, (leg.offsets, table, changes, leg.children, leg.emitted, leg.selected));
        }
        store.write(|tx, f| {
            current()?;
            self.active(tx, f)?;
            let routes = pending.tags.map(|tags| tags.finish(tx)).transpose()?;
            let mut offsets = Map::new();
            let mut ports = Map::new();
            let mut roots = Map::new();
            let mut selected = Map::new();
            let paired =
                spec.aligned() && ready.len() > 1 && spec.keys.values().next().is_some_and(|k| !k.is_empty());
            let mut bundle_changes: Option<tl_catalog::Changes> = None;
            let mut changes_ok = spec.aligned();
            for (port, (ranges, mut table, changes, children, emitted, subset)) in ready {
                let key = ranges.finish(tx, total, pending.dense)?;
                let domain = if let Some(children) = children {
                    children.finish(tx, &mut table)?;
                    paired.then(|| table.tuple_domain(&key))
                } else {
                    None
                };
                offsets.insert(port.clone(), key.clone());
                let (mut receipt, root, port_changes) =
                    self.record(tx, f, table, changes, Some(key), domain.as_ref())?;
                if changes_ok {
                    match (&bundle_changes, port_changes) {
                        (None, Some(c)) => bundle_changes = Some(c),
                        (Some(existing), Some(c)) if existing.selection == c.selection => {}
                        _ => {
                            bundle_changes = None;
                            changes_ok = false;
                        }
                    }
                }
                if let Some(subset) = subset {
                    receipt.rows = emitted;
                    receipt.offsets = subset.finish(tx, scopes, false)?;
                    selected.insert(port.clone(), receipt.offsets.clone());
                }
                ports.insert(port.clone(), receipt);
                roots.insert(port, root);
            }
            let order = tl_owner::save_page(tx, &offsets)?;
            let mut coverage = crate::coverage::bundle_coverage(
                crate::coverage::table_coverage(total, &roots)?,
                order,
                routes,
            )?;
            let merged = if !selected.is_empty() {
                let order = tl_owner::save_page(tx, &selected)?;
                let tags = selected_tags.map(|t| t.finish(tx)).transpose()?;
                Some(std::mem::replace(
                    &mut coverage,
                    crate::coverage::bundle_coverage(
                        crate::coverage::table_coverage(scopes, &roots)?,
                        order,
                        tags,
                    )?,
                ))
            } else if matches!(&self.layout, Layout::Patch(patch) if patch.refresh.is_none()) {
                // This unit wrote some rows. The certificate covers them all.
                let rows = roots.values().next().ok_or(Error::PlanStale)?.rows;
                let dense = tl_owner::save_page(tx, &("dense", rows))?;
                let order = roots.keys().map(|port| (port.clone(), dense.clone())).collect::<Map<_, _>>();
                Some(crate::coverage::bundle_coverage(
                    crate::coverage::table_coverage(rows, &roots)?,
                    tl_owner::save_page(tx, &order)?,
                    None,
                )?)
            } else {
                None
            };
            tx.put(Relation::Lease, &self.key, &(self.generation, Some(&ports)))?;
            Ok(Written {
                original: None,
                ports,
                roots,
                coverage,
                merged,
                changes: bundle_changes,
                transient: self.is_transient(),
            })
        })
    }
}
