//! One lease across all ports. Frames are in logical parent order. Only
//! a verified terminal and clean EOF can move the lease to written.
use super::{
    Buffer, Layout, WriteUnit,
    offsets::{Offsets, Tags},
};
use crate::data::identity::{Children, Driver};
use crate::{OutputFrame, Store, db::Relation, history, pages, payload::MIB};
use futures::{Stream, TryStreamExt};
use std::sync::atomic::Ordering;
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result, digest, invalid};
use tl_graph::{ComputeShape, InvocationScope, LineageId, OpKind, OpNode, OutputDelivery, PortId, Schema};
use tl_storage::ObjectStore;
use tl_work::{Coverage, PortReceipt};

pub(in crate::data) struct Written {
    pub ports: Map<PortId, PortReceipt>,
    pub roots: Map<PortId, TableRoot>,
    pub coverage: Coverage,
    pub changes: Option<tl_catalog::Changes>,
}

pub(in crate::data) struct Bundle {
    outputs: Map<PortId, Schema>,
    delivery: OutputDelivery,
    routes: bool,
    keyed: bool,
    keys: Map<PortId, Vec<usize>>,
}

impl Bundle {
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
    keys: Map<String, String>,
    prior: pages::Tree,
    children: Option<Children>,
}
struct Parents {
    legs: Map<PortId, Leg>,
    tags: Option<Tags>,
    parent: Option<u64>,
    dense: bool,
    driver: Option<Driver>,
    scope: Vec<u8>,
    ordinal: u64,
}

impl Parents {
    fn open<S>(unit: &WriteUnit, store: &Store<S>, spec: &Bundle) -> Result<Self> {
        let mut legs = Map::new();
        let node = &unit.output.output.node;
        for (tag, (port, schema)) in spec.outputs.iter().enumerate() {
            let independent = spec.delivery == OutputDelivery::Independent || spec.routes;
            let namespace =
                if independent { LineageId(digest("output-port", [&node.0, port])) } else { node.clone() };
            let buffer = Buffer::open(unit, store, &namespace, schema)?;
            legs.insert(
                port.clone(),
                Leg {
                    buffer,
                    tag,
                    count: None,
                    offsets: Offsets::default(),
                    keys: Map::new(),
                    prior: pages::Tree::default(),
                    children: (!matches!(unit.layout, Layout::Aligned(_))).then(|| Children::new(&namespace)),
                },
            );
        }
        Ok(Self {
            legs,
            tags: spec.routes.then(|| Tags::new(spec.outputs.len())),
            parent: None,
            dense: false,
            driver: if let Layout::Expansion(root) = &unit.layout {
                Some(Driver::open(store, root)?)
            } else {
                None
            },
            scope: Vec::new(),
            ordinal: 0,
        })
    }

    fn close<S>(&mut self, store: &Store<S>, spec: &Bundle) -> Result<()> {
        let mut aligned = None;
        let mut sum = 0u64;
        let mut flush = false;
        for leg in self.legs.values_mut() {
            let n = leg.count.take().ok_or_else(|| invalid("missing output leg for parent"))?;
            if !spec.routes && spec.delivery != OutputDelivery::Independent && *aligned.get_or_insert(n) != n
            {
                return Err(invalid("unequal tuple leg lengths for parent"));
            }
            sum = sum.checked_add(n).ok_or(Error::PlanStale)?;
            leg.offsets.end(leg.buffer.total);
            flush |= leg.offsets.full();
            if !leg.prior.0.is_empty() && !leg.keys.is_empty() {
                store.read(|tx, _| {
                    let keys = leg.keys.keys().cloned().collect::<Vec<_>>();
                    if leg.prior.get_many(tx, &keys)?.iter().any(Option::is_some) {
                        return Err(invalid("duplicate output key in parent"));
                    }
                    Ok(())
                })?;
            }
            leg.prior = pages::Tree::default();
            leg.keys.clear();
        }
        if spec.delivery == OutputDelivery::Single
            && (if spec.routes { sum } else { aligned.unwrap_or(0) }) != 1
        {
            return Err(invalid("expected one result per parent"));
        }
        if flush {
            store.write(|tx, _| self.legs.values_mut().try_for_each(|leg| leg.offsets.flush(tx)))?;
        }
        Ok(())
    }

    fn advance<S>(
        &mut self,
        store: &Store<S>,
        spec: &Bundle,
        unit: &WriteUnit,
        parent: Option<u64>,
        group: Option<String>,
    ) -> Result<()> {
        if group.is_some() && (!spec.keyed || parent == self.parent) {
            return Err(invalid("unexpected group key"));
        }
        let Some(next) = parent else {
            if self.parent.is_some()
                || !matches!(unit.layout, Layout::Aligned(_))
                || spec.delivery != OutputDelivery::Single
                || spec.routes
            {
                return Err(invalid("missing output parent"));
            }
            self.dense = true;
            return Ok(());
        };
        if self.dense {
            return Err(invalid("mixed dense and parent output"));
        }
        if self.parent == Some(next) {
            return Ok(());
        }
        if self.parent.map_or(next != 0, |p| p.checked_add(1) != Some(next)) {
            return Err(invalid("out of order or missing parent"));
        }
        if self.parent.is_some() {
            self.close(store, spec)?;
        }
        self.ordinal = 0;
        self.scope.clear();
        if let Some(driver) = &mut self.driver {
            self.scope.extend(driver.next(store)?);
        } else if spec.keyed {
            let hash = group
                .filter(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
                .ok_or_else(|| invalid("missing group identity"))?;
            self.scope.extend(hash.as_bytes());
        } else {
            self.scope.extend(next.to_le_bytes());
        }
        self.parent = Some(next);
        Ok(())
    }

    fn finish<S>(&mut self, store: &Store<S>, spec: &Bundle, unit: &WriteUnit, scopes: u64) -> Result<()> {
        if let Layout::Aligned(root) | Layout::Expansion(root) = &unit.layout
            && scopes != root.rows
        {
            return Err(invalid("scope count differs from assigned input"));
        }
        if self.dense {
            if self.legs.values().any(|leg| leg.buffer.total != scopes) {
                return Err(invalid("incomplete dense tuple"));
            }
        } else {
            if self.parent.map_or(Some(0), |p| p.checked_add(1)) != Some(scopes) {
                return Err(invalid("incomplete parent coverage"));
            }
            if self.parent.is_some() {
                self.close(store, spec)?;
            }
        }
        Ok(())
    }
}

impl WriteUnit {
    pub(in crate::data) async fn outputs<S: ObjectStore>(
        &self,
        store: &Store<S>,
        spec: &Bundle,
        frames: impl Stream<Item = Result<OutputFrame>> + Send,
        current: impl Fn() -> Result<()> + Sync,
    ) -> Result<Written> {
        let mut pending = Parents::open(self, store, spec)?;
        let mut frames = std::pin::pin!(frames);
        let mut closed = None;
        let mut bytes = 0usize;
        while let Some(frame) = frames.try_next().await? {
            current()?;
            if !self.authorized.load(Ordering::Acquire) {
                return Err(Error::PlanStale);
            }
            if closed.is_some() {
                return Err(invalid("output after terminal"));
            }
            match frame {
                OutputFrame::Closed { scopes } => {
                    pending.finish(store, spec, self, scopes)?;
                    closed = Some(scopes);
                }
                OutputFrame::Batch { port, parent, group, batch } => {
                    pending.advance(store, spec, self, parent, group)?;
                    let leg = pending.legs.get_mut(&port).ok_or_else(|| invalid("unassigned output port"))?;
                    let n = batch.num_rows();
                    if !pending.dense && leg.count.is_some_and(|prior| prior == 0 || n == 0) {
                        return Err(invalid("duplicate or contradictory empty port"));
                    }
                    let count = leg.count.get_or_insert(0);
                    let start = if let Some(tags) = &mut pending.tags {
                        tags.append(store, leg.tag, n)?;
                        let start = pending.ordinal;
                        pending.ordinal = start.checked_add(n as u64).ok_or(Error::PlanStale)?;
                        start
                    } else {
                        *count
                    };
                    *count = count.checked_add(n as u64).ok_or(Error::PlanStale)?;
                    if let Some(children) = &mut leg.children {
                        let names = &spec.keys[&port];
                        if names.is_empty() {
                            for i in 0..n {
                                children.append(store, &pending.scope, &(start + i as u64).to_le_bytes())?;
                            }
                        } else {
                            let arrays = names
                                .iter()
                                .map(|i| batch.columns().get(*i).cloned().ok_or(Error::PlanStale))
                                .collect::<Result<Vec<_>>>()?;
                            for key in crate::data::codec::keys(&arrays)? {
                                if leg.keys.insert(key.clone(), "1".into()).is_some() {
                                    return Err(invalid("duplicate output key in parent"));
                                }
                                if leg.keys.len() == pages::LOOKUP_BATCH {
                                    store.write(|tx, _| {
                                        leg.prior.insert_unique(tx, std::mem::take(&mut leg.keys))
                                    })?;
                                }
                                children.append(store, &pending.scope, key.as_bytes())?;
                            }
                        }
                    }
                    bytes -= leg.buffer.bytes;
                    leg.buffer.push(self, store, batch, None).await?;
                    bytes += leg.buffer.bytes;
                    if bytes > 128 * MIB {
                        return Err(invalid("output ports exceed buffer budget"));
                    }
                }
            }
        }
        let scopes = closed.ok_or_else(|| invalid("missing output terminal"))?;
        let mut ready = Map::new();
        for (port, leg) in pending.legs {
            current()?;
            let (table, changes) = leg.buffer.finish(self, store).await?;
            ready.insert(port, (leg.offsets, table, changes, leg.children));
        }
        store.write(|tx, f| {
            current()?;
            self.active(tx, f)?;
            let routes = pending.tags.map(|tags| tags.finish(tx)).transpose()?;
            let mut offsets = Map::new();
            let mut ports = Map::new();
            let mut roots = Map::new();
            for (port, (ranges, mut table, changes, children)) in ready {
                if let Some(children) = children {
                    children.finish(tx, &mut table)?;
                }
                let key = ranges.finish(tx, scopes, pending.dense)?;
                offsets.insert(port.clone(), key.clone());
                let (receipt, root, _) = self.record(tx, f, table, changes, Some(key))?;
                ports.insert(port.clone(), receipt);
                roots.insert(port, root);
            }
            let order = pages::save(tx, &offsets)?;
            let coverage = history::bundle_coverage(history::coverage(scopes, &roots)?, order, routes)?;
            tx.put(Relation::Lease, &self.key, &(self.generation, Some(&ports)))?;
            Ok(Written { ports, roots, coverage, changes: None })
        })
    }
}
