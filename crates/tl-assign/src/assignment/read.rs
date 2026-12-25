//! Stored reads and live subscriptions share revocation and range checks.
use crate::assignment::*;
use tl_core::Hash;
use tl_stream::{RemoteInputs, call_permutation};
use tl_table::IssuedGrants;
mod pages;
mod projection;
mod residency;

/// A worker's inputs with the capabilities only their issuer keeps. The
/// wire bytes are exactly the plain inputs; nothing decodes this type.
#[derive(serde::Serialize)]
#[serde(transparent)]
pub struct IssuedInputs {
    pub inputs: RemoteInputs,
    /// Artifacts whose links authorize blob reads by this assignment.
    #[serde(skip)]
    pub(crate) approved: tl_core::Set<Hash>,
}

impl Slot {
    pub(super) fn shared(&self) -> bool {
        self.delivery.is_some_and(Delivery::shared)
    }
}

impl Slot {
    pub(super) fn bind(
        node: &OpNode,
        name: &str,
        table: &ResolvedTable,
        column: Option<usize>,
    ) -> Result<Self> {
        let mut schema = table.schema.clone();
        let projection = if matches!(&node.kind, OpKind::Sql(spec) if spec.system_inputs.contains(name)) {
            if column.is_some() {
                return Err(invalid("SQL metadata requires a row domain"));
            }
            let width = schema.len();
            schema.extend(tl_graph::ROW_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
            (width..schema.len()).collect()
        } else {
            column.into_iter().collect()
        };
        Ok(Self {
            root: table.root.clone().ok_or(Error::PlanStale)?,
            ready: ready::domain(node, name, table),
            schema,
            projection,
            delivery: node.input_delivery(name),
            pin: false,
        })
    }

    fn named_schema(&self, slot: &str) -> Result<Schema> {
        let mut schema = self.schema.clone();
        if let [field] = self.projection.as_slice() {
            schema.get_mut(*field).ok_or(Error::PlanStale)?.name = slot.into();
        }
        Ok(schema)
    }
}

impl<S: ObjectStore> JobAccess<S> {
    pub fn remote_inputs(&self) -> Result<IssuedInputs> {
        self.remote_inputs_with(None)
    }

    pub(super) fn remote_inputs_with(&self, restore: Option<&refresh::Restore>) -> Result<IssuedInputs> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        if self.refresh.is_some() {
            return Err(invalid("joined node needs a dense, materialized assignment"));
        }
        let outgoing = self.outbox.outgoing()?;
        let mut incoming = None;
        let mut direct = Map::new();
        let mut ordered = Map::new();
        let mut approved = tl_core::Set::new();
        let mut remaining = 65536usize;
        if let Some(peer) = &self.peer {
            for (slot, (column, source)) in &peer.remote {
                let pages = source.lock().map_err(|_| Error::PlanStale)?;
                if let Some(link) = &pages.pipe {
                    incoming = Some(link.clone());
                } else {
                    let (projection, artifacts) = pages.select(*column)?;
                    approved.extend(artifacts);
                    direct.insert(slot.clone(), projection);
                    if let Some(scope) = peer.arrival.get(slot)
                        && let Some(trace) = &pages.completion
                    {
                        remaining = remaining
                            .checked_sub(trace.len())
                            .ok_or_else(|| invalid("joined order exceeds metadata budget"))?;
                        ordered.insert(slot.clone(), call_permutation(*scope, trace)?);
                    }
                }
            }
        }
        let mut slots = Map::new();
        let mut allowed = Map::<Hash, tl_core::Set<usize>>::new();
        let mut gathered = Map::new();
        let mut record = |slot: &SlotKey, trace: &ready::Replay, rows: u64| -> Result<()> {
            remaining = remaining
                .checked_sub(usize::try_from(rows).map_err(|_| Error::PlanStale)?)
                .ok_or_else(|| invalid("joined order exceeds metadata budget"))?;
            let mut order = Vec::new();
            for start in (0..rows).step_by(1024) {
                let ordinals = trace.positions(&self.store, start, (start + 1024).min(rows), rows)?;
                order.extend(ordinals.into_iter().map(|p| p as u32));
            }
            ordered.insert(slot.clone(), order);
            Ok(())
        };
        if let Some(peer) = &self.peer {
            for (slot, (trace, rows)) in &peer.ordered {
                record(slot, trace, *rows)?;
            }
        }
        for (slot, input) in &self.slots {
            if let Some(trace) = &input.ready {
                record(slot, trace, input.root.rows)?;
            }
        }
        let mut selected = self.patches(restore)?;
        for (slot, input) in &self.slots {
            let root = input.root.content.clone();
            slots.insert(slot.clone(), (root.clone(), input.named_schema(slot)?, input.projection.clone()));
            let filter = if input.delivery == Some(Delivery::Latest) {
                Some(tl_table::Gather::Last)
            } else if let Layout::Patch(patch) = &self.write.layout {
                self.filtered_input(patch, input, selected.as_ref())?
            } else {
                self.write.gather(&self.store, &input.root, input.shared())?
            };
            if let Some(filter) = filter {
                let pages =
                    tl_table::tables(&self.store).gather_blocks(&input.root, filter, &mut remaining)?;
                let roots = tl_core::Set::from([root]);
                let blocks = pages.keys().copied().collect();
                let mut grant = IssuedGrants::projected(
                    &self.store,
                    &roots,
                    None,
                    None,
                    Some((&roots, &blocks)),
                    true,
                    |_, i| input.projection.contains(&i),
                )?;
                approved.append(&mut grant.approved);
                gathered.insert(slot.clone(), (grant.reads, pages.into_values().collect()));
            } else {
                allowed.entry(root).or_default().extend(&input.projection);
            }
        }
        let mut grants = self.grant_inputs(&allowed, selected.as_ref())?;
        grants.approved.append(&mut approved);
        if let Some(selected) = &mut selected {
            grants.approved.append(&mut selected.approved);
        }
        let widths = match (&self.write.layout, &selected) {
            (Layout::Patch(_), Some(s)) if s.plain.filtered.is_none() => {
                s.plain.rows.iter().map(Vec::len).collect()
            }
            (Layout::Aligned(parent) | Layout::Transient(Some(parent)), _) => {
                self.block_widths(&parent.content, &grants)?
            }
            (Layout::Live { cuts: Some(root), filtered: false, .. }, _)
                if self.peer.as_ref().is_some_and(|p| p.live_pipe()) =>
            {
                self.stored_widths(&root.content)?
            }
            (Layout::Spread(..), _) => match self.write.cuts(&self.store)? {
                Some(rows) => self.stored_widths(&rows.content)?,
                None => Vec::new(),
            },
            _ => Vec::new(),
        };
        let IssuedGrants { reads, approved, .. } = grants;
        let inputs = RemoteInputs {
            disk: None,
            blob_disk: None,
            pinned: self.pinned_roots(),
            pin_blobs: self.pin_blobs,
            completion_order: self.feed.by_completion(),
            ready_scope: self.feed.arrival.keys().next().copied(),
            deltas: Default::default(),
            subscribers: self.outbox.ports.keys().cloned().collect(),
            incoming,
            outgoing,
            pipes: Default::default(),
            closed_iterator: self.closed_iterator(),
            recovery_size: self.recovery_size(),
            live_recovery: self.live_recovery(),
            holds_rows: self.holds_rows(),
            replay: self.remote_recovery()?,
            actor: self.journal.as_ref().map(|j| j.assignment(&self.store)).transpose()?,
            bundle: self.has_bundle(),
            selected: selected.map(|s| s.plain),
            selection: None,
            fields: self.fields()?,
            slots,
            grants: reads,
            widths,
            direct,
            ordered,
            gathered,
        };
        Ok(IssuedInputs { inputs, approved })
    }
}

impl<S> JobAccess<S> {
    pub fn record_failure_logs(&self, lines: Vec<tl_work::LogLine>) -> Result<()> {
        let mut slot = self.diagnostics.lock().map_err(|_| Error::PlanStale)?;
        if !slot.is_empty() || lines.is_empty() || lines.len() > tl_work::LogLine::LINES {
            return Err(invalid("unexpected failure logs"));
        }
        *slot = lines;
        Ok(())
    }

    pub fn take_failure_logs(&self) -> Result<Vec<tl_work::LogLine>> {
        let mut slot = self.diagnostics.lock().map_err(|_| Error::PlanStale)?;
        Ok(std::mem::take(&mut *slot))
    }

    pub(crate) fn partition_cache(&self) -> Option<tl_pack::PartitionCache> {
        self.store.payloads().residency().partitions()
    }
    pub(crate) fn fields(&self) -> Result<Map<SlotKey, Field>> {
        let mut fields = self
            .slots
            .iter()
            .filter_map(|(slot, input)| {
                let [index] = input.projection.as_slice() else { return None };
                Some(
                    input
                        .schema
                        .get(*index)
                        .cloned()
                        .map(|field| (slot.clone(), field))
                        .ok_or(Error::PlanStale),
                )
            })
            .collect::<Result<Map<_, _>>>()?;
        if let Some(peer) = &self.peer {
            fields.extend(peer.fields.clone());
        }
        Ok(fields)
    }
}
impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) fn open_input(
        &self,
        slot: &str,
        unit: &UnitKey,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        if self.refresh.is_some() {
            return Err(invalid("input selection has not been resolved"));
        }
        if let Some(peer) = &self.peer
            && !self.slots.contains_key(slot)
        {
            if unit != &self.unit {
                return Err(Error::PlanStale);
            }
            let frames = peer.open(slot)?;
            let frames = match peer.ordered.get(slot) {
                Some((tree, rows)) => {
                    crate::assignment::ready::replay(self.store.clone(), frames, tree.clone(), *rows)
                }
                None => frames,
            };
            return self.guard(frames);
        }
        let input = self
            .slots
            .get(slot)
            .filter(|_| unit == &self.unit)
            .ok_or_else(|| invalid("input outside job grant"))?;
        let schema = input.named_schema(slot)?;
        let scan = Scan { root: &input.root.content, schema: &schema, projection: &input.projection };
        let selected = if input.delivery == Some(Delivery::Latest) {
            Some(tl_table::Gather::Last)
        } else {
            self.write.gather(&self.store, &input.root, input.shared())?
        };
        let store = self.read_store(input.pin);
        let frames = match selected {
            Some(selection) => tl_table::tables(&store).gather(scan, selection)?,
            None => tl_table::tables(&store).scan(scan),
        };
        let frames = match &input.ready {
            Some(tree) if !input.projection.is_empty() => {
                crate::assignment::ready::replay(self.store.clone(), frames, tree.clone(), input.root.rows)
            }
            _ => frames,
        };
        self.guard(frames)
    }
}
