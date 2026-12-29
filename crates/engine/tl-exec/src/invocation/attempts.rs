//! A deadline or bounded attempt applies to one scalar, vector or collection.
//! Preserve the admitted membership and ordering when splitting physical pages.
use super::*;
use crate::groups::Groups;
use arrow_array::UInt32Array;
use tl_core::runtime;
use tl_graph::InvocationScope;

fn isolated(op: &OpNode) -> bool {
    op.hints.contains_key("timeout") || op.hints.get("retries").is_some_and(|n| n != "1")
}

/// One independent part of an already checked invocation. Its outer
/// checker validates the ordered parent stream and canonical group keys.
pub struct Replica<'a> {
    pub start: usize,
    scopes: u64,
    input: Invocation<'a>,
}

impl Replica<'_> {
    pub fn scopes(&self) -> u64 {
        self.scopes
    }

    pub async fn invoke(self, worker: &mut impl WorkerCall, sink: &mut impl Output) -> Result<()> {
        // The gaps of a failed map move to positions of the outer call.
        let previous = sink.missing().map_or(0, |gaps| gaps.len());
        let result = self.input.checked(worker, sink, 0, self.scopes, Groups::default()).await;
        let mut failure = None;
        settle(sink, result, previous, self.start as u64, &mut failure)?;
        failure.map_or(Ok(()), Err)
    }
}

impl<'a> Invocation<'a> {
    pub(super) fn slice(&self, start: usize, count: usize) -> Self {
        let pages = self
            .batches
            .iter()
            .map(|(slot, b)| {
                let batch =
                    if self.binding.operation.side_slot(slot) { b.clone() } else { b.slice(start, count) };
                (slot.clone(), batch)
            })
            .collect();
        Self { spent: self.spent, ..self.binding.projected(pages) }
    }

    /// Rows of one isolated physical call: a vector, or a row, per process.
    fn isolated_rows(&self, worker: &impl WorkerCall) -> usize {
        (self.width().unwrap_or(1) as usize).saturating_mul(worker.parallelism().max(1))
    }

    /// Borrow row ranges on vector boundaries, or gather each collection
    /// using the same membership computed for the outer output checker.
    pub fn split(
        mut self,
        scopes: u64,
        replicas: usize,
    ) -> Result<impl Iterator<Item = Result<Replica<'a>>>> {
        if replicas == 0 || !self.binding.operation.replicable() || self.cursors.slots().len() != 0 {
            return Err(invalid("expected independent closed calls"));
        }
        let rows = usize::try_from(scopes).map_err(runtime)?;
        let width = self.width().unwrap_or(1) as usize;
        let batches = rows.div_ceil(width);
        let mut groups = if self.call().scope == InvocationScope::Row {
            if self.batches.get("row").is_none_or(|b| b.num_rows() != rows) {
                return Err(invalid("replica row count differs from assignment"));
            }
            None
        } else {
            let memberships = std::mem::take(&mut self.memberships);
            Some(Partition::new(&self, memberships)?)
        };
        let parts = if groups.is_some() { rows } else { replicas.min(batches) };
        Ok((0..parts).map(move |i| {
            if let Some(groups) = &mut groups {
                return Ok(Replica { start: i, scopes: 1, input: groups.next(&self, i as u64)? });
            }
            let start = (i * batches / parts) * width;
            let end = (((i + 1) * batches / parts) * width).min(rows);
            Ok(Replica { start, scopes: (end - start) as u64, input: self.slice(start, end - start) })
        }))
    }

    pub(crate) async fn invoke_at(
        self,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        base: u64,
    ) -> Result<u64> {
        // Isolate timed and retried calls so successful neighbours never
        // replay. Preserve vector width and the logical parent offset.
        let op = self.binding.operation;
        let rows = self.batches.get("row").map_or(0, RecordBatch::num_rows);
        let map = self.shape() == ComputeShape::Map1To1;
        if rows <= self.isolated_rows(worker)
            || !matches!(self.shape(), ComputeShape::Map1To1 | ComputeShape::Expand1ToN)
            || !isolated(op)
        {
            return self.invoke_batch(worker, output, base).await;
        }
        if map
            && output.missing().is_some()
            && let Some(concurrency) = super::overlap::concurrency(&self)
        {
            // Every row must start at once: waiting for a free slot inside a
            // worker would count against its deadline.
            return self.overlap(worker, output, base, concurrency * worker.parallelism().max(1)).await;
        }
        // A slice that exhausted its attempts records its rows as failed and
        // the remaining slices still run. Positions are relative to this page.
        let mut failure = None;
        let mut start = 0;
        while start < rows {
            // A slice that ran out of memory narrows the ones after it.
            let count = self.isolated_rows(worker).min(rows - start);
            let offset = base.checked_add(start as u64).ok_or_else(|| invalid("scope count overflow"))?;
            let previous = output.missing().map_or(0, |m| m.len());
            let result = self.slice(start, count).invoke_batch(worker, output, offset).await.map(|_| ());
            settle(output, result, previous, start as u64, &mut failure)?;
            start += count;
        }
        failure.map_or(Ok(rows as u64), Err)
    }

    pub(super) async fn invoke_batch(
        mut self,
        worker: &mut impl WorkerCall,
        output: &mut impl Output,
        base: u64,
    ) -> Result<u64> {
        crate::driver::active(worker)?;
        let replicated = worker.parallelism() > 1;
        let separate = isolated(self.binding.operation)
            && !replicated
            && matches!(self.shape(), ComputeShape::Reduce | ComputeShape::ManyToMany);
        let mut memberships = Map::new();
        let (scopes, groups) = match self.shape() {
            ComputeShape::Map1To1 | ComputeShape::Expand1ToN => {
                (self.batches.get("row").map_or(0, RecordBatch::num_rows) as u64, Default::default())
            }
            ComputeShape::Reduce | ComputeShape::ManyToMany => crate::groups::Groups::expected(
                self.binding.call,
                &mut self.batches,
                &self.cursors,
                self.binding.domains.as_deref(),
                self.window_key.as_ref().map(|key| (key, base)),
                (separate || replicated || self.binding.runtime == Runtime::Rust || !self.order.is_empty())
                    .then_some(&mut memberships),
            )?,
            _ => (1, Default::default()),
        };
        if matches!(self.shape(), ComputeShape::Reduce | ComputeShape::ManyToMany) {
            if scopes == 0 {
                return Ok(0);
            }
            crate::groups::check_sides(self.call(), self.batches())?;
        }
        crate::groups::apply(
            self.binding.call,
            &mut self.batches,
            &memberships,
            std::mem::take(&mut self.order),
        )?;
        if separate && scopes > 1 {
            let mut rows = Partition::new(&self, memberships)?;
            for ordinal in 0..scopes {
                let part = rows.next(&self, ordinal)?;
                let position = base.checked_add(ordinal).ok_or_else(|| invalid("scope count overflow"))?;
                part.checked(worker, output, position, 1, groups.one(ordinal)?).await?;
            }
            return Ok(scopes);
        }
        if self.runtime() == Runtime::Rust || replicated {
            self.memberships = memberships;
        }
        self.checked(worker, output, base, scopes, groups).await?;
        Ok(scopes)
    }
}

struct Domain {
    slots: Vec<SlotKey>,
    rows: Vec<(u32, u32)>,
    offset: usize,
}

struct Partition {
    domains: Map<SlotKey, Domain>,
    keyed: bool,
}

impl Partition {
    fn new(input: &Invocation<'_>, mut memberships: Map<SlotKey, Vec<u32>>) -> Result<Self> {
        let keys = match input.call().scope {
            InvocationScope::Keyed { keys } | InvocationScope::Window { keys, .. } => keys,
            InvocationScope::Ranks { .. } => 0,
            _ => return Err(invalid("unexpected multi-call collection")),
        };
        let mut domains = Map::new();
        for (_, domain, _, slots) in crate::cursors::collections(input.call()) {
            if !domains.contains_key(domain) {
                let n = u32::try_from(crate::groups::rows(input.batches(), domain)?).map_err(runtime)?;
                let mut rows = match input.call().scope {
                    InvocationScope::Ranks { count, .. } => {
                        (0..n).map(|i| (i % count, i)).collect::<Vec<_>>()
                    }
                    InvocationScope::Window { keys: 0, count } => (0..n).map(|i| (i / count, i)).collect(),
                    _ => {
                        let ids = memberships
                            .remove(domain)
                            .filter(|m| m.len() == n as usize)
                            .ok_or_else(|| invalid("incomplete group partition"))?;
                        ids.into_iter().zip(0..n).collect()
                    }
                };
                rows.sort_unstable();
                let fields = (0..keys).map(|k| CallSpec::group_slot(domain, k as usize)).collect();
                domains.insert(domain.clone(), Domain { slots: fields, rows, offset: 0 });
            }
            domains.get_mut(domain).unwrap().slots.extend(slots);
        }
        Ok(Self { domains, keyed: keys != 0 })
    }

    fn next<'a>(&mut self, input: &Invocation<'a>, ordinal: u64) -> Result<Invocation<'a>> {
        let mut part = Invocation { spent: input.spent, ..input.binding.projected(input.batches.clone()) };
        for (domain, data) in &mut self.domains {
            let start = data.offset;
            while data.rows.get(data.offset).is_some_and(|(id, _)| u64::from(*id) == ordinal) {
                data.offset += 1;
            }
            let n = data.offset - start;
            let ids = UInt32Array::from_iter_values(data.rows[start..data.offset].iter().map(|(_, i)| *i));
            for slot in &data.slots {
                let batch =
                    input.batches.get(slot).ok_or_else(|| invalid("unknown collection projection"))?;
                let values = arrow_select::take::take_record_batch(batch, &ids).map_err(runtime)?;
                part.batches.insert(slot.clone(), values);
            }
            part.batches.insert(domain.clone(), input.batches[domain].slice(0, n));
            if self.keyed && input.runtime() == Runtime::Rust {
                part.memberships.insert(domain.clone(), vec![0; n]);
            }
        }
        Ok(part)
    }
}
