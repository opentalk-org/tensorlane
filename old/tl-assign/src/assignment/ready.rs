//! A concurrent map can forward the checked result immediately. One scoped
//! writer restores input order for persistence, recording the permutation
//! only where a subscriber saw a different order.
use crate::assignment::*;
use tl_core::Hash;
use tl_graph::{Arg, InvocationScope};
use tl_pack::OutputFrame;
use tl_stream::{SEQUENCE_PAGE, SEQUENCE_WINDOW, Sequence, reorder_frames};

const _: () = assert!(SEQUENCE_PAGE == tl_owner::MAX_PAGE as u64);

impl<S> JobAccess<S> {
    /// Read only the assigned closed domain. The driver has already
    /// admitted materialization under its per-row membership budget.
    pub(crate) fn delivery_order(
        &self,
        unit: &UnitKey,
        domain: &str,
        rows: usize,
    ) -> Result<Option<Vec<u32>>> {
        let slot = self
            .slots
            .get(domain)
            .filter(|s| unit == &self.unit && s.projection.is_empty() && s.root.rows == rows as u64)
            .ok_or(Error::PlanStale)?;
        let Some(trace) = &slot.ready else { return Ok(None) };
        if rows > (128 << 20) / 64 {
            return Err(invalid("closed order exceeds group capacity"));
        }
        current(&self.state)?;
        self.write.live(&self.store)?;
        let mut sequence = Vec::with_capacity(rows);
        let rows = rows as u64;
        for start in (0..rows).step_by(SEQUENCE_PAGE as usize) {
            let ordinals = trace.positions(&self.store, start, (start + SEQUENCE_PAGE).min(rows), rows)?;
            sequence.extend(ordinals.into_iter().map(|pos| pos as u32));
        }
        Ok(Some(sequence))
    }

    /// The checked worker may tag each completed parent only when the
    /// granted writer can preserve canonical order for all other readers.
    pub fn completion_order(&self) -> bool {
        self.feed.by_completion()
    }
}

/// Pages of a map's recorded completion order, by page ordinal.
#[derive(Default)]
struct Trace(tl_owner::Tree);

impl Trace {
    fn flush<S>(&mut self, access: &JobAccess<S>, seq: &mut Sequence) -> Result<()> {
        if seq.deltas.is_empty() {
            return Ok(());
        }
        access.store.write(|tx, f| {
            access.write.active(tx, f)?;
            self.save(tx, seq.delivered, &seq.deltas)
        })?;
        seq.deltas.clear();
        Ok(())
    }

    fn save(&mut self, tx: &dyn tl_db::Transaction, delivered: u64, deltas: &[u8]) -> Result<()> {
        // Store only pages with exceptions. The page index and bytes are
        // independent of worker frame boundaries and physical table blocks.
        let key = tl_owner::ordinal_key((delivered - 1) / SEQUENCE_PAGE);
        let digest = tl_owner::save_page_bytes(tx, deltas)?;
        self.0.insert_unique(tx, Map::from([(key, digest)]))
    }
}

impl<S> JobAccess<S> {
    /// Validate a map completion trace and save its pages in `tx`. The
    /// caller passes the transaction that finishes the output, so the trace
    /// commits atomically with the lease receipt. A separate transaction
    /// after the receipt would find the lease closed.
    pub(super) fn accept_trace(
        &self,
        tx: &dyn tl_db::Transaction,
        rows: u64,
        deltas: Option<&[u8]>,
    ) -> Result<Option<Hash>> {
        if self.completion_order() != deltas.is_some() {
            return Err(invalid("unexpected map completion trace"));
        }
        let Some(deltas) = deltas.filter(|d| !d.is_empty()) else { return Ok(None) };
        if rows > SEQUENCE_PAGE || deltas.len() as u64 != rows {
            return Err(invalid("incomplete map permutation"));
        }
        let mut seen = vec![false; deltas.len()];
        let order = deltas
            .iter()
            .enumerate()
            .map(|(i, &d)| {
                let target = i.checked_add_signed(d as i8 as isize).ok_or(Error::PlanStale)?;
                let used = seen.get_mut(target).ok_or(Error::PlanStale)?;
                if std::mem::replace(used, true) || i.abs_diff(target) >= SEQUENCE_WINDOW as usize {
                    return Err(invalid("invalid map permutation"));
                }
                Ok(target as u32)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut trace = Trace::default();
        trace.save(tx, rows, deltas)?;
        if let Some(pages) = self.outbox.ports.get("") {
            pages.lock().map_err(|_| Error::PlanStale)?.completion = Some(order);
        }
        Ok(Some(trace.0.0))
    }
}

impl<S: ObjectStore> JobAccess<S> {
    pub(super) async fn persist_ready(
        &self,
        frames: impl Stream<Item = Result<OutputFrame>> + Send,
    ) -> Result<Map<String, PortReceipt>> {
        self.begin()?;
        let mut sequence = Sequence::default();
        let mut trace = Trace::default();
        let state = (frames.boxed(), &mut sequence, &mut trace);
        let batches = stream::try_unfold(state, |(mut frames, seq, trace)| async move {
            let next = seq
                .next_frame(
                    &mut frames,
                    &self.feed,
                    || {
                        current(&self.state)?;
                        if !self.write.authorized.load(std::sync::atomic::Ordering::Acquire) {
                            return Err(Error::PlanStale);
                        }
                        Ok(())
                    },
                    |seq| trace.flush(self, seq),
                )
                .await?;
            Ok(next.map(|batch| (batch, (frames, seq, trace))))
        });
        let (receipt, root, changes) = self
            .write
            .persist(
                &self.store,
                Destination { output: self.write.output.output.clone(), unit: self.unit.clone() },
                batches,
                || current(&self.state),
            )
            .await?;
        let trace = (!trace.0.0.is_empty()).then_some(trace.0.0);
        let receipt = self.seal_dense(receipt, root, changes, trace).await?;
        Ok(Map::from([(String::new(), receipt)]))
    }
}

struct Page {
    index: u64,
    deltas: Vec<u8>,
}

#[derive(Clone)]
pub(super) struct Replay {
    directory: tl_owner::Tree,
    page: Arc<Mutex<Option<Page>>>,
}

impl Replay {
    pub(super) fn new(hash: Hash) -> Self {
        Self { directory: tl_owner::Tree(hash), page: Default::default() }
    }

    pub(super) fn positions<S>(&self, store: &Owner<S>, start: u64, end: u64, rows: u64) -> Result<Vec<u64>> {
        let index = start / SEQUENCE_PAGE;
        let mut guard = self.page.lock().map_err(|_| Error::PlanStale)?;
        if guard.as_ref().is_none_or(|page| page.index != index) {
            let bytes = store.read(|tx, _| {
                let Some(hash) = self.directory.get(tx, &tl_owner::ordinal_key(index))? else {
                    return Ok(Vec::new());
                };
                let bytes = tl_owner::load_page_bytes(tx, &hash)?;
                if bytes.len() as u64 != (rows - index * SEQUENCE_PAGE).min(SEQUENCE_PAGE) {
                    return Err(Error::PlanStale);
                }
                Ok(bytes)
            })?;
            *guard = Some(Page { index, deltas: bytes });
        }
        let bytes = &guard.as_ref().unwrap().deltas;
        if bytes.is_empty() {
            return Ok((start..end).collect());
        }
        (start..end)
            .map(|pos| {
                let delta = bytes[(pos % SEQUENCE_PAGE) as usize] as i8;
                pos.checked_add_signed(i64::from(delta)).filter(|n| *n < rows).ok_or(Error::PlanStale)
            })
            .collect()
    }
}

pub(super) fn domain(node: &OpNode, slot: &str, table: &ResolvedTable) -> Option<Replay> {
    if slot.starts_with("group:")
        && !slot.contains('.')
        && matches!(&node.kind, OpKind::Compute { call, .. } if call.order == tl_graph::InputOrder::Ready)
    {
        table.ready.clone().map(Replay::new)
    } else {
        None
    }
}

// Use the driving slot's recorded permutation for every projection in
// that domain. A shared, broadcast or latest argument never inherits it.
pub(super) fn bind(
    node: &OpNode,
    slots: &mut Map<SlotKey, Slot>,
    mut peer: Option<&mut peer::LiveInputs>,
) -> Result<()> {
    if node.ready_scope() != Some(InvocationScope::Global) || slots.is_empty() {
        return Ok(());
    }
    let OpKind::Compute { call, .. } = &node.kind else { return Err(Error::PlanStale) };
    for arg in call.args.values() {
        let Arg::Input { delivery: Delivery::Iterator | Delivery::List, domain, value } = arg else {
            continue;
        };
        let Some(driver) = slots.get(domain) else { continue };
        let Some(replay) = driver.ready.clone() else { continue };
        let rows = driver.root.rows;
        for slot in value.slots() {
            if let Some(input) = slots.get_mut(slot) {
                input.ready = Some(replay.clone());
            } else {
                // A temporary aligned projection can remain a live peer.
                let peer = peer.as_mut().ok_or(Error::PlanStale)?;
                peer.ordered.insert(slot.clone(), (replay.clone(), rows));
            }
        }
    }
    Ok(())
}

pub(super) fn replay<S: ObjectStore + Clone + 'static>(
    store: Owner<S>,
    frames: BoxStream<'static, Result<RecordBatch>>,
    trace: Replay,
    rows: u64,
) -> BoxStream<'static, Result<RecordBatch>> {
    reorder_frames(frames, rows, move |start, end| trace.positions(&store, start, end, rows))
}

#[cfg(test)]
mod tests;
