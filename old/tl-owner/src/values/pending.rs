//! L0 rides inside result objects. Recorded rows wait here, shared by every
//! job of this owner process, until the next result upload carries them as
//! extra artifacts of the same pack: no extra PUT. A writer that finishes
//! without uploading flushes them itself, and a bounded buffer flushes early.
use super::segment::{Inline, Row, ValueSegment};
use crate::Owner;
use bytes::Bytes;
use std::sync::{Arc, Mutex};
use tl_core::{Error, Result};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

/// Buffered L0 bytes before a writer must flush them on its own.
pub(super) const PENDING: usize = 16 << 20;

pub(super) struct Level0 {
    pub op: String,
    pub rows: Vec<Row>,
    pub inline: Vec<Inline>,
    pub schema: Vec<u8>,
}

#[derive(Default)]
pub(crate) struct State {
    entries: Vec<Level0>,
    bytes: usize,
    /// Probed keys and hits since the last compaction decision, in memory.
    pub(super) probes: u64,
    pub(super) hits: u64,
}

#[derive(Clone, Default)]
pub struct PendingValues(pub(super) Arc<Mutex<State>>);

/// Segments to register once the pack that carries them is attached.
pub(crate) type Carried = Vec<(String, ValueSegment)>;

impl PendingValues {
    pub(super) fn push(&self, entry: Level0) -> Result<bool> {
        let mut state = self.0.lock().map_err(|_| Error::PlanStale)?;
        let size = |r: &Row| r.0.len() + r.1.len() + r.2.len();
        state.bytes += entry.rows.iter().chain(&entry.inline).map(size).sum::<usize>();
        state.entries.push(entry);
        Ok(state.bytes > PENDING)
    }

    fn take(&self) -> Result<Vec<Level0>> {
        let mut state = self.0.lock().map_err(|_| Error::PlanStale)?;
        state.bytes = 0;
        Ok(std::mem::take(&mut state.entries))
    }

    /// Forget buffered rows after a failed flush; they only cost reuse.
    pub fn discard(&self) {
        if let Ok(mut state) = self.0.lock() {
            state.entries.clear();
            state.bytes = 0;
        }
    }

    pub(super) fn record(&self, probes: usize, hits: usize) {
        if let Ok(mut state) = self.0.lock() {
            state.probes += probes as u64;
            state.hits += hits as u64;
        }
    }
}

impl<S: ObjectStore> Owner<S> {
    /// Move every pending L0 segment into a result pack about to upload.
    pub fn carry_values(&self, pack: &mut Vec<(ArtifactId, Bytes)>) -> Result<Carried> {
        let mut carried = Vec::new();
        for entry in self.values.take()? {
            for (segment, items) in ValueSegment::build_all(&entry.rows, entry.inline, entry.schema, false)? {
                pack.extend(items);
                carried.push((entry.op.clone(), segment));
            }
        }
        Ok(carried)
    }

    /// Register carried segments after their pack is attached.
    pub fn register_values(&self, carried: Carried) -> Result<()> {
        if carried.is_empty() {
            return Ok(());
        }
        self.write(|tx, _| {
            for (op, segment) in carried.iter().filter(|(_, s)| !s.filter.is_empty()) {
                super::records::append(tx, op, std::slice::from_ref(segment))?;
            }
            Ok(())
        })
    }

    /// Persist L0 rows no result upload carried. Inline-only rows need no
    /// object at all. The index is disposable: a failure only costs reuse.
    pub async fn flush_values(&self) -> Result<()> {
        let mut pack = Vec::new();
        let carried = self.carry_values(&mut pack)?;
        if !pack.is_empty() {
            self.upload("tables", &pack, false).await?;
        }
        self.register_values(carried)
    }
}
