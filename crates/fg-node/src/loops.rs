//! Loop components (core-model §5): the members of a feedback loop run as one stage set in one
//! lease and read each other live in arrival order. The component is one chain, keyed by the
//! loop key (`fg_logic::loops::loop_key`, over member keys and external inputs). A link closes in
//! each commit round that saw a member checkpoint. Its input digest covers only external inputs,
//! so retractions inside the loop never invalidate it, and its state is a blob of every resumable
//! member's latest checkpoint. A restart starts every member from the loop's last link.
#![allow(dead_code)] // Wired by N-cell's `engine::build` (request R3).

use crate::chain::{Chain, Start};
use crate::range::{Out, Sink};
use arrow_array::RecordBatch;
use fg_model::ids::Key;
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::{Error, Result};
use std::collections::BTreeMap;

/// The chain of one loop component.
pub(crate) struct Loop {
    chain: Chain,
    /// Each resumable member's latest checkpoint blob, by member name.
    members: BTreeMap<String, Option<String>>,
    /// A member checkpointed since the last link.
    dirty: bool,
}

impl Loop {
    /// `start.call_key` is the loop key; `members` are the resumable members.
    pub fn new(start: Start, members: &[&str], read_version: u64) -> Loop {
        let chain = Chain::open(start.call_key, ChainKind::Loop, read_version, start);
        let members = members.iter().map(|m| (m.to_string(), None)).collect();
        Loop { chain, members, dirty: false }
    }

    /// The blob of the last link's member checkpoints, which `resume` decodes; `None` starts
    /// every member fresh.
    pub fn state(&self) -> Option<&str> {
        self.chain.state.as_deref()
    }

    /// Each member's checkpoint from the bytes of the loop's state blob.
    pub fn resume(&mut self, bytes: &[u8]) -> Result<&BTreeMap<String, Option<String>>> {
        let stored: BTreeMap<String, Option<String>> =
            serde_json::from_slice(bytes).map_err(|e| Error::Corrupt(format!("loop state: {e}")))?;
        for (m, state) in stored {
            if let Some(s) = self.members.get_mut(&m) {
                *s = state;
            }
        }
        Ok(&self.members)
    }

    /// Rows of external input `producer`: the only reads a loop link hashes.
    pub fn external(&mut self, producer: u32, batch: &RecordBatch) -> Result<()> {
        self.chain.read(producer, batch)
    }

    /// External input `producer` ended.
    pub fn end(&mut self, producer: u32) {
        self.chain.end(producer)
    }

    /// Member `member` checkpointed to blob `hash`.
    pub fn checkpoint(&mut self, member: &str, hash: String) {
        if let Some(s) = self.members.get_mut(member) {
            (*s, self.dirty) = (Some(hash), true);
        }
    }

    /// A commit round: closes a link when a member checkpointed since the last one.
    pub async fn round(&mut self, sink: &mut dyn Sink) -> Result<Option<Key>> {
        if !std::mem::take(&mut self.dirty) {
            return Ok(None);
        }
        let bytes = serde_json::to_vec(&self.members).map_err(|e| Error::Invalid(e.to_string()))?;
        let closed = self.chain.close(Some(sink.blob(bytes).await?));
        let key = closed.link.key;
        sink.put(Out::Link(closed.link));
        Ok(Some(key))
    }

    /// Every returning member returned: the last round's link, then the chain record.
    pub async fn finish(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.round(sink).await?;
        for l in self.chain.finish() {
            sink.put(Out::Void(l.file, (l.row..l.row + l.n).collect()));
        }
        sink.put(Out::Chain(self.chain.record(ChainStatus::Returned)));
        Ok(())
    }
}
