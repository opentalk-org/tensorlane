//! Open inputs can have an unknown length, but their producer, projection
//! and lease are fixed. A planner blocker alone is never executable.
use super::*;

impl Execution {
    pub(super) fn validate_peer(&self) -> Result<()> {
        let WorkVolume::Dynamic { blocked_by } = &self.stage.volume else { unreachable!() };
        let mut ids = Set::new();
        let valid_work = match &self.operation.kind {
            OpKind::Union => matches!(self.stage.work, WorkKind::Dynamic),
            OpKind::Compute { call, .. } if call.scope == InvocationScope::Once => {
                matches!(self.stage.work, WorkKind::Source)
            }
            _ => matches!(
                (self.operation.stream_driver(), &self.stage.work),
                (Some(_), WorkKind::Dynamic) | (None, WorkKind::Bucketed)
            ),
        };
        if !self.operation.pulls_from(blocked_by)
            || !valid_work
            || !matches!(self.stage.mask,MaskSpec::None)
            || !matches!(self.stage.row_filter,tl_work::RowFilter::All)
            || !self.stage.checkpoints.is_empty()
            || self.units.len() != 1
            || !self.inputs.iter().all(|(slot, input)| {
                if blocked_by.contains(&self.operation.inputs[slot].node) {
                    matches!(input, JobInput::Peer { worker, stream } if !worker.0.is_empty() && !stream.is_empty() && ids.insert(stream))
                } else {
                    matches!(input, JobInput::Actor { .. })
                        || matches!(input, JobInput::Stored(artifacts) if artifacts.len() == 1 && !artifacts[0].0.is_empty())
                }
            })
        {
            return Err(invalid("expected an admitted live subscription"));
        }
        Ok(())
    }
}

/// Only sent on the authenticated node channel, never included in a lease,
/// echoed in errors or persisted. An absent address selects the producer.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerGrant {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub verifier: [u8; 32],
    pub other: Hash,
    pub scope: Hash,
    pub run: String,
    pub checksum: Hash,
    pub stream: Option<Map<SlotKey, Option<usize>>>,
    /// One pinned projection per peer and assignment. Each boolean
    /// allows files referenced by that particular column.
    pub ranges: Vec<(Hash, bool)>,
    pub retained: bool,
    pub resume: bool,
    pub signature: String,
    pub expires_at_s: u64,
    pub address: Option<String>,
    pub relay: Option<RelayGrant>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayGrant {
    pub address: String,
    pub cert: Vec<u8>,
    pub token: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryAssignment<Q> {
    pub id: String,
    pub expires_at_s: u64,
    pub request: Q,
}

/// External tags preserve typed integer keys in signed column maps.
#[derive(Serialize, Deserialize)]
pub enum QueryTask<Q, V, R = (), P = ()> {
    Doctor,
    Projection(P),
    Range(R),
    Query(Q),
    Verify(V),
}
