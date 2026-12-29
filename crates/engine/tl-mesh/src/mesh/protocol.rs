//! Requests between peers. Each one has its own stream, which starts with a `Route`.
use serde::{Deserialize, Serialize};
use tl_core::Error;
use tl_types::{Extent, PackId, PackReceipt, PeerInfo, StageId, WorkUnit};

use crate::credit::Credit;
use crate::{BatchCommitRequest, BatchCommitResult};

#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Request {
    Heartbeat(PeerInfo),
    Dispatch(Box<WorkUnit>),
    Receipt(Box<PackReceipt>),
    /// The unit did not run to its end here, and has no receipt.
    UnitFailed(Box<WorkUnit>, Error),
    /// Cancel the run of the route.
    Cancel,
    Publish(Box<BatchCommitRequest>),
    /// Packs that the sender can serve, numbered from `start`. It no longer knows any before `oldest`.
    Packs {
        oldest: u64,
        start: u64,
        packs: Vec<PackId>,
    },
    /// Answered with one payload per extent. A `Stored` one means that the peer does not have it.
    Fetch {
        extents: Vec<Extent>,
        window: Credit,
    },
    /// Answered with the payloads of a partition from `from` on. `Waiting` comes first if this producer does
    /// not know the stage yet.
    Shuffle {
        stage: StageId,
        partition: u32,
        consumer: u32,
        from: u64,
        window: Credit,
    },
    /// A consumer that is not connected wants no more of a partition.
    Leave {
        stage: StageId,
        partition: u32,
        consumer: u32,
    },
}

/// Precedes the payloads of `Fetch` and `Shuffle`.
#[derive(Debug, Serialize, Deserialize)]
pub(super) enum Reply {
    Done,
    /// The answer takes a while, but this peer is there.
    Waiting,
    /// This peer cannot take the request now, and nothing of it was done.
    Declined,
    Cancelled(bool),
    Published(BatchCommitResult),
    /// How many packs of the sender are known now. It continues from there.
    Known(u64),
}
