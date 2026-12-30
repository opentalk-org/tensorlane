//! Shared manifest, storage, execution, mesh, and maintenance data types.
//! Pure values only; keeps `engine/` siblings decoupled.
#![forbid(unsafe_code)]

mod answers;
mod block;
mod cbor;
mod exec;
mod handle;
mod meta;
mod proof;
mod storage;
mod table;
mod work;

pub use answers::Answers;
pub use block::{BlockMeta, ColumnMeta, Stat, Stats};
pub use cbor::{decode_cbor, decode_cbor_compact, encode_cbor, encode_cbor_compact};
pub use exec::{
    ActorCheckpoint, Completion, FailedRunRecord, GcMode, GcReport, InboxEntry, Journal, LogLine,
    LoopCheckpoint, PackReceipt, ParentOffset, PeerId, PeerInfo, PortCompletion, PortOutput, PortRoutes,
    RouteRun, RunRecord, RunStatus, ShareSpec, StageId, UnitDetails, UnitKey, UnitUsage, WorkUnit,
};
pub use handle::TableHandle;
pub use meta::{CommitMeta, Emitted, Gaps, NodeResult, NodeState, Read, RowOrigin, RowSource, Unkept};
pub use proof::{CompletionProof, Coverage, Observations, TableChanges, WorkIndex};
pub use storage::{
    BlobExtent, BlobGen, BlobKey, BlobLocation, CasToken, Extent, OriginId, OriginStore, PackId, PagePtr,
    RawHash, RefEnvelope,
};
pub use table::{
    AutoDropRecord, Commit, InboxWatermark, KeepMap, OverlaySlice, ReadSet, TableRoot, TargetKey,
    VisibilityMask,
};
pub use work::{
    MaskSpec, RetryMap, RowFilter, SliceAction, StageWork, ValueMode, ValuePolicy, WorkKind, WorkVolume,
};
