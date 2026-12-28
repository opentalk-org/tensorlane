//! Shared manifest, storage, execution, mesh, and maintenance data types.
//! Pure values only; keeps `engine/` siblings decoupled.
#![forbid(unsafe_code)]

mod exec;
mod storage;
mod table;

pub use exec::{
    ActorCheckpoint, CacheProgramRule, Completion, FailedRunRecord, GcMode, GcReport, InboxEntry,
    LoopCheckpoint, PackReceipt, ParentOffset, PeerId, PeerInfo, PortCompletion, RunRecord, RunStatus,
    ShareSpec, StageId, UnitKey, WorkUnit,
};
pub use storage::{
    BlobExtent, BlobGen, BlobKey, BlobLocation, CasToken, Extent, OriginId, OriginStore, PackId, PagePtr,
    RawHash, RefEnvelope,
};
pub use table::{
    AutoDropRecord, Commit, InboxWatermark, OverlaySlice, ReadSet, TableHandle, TableRoot, TargetKey,
    VisibilityMask,
};
