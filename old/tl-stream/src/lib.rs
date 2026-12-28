//! The runtime of one joined assignment and the plain data it exchanges with
//! its owner: inputs, output blocks, edits, live feeds, actor checkpoints and
//! cost pilots. Payloads move through tl-pack. No catalog access.
#![forbid(unsafe_code)]
mod actor;
mod block;
mod edit;
mod feed;
mod inputs;
mod pilot;

// Everything one assignment may read.
pub use inputs::{
    RemoteInputs,
    deferred::{DeferredColumn, DeferredProjection},
    projection::{ProjectionInput, SqlProjection, projection_channel},
    replay::{Kept, RemoteReplay, ReplayPlan},
    scopes::{ChangedScopes, EarlierColumn, EarlierOutput, ScopePlan},
    selected::{FilteredInput, RetainedCopies, SelectedInput},
};

// Restoring the declared order of calls that ran out of order.
pub use inputs::sequence::{SEQUENCE_PAGE, SEQUENCE_WINDOW, Sequence, call_permutation, reorder_frames};

// Work a server sends to a worker beside jobs.
pub use inputs::tasks::{MaskGrant, RemoteTask};

// Output blocks and their messages to the owner.
pub use block::{
    BlockInfo, inline_columns,
    ports::{PortMessage, PortSpan},
};

// Edited rows and their attachments.
pub use edit::{
    Attachment, EditInput,
    changes::{EditChanges, Membership, PATCH_BUDGET, changed_rows, removed_rows},
    edit_fields,
    files::{
        Attachments, apply_attachments, attachment_column, attachment_descriptor, check_attachment_cell,
        place_files,
    },
    merge::EditBlock,
    take_row_selectors,
};

// Live output of a running producer, read by its consumers.
pub use feed::{
    Feed, FeedPort, Message, Reader, Readers,
    fanout::{Buffer, Fanout, LagQueue, fan_out},
    independent_reader,
    live::{FeedLink, FeedPipes, LinkedFeed},
    project_frame,
};

// Actor calls, their journal and checkpoints.
pub use actor::{
    ActorCall, ActorJournal,
    batch::{ACTOR_BATCH_BYTES, actor_batch_id, actor_state_hash, encode_actor_batch, find_actor_call},
    checkpoint::{ActorAssignment, ActorReceipt, Checkpoint, final_actor_state},
    session::{ActorSession, LogMessage, LogReply},
};

// Measuring the first rows to choose between storing and recomputing.
pub use pilot::{PilotHooks, drive_pilot};
