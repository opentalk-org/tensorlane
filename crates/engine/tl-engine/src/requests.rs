//! What the methods of `Engine` take and return.
use tl_api::{PlanSummary, RunInfo, Trial};
use tl_core::{Error, Hash, Result, invalid, runtime};
use tl_graph::{ActorId, Schema, SourceMap};
use tl_refs::RefsBackend;
use tl_run::{Caller, CommitId, GcCandidate, GitRun, RunId};
use tl_types::{ActorCheckpoint, AutoDropRecord, OriginId, ReadSet, RunStatus, TargetKey, UnitKey};

use crate::{CheckpointKey, SecretGrants};

/// Result of pure planning + batched `Refs::batch_get` cache probe (zero internal payload I/O).
#[derive(Clone, Debug)]
pub struct PlanOutcome {
    pub summary: PlanSummary,
    pub plan_hash: Hash,
    pub unit_keys: Vec<UnitKey>,
    pub read_set: ReadSet,
}

/// Authorized run submission reaching `tl-engine` identically locally and via `tl-server`.
#[derive(Clone)]
pub struct RunSubmission {
    pub caller: Caller,
    pub branch: String,
    pub targets: Vec<TargetKey>,
    pub git: GitRun,
    /// One ordered `--cache` program, as in [`tl_api::Selection`]. Planning binds its names.
    pub cache: Option<String>,
    pub expected_plan_hash: Option<Hash>,
    pub detach: bool,
    pub force_commit_on_hit: bool,
    /// Values of the secrets that the targets declare. A run that lacks one fails before anything starts.
    pub secrets: SecretGrants,
}

/// Where a run starts, if that is not the head of its branch.
#[derive(Clone, Debug, Default)]
pub struct RunOptions {
    /// Branch, tag or commit with the data to start from. The results go to the branch of the run.
    pub from: Option<String>,
    /// Run only the first rows of each target, on a try branch that replaces the previous one.
    pub trial: Option<Trial>,
}

/// A computed table that a branch gave up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Withdrawn {
    /// What it was, and how much collection frees once no older version has it.
    pub candidate: GcCandidate,
    /// The version without it. `None` after a dry run.
    pub commit: Option<CommitId>,
}

/// A table whose rows can be edited, as the code declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditSource {
    pub name: String,
    pub target: TargetKey,
    pub schema: Schema,
}

impl EditSource {
    pub fn find(names: &SourceMap, name: &str) -> Result<Self> {
        let table = names.tables.get(name).ok_or_else(|| Error::NotFound(format!("no table {name}")))?;
        if !names.editable.contains(name) {
            return Err(invalid(format!("{name} is computed. Only sources can be edited")));
        }
        let (target, schema) = (TargetKey::from(table.row.target()), table.schema.clone());
        Ok(Self { name: name.to_owned(), target, schema })
    }

    /// The row numbers behind values of `_id`, as [`crate::EditOp`] takes them.
    pub fn row_numbers(&self, ids: &[String]) -> Result<Vec<u64>> {
        let number = |id: &String| {
            let digits = id.len() == 32 && id.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
            if !digits {
                return Err(invalid("expected a 32-digit lowercase hexadecimal _id"));
            }
            let id = u128::from_str_radix(id, 16).map_err(runtime)?.to_be_bytes();
            tl_columns::dense_position(&self.target.node, &id)
                .ok_or_else(|| invalid("unknown or deleted _id"))
        };
        ids.iter().map(number).collect()
    }
}

/// Terminal or detached outcome of a submitted run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunOutcome {
    pub run_id: RunId,
    pub status: RunStatus,
    pub commit: Option<CommitId>,
    pub failed_commit: Option<CommitId>,
    pub auto_drops: Vec<AutoDropRecord>,
    pub dispatched_units: u64,
    pub payload_gets: u64,
    pub payload_puts: u64,
}

/// Retry request resuming salvaged progress from `refs/failed/<run_id>`.
#[derive(Clone)]
pub struct RetryRequest {
    pub caller: Caller,
    pub branch: String,
    pub run_id: RunId,
    pub only_errors: bool,
    pub filter: Option<String>,
    /// ID of the new run, or nothing for a new one.
    pub new_run: Option<RunId>,
    /// As in [`RunSubmission`].
    pub secrets: SecretGrants,
}

/// Stateful actor invocation routed to an epoch-fenced actor lifetime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorInvoke {
    pub actor: ActorId,
    pub lifetime: String,
    pub method: String,
    pub payload: Vec<u8>,
    /// Values of the secrets that the actor declares.
    pub secrets: SecretGrants,
    /// Encrypts the states of an actor that reads secrets. With another key than before, it starts anew.
    pub checkpoint_key: Option<CheckpointKey>,
}

/// Reply returned by a stateful actor invocation alongside its durable checkpoint tip.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorReply {
    pub seq: u64,
    pub checkpoint: ActorCheckpoint,
    pub payload: Vec<u8>,
}

/// Multi-bucket transfer request (`fetch`, `pull`, or `push`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferRequest {
    pub remote: String,
    pub remote_url: String,
    pub branch: String,
    /// Copy only the rows of this query over one table.
    pub slice_sql: Option<String>,
    /// Copy only these tables, each `file.tlane:table` or all of a `file.tlane`. Everything, if empty.
    pub tables: Vec<String>,
}

/// Result of a `fetch`, `pull`, or `push` transfer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferOutcome {
    pub origin: OriginId,
    /// As the other store calls it, unless a slice made a commit of its own.
    pub commit: CommitId,
    /// Git commit behind a version that was fetched. Empty if the other store has none, and for a copy, which
    /// takes its sources along.
    pub git: String,
    pub objects_copied: u64,
}

/// One table of a version, to be copied into a share of its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareRequest {
    pub share_id: String,
    /// A branch, a tag or a commit.
    pub reference: String,
    pub table: String,
    /// All, if empty.
    pub columns: Vec<String>,
    pub filter_sql: Option<String>,
}

/// A run in progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveRun {
    pub run_id: RunId,
    pub branch: String,
    /// `Active` or `Cancelling`.
    pub status: RunStatus,
}

/// What is known about a run. `status` is exact, and `info` says the same as clients read it.
#[derive(Clone, Debug)]
pub struct RunDetails {
    pub status: RunStatus,
    pub info: RunInfo,
}

/// A table whose rows differ between two versions. `None` stands for one that does not have it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableDiff {
    pub name: String,
    pub target: TargetKey,
    pub before: Option<Hash>,
    pub after: Option<Hash>,
}

/// Result of a write-fenced `ObjectRefs <-> PostgresRefs` cutover (zero payload rewrites).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrateRefsResult {
    pub from: RefsBackend,
    pub to: RefsBackend,
    pub refs_copied: u64,
    pub commits_mirrored: u64,
}
