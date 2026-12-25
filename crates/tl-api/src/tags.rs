use serde::{Deserialize, Serialize};
use tl_run::{CommitId, RunId};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TagChange {
    Create { run: RunId },
    Remove { version: String },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RunTag {
    pub name: String,
    pub commit: CommitId,
    pub run_id: RunId,
    pub created_at: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TagPage {
    pub version: String,
    pub entries: Vec<RunTag>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_of: Option<RunId>,
    pub commit: CommitId,
    pub parent: Option<CommitId>,
    pub branch: String,
    pub run_id: RunId,
    pub git_sha: String,
    pub run_message: String,
    pub status: String,
    pub created_at: u64,
    pub targets: Vec<String>,
    pub keeps: tl_core::Map<String, String>,
    pub completed_rows: u64,
    pub leases: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Promotion {
    pub destination: String,
    pub origin: tl_run::Origin,
    pub source: tl_run::Preview,
}

/// A destination and its last observation, bound to the source-side ticket.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub destination: String,
    pub source: tl_run::Preview,
    pub expected: Option<tl_run::Origin>,
}

#[derive(Serialize, Deserialize)]
pub enum Delegation {
    Fetch,
    Pull,
    Publish(Box<Publication>),
    /// One read-only SELECT over a single stored table of the offered commit.
    Slice(String),
}

/// A data branch head compared with a selected branch over a bounded walk.
#[derive(Debug, Serialize, Deserialize)]
pub struct BranchSummary {
    pub name: String,
    pub head: HistoryEntry,
    /// Commits on this branch and not on the selected one; `None` past the walk.
    pub ahead: Option<u32>,
    /// Commits on the selected branch and not on this one; `None` past the walk.
    pub behind: Option<u32>,
    /// Both full histories were read and share no commit.
    pub unrelated: bool,
    /// The owner refuses to delete or reset this branch.
    pub protected: bool,
}
