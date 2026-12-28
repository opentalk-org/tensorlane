//! The code an operation uses, and reads of code at a version.
use serde::{Deserialize, Serialize};
use tl_core::Map;
use tl_run::{CommitId, GitRevision, Preview};

/// What a request names as its code. The owner freezes it into a `Preview`
/// before anything is planned, so only frozen source is ever compiled.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Source {
    /// The checkout of a local project, otherwise the branch head's code.
    #[default]
    Current,
    Commit(GitRevision),
    Tree(GitRevision),
    /// What made this version, with the uncommitted changes it ran.
    Recorded(CommitId),
}

impl From<Preview> for Source {
    fn from(source: Preview) -> Self {
        match source {
            Preview::Commit(id) => Source::Commit(id),
            Preview::Tree(id) => Source::Tree(id),
        }
    }
}

/// A version of the project's code and data.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Revision {
    /// Before the first commit: nothing.
    Empty,
    /// The branch head, or the checkout of a project that never ran.
    #[default]
    Head,
    Commit(CommitId),
    /// The checkout as it is now, or a hosted project's newest code.
    Checkout,
    /// The checkout as a plan froze it, with its local dependency overrides.
    Proposed(Preview, Map<String, Preview>),
}

/// One editor request: a language server method on a source path.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditorRequest {
    #[serde(default)]
    pub path: String,
    pub method: String,
    #[serde(default)]
    pub params: crate::Json,
}

/// What differs between two versions, or one file's changed lines.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangesRequest {
    pub branch: String,
    pub from: Revision,
    pub to: Revision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<ChangedFile>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangedFile {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    /// The line of the change to continue from.
    #[serde(default)]
    pub from: u64,
}

/// What a project stores.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Storage {
    Usage {
        branch: String,
    },
    /// Outputs of a commit that cleanup withdrew.
    Evicted {
        commit: CommitId,
    },
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ServiceChange {
    Scale(u32),
    Drain,
}

/// An app's program on one branch.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Program {
    pub branch: String,
    pub name: String,
    pub change: ProgramChange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProgramChange {
    /// Only say whether it runs.
    Status,
    Start,
    Stop,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgramState {
    /// Where its page answers, at the address of this server. None while it does not run.
    pub port: Option<u16>,
    /// Why it did not start, and the end of what it printed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub output: Vec<String>,
}

/// Whether an earlier plan of the checkout is still current.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanFingerprint {
    /// No checkout: the code changes only with the branch.
    pub fixed: bool,
    pub fingerprint: Option<String>,
    pub head: Option<CommitId>,
    /// Whether the checkout differs from the head's code.
    pub local: Option<bool>,
}
