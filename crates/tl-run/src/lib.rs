//! Store, caller and run identities, Git provenance, inventory and retention data.
//! Values and validation only. No Git or store access.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, invalid};

pub type RunId = String;
pub type CommitId = Hash;

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoreId(pub Hash);

impl std::fmt::Display for StoreId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactId(pub Hash);

impl std::fmt::Display for ArtifactId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A checked, immutable revision. It identifies source, never cached computation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct GitRevision(String);

/// Immutable source supplied to a preview. Neither form creates a run ref.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Preview {
    Commit(GitRevision),
    Tree(GitRevision),
}

impl GitRevision {
    pub fn parse(hex: &str) -> Result<Self> {
        if hex.len() != 40 || !hex.bytes().all(|c| c.is_ascii_hexdigit()) || hex.bytes().all(|c| c == b'0') {
            return Err(invalid("expected a nonzero full Git SHA"));
        }
        Ok(Self(hex.to_ascii_lowercase()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for GitRevision {
    type Error = Error;
    fn try_from(s: String) -> Result<Self> {
        Self::parse(&s)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitRun {
    pub run_id: RunId,
    pub git_sha: String,
    pub base_git_sha: Option<String>,
    pub dirty_worktree: bool,
    pub run_message: String,
    pub deps_overridden: bool,
}

/// Constructed by the trusted host after authorization. Never decoded from
/// the client's request. The selected owner must match the store.
pub struct Caller {
    pub principal: String,
    pub store: StoreId,
}

/// Metadata-only inventory shared by store and GC. An artifact can retain
/// other artifacts even when it has no direct readers.
#[derive(Clone, Debug, Default)]
pub struct LiveObjectGraph {
    pub epoch: u64,
    pub protected: Set<ArtifactId>,
    pub objects: Map<ArtifactId, LiveArtifact>,
    pub git_runs: Map<RunId, RunRef>,
    pub live_commits: Set<CommitId>,
}

/// Match both the data commit and the Git keep-ref before releasing a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRef {
    pub commit: CommitId,
    pub git_sha: GitRevision,
}

#[derive(Clone, Debug)]
pub struct LiveArtifact {
    pub references: Set<ArtifactId>,
    pub bytes: u64,
    pub created_at_s: u64,
    pub last_access_s: u64,
    pub rebuild_usd: Option<f64>,
}

#[derive(Clone, Debug)]
pub enum Eviction {
    Manual,
    Ttl { seconds: u64 },
    BreakEven { min_days: f64 },
    Budget { max_bytes: u64, min_break_even_days: f64 },
}

#[derive(Clone, Debug)]
pub struct Retention {
    pub eviction: Eviction,
    pub storage_usd_per_gb_day: f64,
    pub orphan_grace_s: u64,
    pub drop: Set<ArtifactId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcPlan {
    pub expected_epoch: u64,
    pub remove: Set<ArtifactId>,
    pub release_runs: Map<RunId, RunRef>,
    pub bytes: u64,
}

pub struct Reclaimed {
    pub deleted_bytes: u64,
    pub release_runs: Map<RunId, RunRef>,
}
