//! Typed arguments and responses shared by clients and project handlers.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map};
use tl_run::{CommitId, RunId, StoreId};

mod query;
pub use query::{Parameters, Query, Scalar};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Target {
    File { path: String, names: Vec<String> },
    Preset(String),
}

impl Target {
    /// What a token names to allow running this.
    pub fn items(&self) -> Vec<String> {
        match self {
            Target::Preset(name) => vec![name.clone()],
            Target::File { path, names } if names.is_empty() => vec![path.clone()],
            Target::File { path, names } => names.iter().map(|name| format!("{path}:{name}")).collect(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub target: Target,
    pub from_ref: Option<String>,
    /// One ordered --cache program. Binding to anonymous IDs belongs to tl-plan.
    pub cache: Option<String>,
}

/// The server binds the immutable revisions under the authorized project.
/// Machine paths, executable stages and access grants are never request fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan<S = tl_run::Preview> {
    #[serde(default)]
    pub source: S,
    #[serde(default)]
    pub overrides: Map<String, tl_run::Preview>,
    pub selection: Selection,
    pub branch: Option<String>,
    pub local_branch: Option<String>,
    pub user_branch: Option<String>,
    #[serde(default)]
    pub locked: bool,
}

impl<S> Plan<S> {
    /// The same request with another form of its source.
    pub fn with<T>(self, change: impl FnOnce(S) -> T) -> Plan<T> {
        Plan {
            source: change(self.source),
            overrides: self.overrides,
            selection: self.selection,
            branch: self.branch,
            local_branch: self.local_branch,
            user_branch: self.user_branch,
            locked: self.locked,
        }
    }
}

mod plan;
pub use plan::{FilePlan, PlanFiles, PlanNode, PlanOrigin, PlanStage, PlanSummary, Volume};

mod token;
mod visitors;
pub use token::{Access, Items, Limits, Permission, Secrets, Token, Tokens, changes};
pub use visitors::Visitors;
mod json;
pub use json::Json;
mod source;
pub use source::{
    ChangedFile, ChangesRequest, EditorRequest, PlanFingerprint, Program, ProgramChange, ProgramState,
    Revision, ServiceChange, Source, Storage,
};

mod build;
pub use build::Build;

mod framing;
pub use framing::{
    EDIT_END, EDIT_FRAGMENT, EDIT_HEADER, FRAME_BYTES, LOCAL_FRAME_BYTES, LOCAL_WINDOW_BYTES, PLAN_BYTES,
    PLAN_FRAGMENT, PROTOCOL_VERSION, SESSION_STREAMS, SHARED_HEADER, SHARED_THRESHOLD, WINDOW_FRAMES,
    attachment_header, session_window_bytes, shared_header, shared_tag,
};

mod edit;
pub use edit::{EditAction, EditBody, EditRequest};

/// The largest request with rows, a file or a source pack.
pub const MAX_UPLOAD: usize = 64 << 20;

#[derive(Debug, Serialize, Deserialize)]
pub struct BranchHead {
    pub name: String,
    pub commit: CommitId,
    pub updated_at: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum BranchChange {
    Delete,
    Reset(String),
    /// Move to a descendant data branch or commit of the current head.
    FastForward(String),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub store: StoreId,
    pub operation: Operation,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Operation {
    Delegate {
        branch: String,
        target: StoreId,
        action: Delegation,
    },
    Receive {
        remote: String,
        ticket: String,
    },
    ExportSource(String),
    Tracked(String),
    Pull(Box<Pull>),
    Federated(String, Query, Vec<(String, String)>),
    Offer(String),
    Import(String, Box<tl_run::SourcePack>),
    Promote(Box<Promotion>),
    Track {
        remote: String,
        origin: Box<tl_run::Origin>,
    },
    /// Prepare source for later requests: a Git pack from `tl`, or the
    /// contents of listed files the owner lacks.
    StageSource(tl_run::Preview),
    Maintenance(Maintenance),
    /// Serve the Workbench and the HTTP API on an address of this machine.
    Ui {
        listen: String,
        branch: String,
        visitors: Visitors,
    },
    App(Box<AppRequest>),
    /// Explicit store diagnostics. May contact the payload provider.
    Doctor {
        branch: String,
    },
    Resources,
    /// What the caller may do here.
    Permissions,
    Inspect {
        branch: String,
        query: Query,
        read: Inspection,
    },
    PlanInputs(Box<Plan<Source>>),
    Plan(Box<Plan<Source>>),
    Run(Box<Run<Source>>),
    OpenActor(Box<OpenActor<Source>>),
    Retry(Retry),
    Edit(Box<EditRequest<Source>>),
    Observe {
        branch: String,
        run: Option<RunId>,
        mode: Observe,
    },
    CancelRun(RunId),
    SnapshotTables {
        branch: String,
        commit: CommitId,
        after: Option<String>,
    },
    Tags {
        after: Option<(String, String)>,
    },
    Failures {
        branch: String,
        prefix: String,
        after: Option<(RunId, String)>,
    },
    ChangeTag {
        name: String,
        commit: CommitId,
        change: TagChange,
    },
    Branches,
    ChangeBranch {
        branch: String,
        change: BranchChange,
    },
    Log {
        branch: String,
        /// Resume at this immutable commit, inclusive, without resolving the branch again.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start: Option<CommitId>,
        limit: u32,
    },
    Sql {
        branch: String,
        query: Query,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pin: Option<(Option<String>, CommitId)>,
    },
    Health {
        watch: bool,
    },
    /// Releases the subscription or pending read on this stream only.
    Cancel,
    /// Asks a local owner of another build to give up its store while idle.
    StepDown,
    /// Introspect tables, media columns, external roots, actors, and declared apps.
    Schema {
        branch: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit: Option<CommitId>,
    },
    /// Cursor-based table changefeed streaming commit deltas.
    Subscribe(SubscribeRequest),
    /// Follow several tables, runs or this owner's health on one stream. Each
    /// is the operation that would follow it alone.
    Watch(Vec<Operation>),
    /// Direct streaming blob upload returning a content-addressed BlobRef or upload grant.
    BlobPut(BlobPutRequest),
    /// Issue a blind, short-lived HTTP Range media ticket for an authorized blob descriptor.
    BlobSign(BlobSignRequest),
    /// A link to a file of this version, which no branch has to have any more.
    BlobSignAt {
        request: BlobSignRequest,
        commit: CommitId,
    },
    /// Event-driven debounced continuous incremental runner.
    RunContinuous(Box<ContinuousRun<Source>>),
    /// Read runtime, service, and recent loop telemetry snapshots.
    Telemetry,
    /// List active online actor/op service stats.
    OnlineServices,
    PlanFingerprint {
        branch: String,
    },
    /// What a run of each file would do, with the checkout's code or a commit's.
    PlanFiles {
        branch: String,
        #[serde(default)]
        commit: Option<CommitId>,
        /// Only name that code, which need not compile, and plan nothing.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        source_only: bool,
    },
    /// Files, diagnostics, formatting and every `tl lsp` request at a version.
    Editor {
        branch: String,
        #[serde(default)]
        at: Revision,
        requests: Vec<EditorRequest>,
    },
    Changes(Box<ChangesRequest>),
    /// Every branch compared with this one.
    BranchHeads {
        branch: String,
    },
    Storage(Storage),
    Service {
        name: String,
        change: ServiceChange,
    },
    /// A program of `[app.*]` in tl.toml, which runs beside the project's owner.
    Program(Program),
    Remove(Removal),
    /// List, create and revoke this project's tokens.
    Tokens(Tokens),
    Secrets(Secrets),
}

mod runtime;
pub use runtime::{
    Event, Health, Observe, Pull, Resources, Retry, Run, RunInfo, RunState, Status, Trial, WATCHES, watchable,
};
mod boundary;
pub use boundary::{
    AppAccess, AppRequest, BlobPutRequest, BlobReceipt, BlobSignRequest, BlobUploadGrant, CommitDelta,
    ContinuousOptions, ContinuousRun, GatewayConfig, LoopMetricPoint, OnlineServiceConfig,
    OnlineServiceStats, ProjectSchema, SchemaActor, SchemaApp, SchemaColumn, SchemaTable, ShadowLogConfig,
    SignedMedia, SubscribeRequest, TelemetryReport, WorkerStats,
};

/// A successful read ends explicitly. Socket closure is always interruption.
/// SQL streams Arrow IPC with tag 0. Plans stream a single PlanSummary as
/// JSON with tag PLAN_FRAGMENT. Terminal errors invalidate partial results.
/// Edited counts accepted input rows, including unchanged upserts and deletes of absent keys.
#[derive(Debug, Serialize, Deserialize)]
pub enum Reply {
    Sources(Vec<String>),
    Claimed,
    Offer(Box<tl_run::SourcePack>),
    Origin(Box<tl_run::Origin>),
    Tracking(String, Box<tl_run::Origin>, Option<String>),
    Downloads(Map<String, tl_run::Origin>, Option<String>),
    Source {
        needed: bool,
    },
    /// Files of the request's source this owner lacks, by ID. Nothing ran.
    PlanFingerprint(PlanFingerprint),
    PlanFiles(Box<PlanFiles>),
    /// One answer per request, each a result or its error.
    Editor(Vec<Json>),
    Changes(Json),
    BranchHeads(Vec<BranchSummary>),
    Storage(Json),
    Tokens(Vec<Token>),
    /// A created token and its secret, which is never shown again.
    Token {
        token: Box<Token>,
        secret: String,
    },
    Change(Box<Change>),
    Ui(String),
    App(Box<AppAccess>),
    Resources(Box<Resources>),
    Permissions(tl_core::Set<Permission>),
    Snapshot(Box<Snapshot>),
    Ready {
        version: u32,
        store: StoreId,
        payload_profile: Option<String>,
        /// A local owner's canonical checkout. A local client refuses an owner
        /// of another checkout; hosted owners never disclose a path.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repository: Option<std::path::PathBuf>,
        /// A local owner's build; hosted and older owners send none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        build: Option<Build>,
    },
    Health(Health),
    Run(Box<RunInfo>),
    Edited {
        commit_id: CommitId,
        rows: u64,
    },
    Actor(ActorPeer),
    Branch(BranchHead),
    SnapshotTables(Box<SnapshotTables>),
    Tags(Box<TagPage>),
    Failures(Box<FailurePage>),
    Moved(Option<CommitId>),
    Cancelled(bool),
    History(Box<HistoryEntry>),
    Schema(Box<ProjectSchema>),
    Program(ProgramState),
    /// What a removal deletes, or null for a project without data.
    Removal(Option<Box<RemovalPreview>>),
    Delta(Box<CommitDelta>),
    Event(Box<Event>),
    Blob(Box<BlobReceipt>),
    BlobGrant(Box<BlobUploadGrant>),
    SignedMedia(Box<SignedMedia>),
    Telemetry(Box<TelemetryReport>),
    OnlineServices(Vec<OnlineServiceStats>),
    /// The names of a project's secrets.
    Secrets(Vec<String>),
    Secret(String),
    Done,
    Failed(Error),
}

mod telemetry;
pub use telemetry::{NodeCapacity, OpProgress, OpState, Progress, Recovery};
mod maintenance;
pub use maintenance::{Change, CollectionMode, Consumer, Gc, Maintenance, Removal, RemovalPreview};
mod failures;
mod inspection;
pub use failures::{About, Failure, FailureEntry, FailurePage, Fault};
mod tags;
pub use inspection::{
    ColumnInfo, Inspection, PythonInputs, Snapshot, SnapshotTables, TableInfo, TraceRow, TracedColumn,
};
pub use tags::{BranchSummary, Delegation, HistoryEntry, Promotion, Publication, RunTag, TagChange, TagPage};

mod actor;
pub use actor::{ActorPeer, ActorRoute, OpenActor};
