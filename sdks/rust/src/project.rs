//! A project. The calls are those of sdks/rust/README.md. Permissions, limits and all
//! logic are the server's.
use crate::{
    Actor, Apps, Code, Files, Launch, Run, Runs, Sql, Table,
    error::{Error, Kind, Result},
    runs::target as parsed,
    wire::{READ, Wire, once},
};
use serde_json::Value;
use std::{collections::BTreeSet, sync::Arc};
use tl_api::{
    Access, BranchChange, BranchHead, BranchSummary, Change, ChangedFile, ChangesRequest, Gc, Health,
    HistoryEntry, Inspection, Maintenance, OnlineServiceStats, Operation, Permission, PlanFiles,
    PlanFingerprint, ProjectSchema, Removal, RemovalPreview, Resources, Revision, Secrets as Ask,
    ServiceChange, SnapshotTables, Storage as Used, TagChange, TagPage, Target, TelemetryReport, Token,
    Tokens as Manage,
};
use tl_run::CommitId;

#[derive(Clone)]
pub struct Project {
    pub(crate) wire: Arc<Wire>,
    pub(crate) branch: Option<String>,
    pub(crate) commit: Option<CommitId>,
}

pub(crate) fn is_commit(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Project {
    /// The same project with another branch for every call without one.
    pub fn on(&self, branch: impl Into<String>) -> Self {
        Project { branch: Some(branch.into()), commit: None, ..self.clone() }
    }
    /// The branch of every call without another. Without one, what `tl` selects for the folder, or main.
    pub(crate) async fn at(&self) -> Result<String> {
        match &self.branch {
            Some(branch) => Ok(branch.clone()),
            None => Ok(self.wire.place().await?.branch.clone().unwrap_or_else(|| "main".into())),
        }
    }
    /// A branch or tag by its name, or a commit by its ID.
    pub(crate) async fn place(&self, at: Option<&str>) -> Result<(String, Option<CommitId>)> {
        match at.or(self.commit.as_deref()) {
            Some(commit) if is_commit(commit) => Ok((self.at().await?, Some(commit.into()))),
            Some(name) => Ok((name.into(), None)),
            None => Ok((self.at().await?, None)),
        }
    }
    pub(crate) async fn pinned(&self, at: Option<&str>) -> Result<CommitId> {
        if let (_, Some(commit)) = self.place(at).await? {
            return Ok(commit);
        }
        let newest = self.log(at, 1).await?.pop();
        newest
            .map(|entry| entry.commit)
            .ok_or_else(|| Error::new(Kind::NotFound, "the branch has no version yet"))
    }
    async fn maintain(&self, what: Maintenance, read: bool) -> Result<Vec<Change>> {
        self.wire.many(&Operation::Maintenance(what), "Change", if read { READ } else { once() }).await
    }

    // Data

    pub fn sql(&self, statement: impl Into<String>) -> Sql {
        Sql::new(self.clone(), statement, None)
    }
    /// Rows of one version, or of one block of a table. `Rows::snapshot` then describes the version's tables.
    pub fn inspect(&self, statement: impl Into<String>, read: Inspection) -> Sql {
        Sql::new(self.clone(), statement, Some(read))
    }
    pub fn table(&self, address: impl Into<String>) -> Table {
        Table { db: self.clone(), address: address.into() }
    }
    pub fn files(&self) -> Files {
        Files(self.clone())
    }
    pub async fn schema(&self, at: Option<&str>) -> Result<ProjectSchema> {
        let (branch, commit) = self.place(at).await?;
        self.wire.read(&Operation::Schema { branch, commit }, "Schema").await
    }

    // Runs

    /// `show` then says what a run would do.
    pub fn plan(&self, target: &str) -> Launch {
        Launch::new(self.clone(), parsed(target))
    }
    /// `start` then returns a handle on the run.
    pub fn run(&self, target: &str) -> Launch {
        self.plan(target)
    }
    /// The same for a target that is no text, whose file may have any name.
    pub fn plan_target(&self, target: Target) -> Launch {
        Launch::new(self.clone(), Ok(target))
    }
    pub fn run_target(&self, target: Target) -> Launch {
        self.plan_target(target)
    }
    pub async fn plan_files(&self, commit: Option<CommitId>) -> Result<PlanFiles> {
        let operation = Operation::PlanFiles { branch: self.at().await?, commit, source_only: false };
        self.wire.read(&operation, "PlanFiles").await
    }
    pub async fn plan_fingerprint(&self) -> Result<PlanFingerprint> {
        self.wire.read(&Operation::PlanFingerprint { branch: self.at().await? }, "PlanFingerprint").await
    }
    pub fn runs(&self) -> Runs {
        Runs(self.clone())
    }

    // Versions

    pub async fn log(&self, at: Option<&str>, limit: u32) -> Result<Vec<HistoryEntry>> {
        let (branch, start) = self.place(at).await?;
        self.wire.many(&Operation::Log { branch, start, limit }, "History", READ).await
    }
    /// Names of the tables of a version, after one of them.
    pub async fn snapshot_tables(&self, commit: &str, after: Option<String>) -> Result<SnapshotTables> {
        let ask = Operation::SnapshotTables { branch: self.at().await?, commit: commit.into(), after };
        self.wire.read(&ask, "SnapshotTables").await
    }
    pub async fn diff(&self, before: &str, after: &str) -> Result<Vec<Change>> {
        self.maintain(Maintenance::Diff { range: format!("{before}..{after}") }, true).await
    }
    /// Changed lines and rows, of everything or from a line of one file on.
    pub async fn changes(&self, from: Revision, to: Revision, file: Option<ChangedFile>) -> Result<Value> {
        let ask = ChangesRequest { branch: self.at().await?, from, to, file };
        self.wire.read(&Operation::Changes(Box::new(ask)), "Changes").await
    }
    pub async fn branches(&self) -> Result<Vec<BranchHead>> {
        self.wire.many(&Operation::Branches, "Branch", READ).await
    }
    /// How far each branch is ahead of and behind `branch`.
    pub async fn compare_branches(&self, branch: &str) -> Result<Vec<BranchSummary>> {
        self.wire.read(&Operation::BranchHeads { branch: branch.into() }, "BranchHeads").await
    }
    pub fn branch(&self, name: &str) -> Branch {
        Branch { db: self.clone(), name: name.into() }
    }
    pub async fn tags(&self, after: Option<(String, String)>) -> Result<TagPage> {
        self.wire.read(&Operation::Tags { after }, "Tags").await
    }
    pub async fn tag(&self, name: &str, run: &Run) -> Result<()> {
        let commit = match &run.info.progress.state {
            tl_api::RunState::Succeeded(commit) | tl_api::RunState::Partial(commit) => commit.clone(),
            _ => return Err(Error::new(Kind::Definition, "only a finished run can be tagged")),
        };
        self.change_tag(name, &commit, TagChange::Create { run: run.id().clone() }).await
    }
    pub async fn untag(&self, name: &str) -> Result<()> {
        let mut after = None;
        loop {
            let TagPage { version, entries } = self.tags(after).await?;
            let last = entries.last().map(|tag| tag.name.clone());
            if let Some(tag) = entries.into_iter().find(|tag| tag.name == name) {
                return self.change_tag(name, &tag.commit, TagChange::Remove { version }).await;
            }
            let last = last.ok_or_else(|| Error::new(Kind::NotFound, format!("no tag {name:?}")))?;
            after = Some((version, last));
        }
    }
    /// Change exactly the tag that a page of `tags` or a run told of.
    pub async fn change_tag(&self, name: &str, commit: &str, change: TagChange) -> Result<()> {
        let commit = commit.into();
        self.wire.change(&Operation::ChangeTag { name: name.into(), commit, change }).await
    }
    pub async fn pins(&self) -> Result<Vec<Change>> {
        self.maintain(Maintenance::Pins, true).await
    }
    pub async fn pin(&self, target: &str, at: Option<&str>) -> Result<Vec<Change>> {
        self.maintain(Maintenance::Pin { target: target.into(), reference: at.map(str::to_owned) }, false)
            .await
    }
    pub async fn unpin(&self, id: &str) -> Result<()> {
        self.maintain(Maintenance::Unpin(id.into()), false).await.map(drop)
    }

    // Actors and services

    /// `at` and `commit` of the answer choose another branch or other code.
    pub fn actor(&self, name: &str) -> Actor {
        Actor::new(self.clone(), name)
    }
    pub async fn services(&self) -> Result<Vec<OnlineServiceStats>> {
        self.wire.read(&Operation::OnlineServices, "OnlineServices").await
    }
    pub fn service(&self, name: &str) -> Service {
        Service { db: self.clone(), name: name.into() }
    }

    // The project

    pub async fn health(&self) -> Result<Health> {
        self.wire.read(&Operation::Health { watch: false }, "Health").await
    }
    pub async fn resources(&self) -> Result<Resources> {
        self.wire.read(&Operation::Resources, "Resources").await
    }
    pub async fn doctor(&self) -> Result<Resources> {
        self.wire.read(&Operation::Doctor { branch: self.at().await? }, "Resources").await
    }
    pub async fn telemetry(&self) -> Result<TelemetryReport> {
        self.wire.read(&Operation::Telemetry, "Telemetry").await
    }
    /// What this client may do here.
    pub async fn permissions(&self) -> Result<BTreeSet<Permission>> {
        self.wire.read(&Operation::Permissions, "Permissions").await
    }
    /// Delete all data of the project. Without `confirm`, its name and the
    /// preview it is based on, only say what would go.
    pub async fn delete(
        &self,
        confirm: Option<(&str, &RemovalPreview)>,
        force: bool,
    ) -> Result<Option<RemovalPreview>> {
        // Sent once. A second one would answer that nothing is left.
        let how = if confirm.is_none() { READ } else { Default::default() };
        let (confirm, token) = confirm.map(|(name, seen)| (name.to_owned(), seen.token.clone())).unzip();
        Ok(self
            .wire
            .maybe(&Operation::Remove(Removal { confirm, token, force }), "Removal", how)
            .await?
            .flatten())
    }

    pub fn code(&self) -> Code {
        Code::new(self.clone())
    }
    pub fn storage(&self) -> Storage {
        Storage(self.clone())
    }
    pub fn secrets(&self) -> Secrets {
        Secrets(self.clone())
    }
    pub fn tokens(&self) -> Tokens {
        Tokens(self.clone())
    }
    pub fn apps(&self) -> Apps {
        Apps::new(self.clone())
    }
}

pub struct Branch {
    db: Project,
    name: String,
}

impl Branch {
    async fn change(&self, change: BranchChange) -> Result<Option<CommitId>> {
        let ask = Operation::ChangeBranch { branch: self.name.clone(), change };
        Ok(self.db.wire.maybe(&ask, "Moved", once()).await?.flatten())
    }
    pub async fn delete(&self) -> Result<()> {
        self.change(BranchChange::Delete).await.map(drop)
    }
    /// Move it to an older version, and return that.
    pub async fn reset(&self, to: &str) -> Result<Option<CommitId>> {
        self.change(BranchChange::Reset(to.into())).await
    }
    /// Move it to a branch or commit that goes on from it.
    pub async fn fast_forward(&self, to: &str) -> Result<Option<CommitId>> {
        self.change(BranchChange::FastForward(to.into())).await
    }
}

pub struct Service {
    db: Project,
    name: String,
}

impl Service {
    pub async fn scale(&self, workers: u32) -> Result<()> {
        self.db
            .wire
            .change(&Operation::Service { name: self.name.clone(), change: ServiceChange::Scale(workers) })
            .await
    }
    pub async fn drain(&self) -> Result<()> {
        self.db
            .wire
            .change(&Operation::Service { name: self.name.clone(), change: ServiceChange::Drain })
            .await
    }
}

/// What takes space and what to keep.
pub struct Storage(Project);

impl Storage {
    pub async fn usage(&self) -> Result<Value> {
        let ask = Operation::Storage(Used::Usage { branch: self.0.at().await? });
        self.0.wire.read(&ask, "Storage").await
    }
    pub async fn evicted(&self, at: Option<&str>) -> Result<Value> {
        let ask = Operation::Storage(Used::Evicted { commit: self.0.pinned(at).await? });
        self.0.wire.read(&ask, "Storage").await
    }
    /// Free space, and say how much in `Change::Collection`. A dry run only says what would go.
    pub async fn collect(&self, gc: Gc) -> Result<Option<Change>> {
        let changes = self.collected(Gc { brief: true, ..gc }).await?;
        Ok(changes.into_iter().find(|change| matches!(change, Change::Collection { .. })))
    }
    /// The same with all that the server says: after the `Change::Collection`, a dry run that is not
    /// `brief` has a `Change::Candidate` for each stored output that the policy considers. Without a
    /// `branch` it is this project's.
    pub async fn collected(&self, mut gc: Gc) -> Result<Vec<Change>> {
        if gc.branch.is_empty() {
            gc.branch = self.0.at().await?;
        }
        let read = gc.dry_run;
        self.0.maintain(Maintenance::Gc(gc), read).await
    }
    pub async fn candidates(&self) -> Result<Vec<Change>> {
        let mut found = self.collected(Gc { dry_run: true, ..Gc::default() }).await?;
        found.retain(|change| matches!(change, Change::Candidate { .. }));
        Ok(found)
    }
    /// What to keep, in `Change::Policy`.
    pub async fn policy(&self) -> Result<Vec<Change>> {
        self.0.maintain(Maintenance::Policy(None), true).await
    }
    /// `policy` is JSON, such as `{"mode": "ttl", "ttl": 86400}`.
    pub async fn set_policy(&self, policy: &str) -> Result<Vec<Change>> {
        self.0.maintain(Maintenance::Policy(Some(policy.into())), false).await
    }
}

pub struct Secrets(Project);

impl Secrets {
    pub async fn list(&self) -> Result<Vec<String>> {
        self.0.wire.read(&Operation::Secrets(Ask::List), "Secrets").await
    }
    pub async fn get(&self, name: &str) -> Result<String> {
        self.0.wire.read(&Operation::Secrets(Ask::Get { name: name.into() }), "Secret").await
    }
    pub async fn set(&self, name: &str, value: &str) -> Result<()> {
        self.0.wire.change(&Operation::Secrets(Ask::Set { name: name.into(), value: value.into() })).await
    }
    pub async fn remove(&self, name: &str) -> Result<()> {
        self.0.wire.change(&Operation::Secrets(Ask::Remove { name: name.into() })).await
    }
}

pub struct Tokens(Project);

impl Tokens {
    pub async fn list(&self) -> Result<Vec<Token>> {
        self.0.wire.read(&Operation::Tokens(Manage::List), "Tokens").await
    }
    /// The token and its secret, which is shown only here.
    pub async fn create(&self, name: &str, preset: Option<&str>, access: Access) -> Result<(Token, String)> {
        #[derive(serde::Deserialize)]
        struct Created {
            token: Token,
            secret: String,
        }
        let ask =
            Manage::Create { name: name.into(), preset: preset.map(str::to_owned), access: Box::new(access) };
        let created: Created = self.0.wire.one(&Operation::Tokens(ask), "Token", once()).await?;
        Ok((created.token, created.secret))
    }
    /// By its name or ID.
    pub async fn revoke(&self, token: &str) -> Result<()> {
        self.0.wire.change(&Operation::Tokens(Manage::Revoke { token: token.into() })).await
    }
}
