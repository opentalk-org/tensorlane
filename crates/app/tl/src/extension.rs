//! What a server answers with more than an engine: the machine it runs on, its checkout, and what the store keeps.
mod changes;
mod code;
pub mod committed;
mod plans;
mod storage;
mod storage_code;
mod telemetry;
#[cfg(test)]
mod tests;

use std::io::Write;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tl_api::{Operation, PlanFingerprint, Reply, Storage};
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::Engine;
use tl_repo::Repository;
use tl_run::{Caller, Preview};
use tl_server::Extension;

use crate::executor::gpus;
use crate::host::resources;
use crate::project::Project;
use crate::serve::workbench::Foreground;
use crate::source::{STAGED, blocking, repository, uncommitted};

pub struct HostOperations {
    pub project: Arc<Project>,
    /// What the server calls it.
    pub name: String,
    /// Others than whoever runs this process use it.
    pub hosted: bool,
    /// The window that opened the project, which runs its apps and can remove its data.
    pub front: Option<Arc<Foreground>>,
    commits: telemetry::Commits,
    code: code::Kept,
}

impl HostOperations {
    pub fn new(project: Arc<Project>, name: String, hosted: bool) -> Self {
        Self { project, name, hosted, front: None, commits: Default::default(), code: Default::default() }
    }

    /// Whether requests see only what somebody committed. Files of a checkout are nobody else's business.
    async fn fixed(&self) -> Result<bool> {
        let root = self.project.root.clone();
        Ok(self.hosted || blocking(move || Ok(repository(&root)?.bare())).await?)
    }

    async fn fingerprint(&self, caller: &Caller, branch: &str) -> Result<PlanFingerprint> {
        let engine = &self.project.engine;
        let head = match engine.log(caller, branch, 1).await {
            Ok(log) => log.into_iter().next(),
            // Before its first version a branch has only the checkout.
            Err(Error::NotFound(_)) => None,
            Err(error) => return Err(error),
        };
        if self.fixed().await? {
            let head = head.map(|head| head.commit);
            return Ok(PlanFingerprint { fixed: true, fingerprint: None, head, local: None });
        }
        let (root, recorded) = (self.project.root.clone(), head.as_ref().map(|head| head.git_sha.clone()));
        let (fingerprint, local) = blocking(move || {
            let repo = repository(&root)?;
            let print = repo.fingerprint(&root)?.map(|print| print.to_string());
            let view = repo.working_tree(&tl_core::Map::new())?.preview();
            let here = repo.assign_edit(&root, &view)?.preview();
            // Code that is gone was surely not this.
            let differs = |sha: String| repo.run_source("", &sha).ok().is_none_or(|then| then != here);
            let local = recorded.filter(|sha| !sha.is_empty()).map(differs);
            Ok((print, local))
        })
        .await?;
        Ok(PlanFingerprint { fixed: false, fingerprint, head: head.map(|head| head.commit), local })
    }
}

#[async_trait]
impl Extension for HostOperations {
    async fn answer(&self, caller: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>> {
        let reply = match operation {
            Operation::Resources => Reply::Resources(Box::new(resources(&self.project, caller).await?)),
            Operation::Doctor { .. } => {
                // A check says what is wrong with the GPUs. Anything else works without them.
                blocking(gpus).await?;
                Reply::Resources(Box::new(resources(&self.project, caller).await?))
            }
            Operation::Telemetry => Reply::Telemetry(Box::new(self.report(caller).await?)),
            Operation::PlanFingerprint { branch } => {
                Reply::PlanFingerprint(self.fingerprint(caller, &branch).await?)
            }
            Operation::Editor { branch, at, requests } => {
                Reply::Editor(code::answer(self, caller, &branch, at, requests).await?)
            }
            Operation::Changes(request) => Reply::Changes(changes::between(self, caller, *request).await?),
            Operation::PlanFiles { branch, commit, source_only } => {
                Reply::PlanFiles(Box::new(plans::files(self, caller, &branch, commit, source_only).await?))
            }
            Operation::SnapshotTables { commit, after, .. } => {
                let tables = plans::tables(&self.project, caller, commit, after.as_deref()).await?;
                Reply::SnapshotTables(Box::new(tables))
            }
            Operation::Storage(Storage::Usage { branch }) => {
                Reply::Storage(self.usage(caller, &branch).await?)
            }
            Operation::Storage(Storage::Evicted { commit }) => {
                Reply::Storage(self.evicted(caller, &commit).await?)
            }
            // No actor of this engine runs as a service with replicas.
            Operation::OnlineServices => Reply::OnlineServices(Vec::new()),
            Operation::Service { name, .. } => return Err(Error::NotFound(format!("no service {name}"))),
            Operation::Remove(removal) => Reply::Removal(self.remove(&removal).await?.map(Box::new)),
            Operation::Program(program) => {
                // Elsewhere nobody asked for a process that shows pages.
                let Some(front) = &self.front else { return Ok(None) };
                Reply::Program(front.apps.change(&front.project, &self.name, program).await?)
            }
            _ => return Ok(None),
        };
        Ok(Some(vec![reply]))
    }

    async fn stage(&self, source: Preview, pack: Option<Bytes>) -> Result<bool> {
        // `ProjectSources::freeze` takes only commits, which say where code comes from.
        if matches!(source, Preview::Tree(_)) {
            return Err(uncommitted());
        }
        let (root, hosted) = (self.project.root.clone(), self.hosted);
        blocking(move || {
            let repo = repository(&root)?;
            // A checkout belongs to whoever works in it. Their own changes reach a run without this.
            if !hosted && !repo.bare() {
                return Err(invalid("only a server takes source from others"));
            }
            let sent = pack.is_some();
            let file = pack.map(|pack| {
                let mut file = tempfile::tempfile()?;
                file.write_all(&pack)?;
                Ok::<_, std::io::Error>(file)
            });
            let needed = repo.stage_source(&source, file.transpose().map_err(runtime)?)?.is_some();
            if sent {
                repo.prune_staged(STAGED)?;
            }
            Ok(needed)
        })
        .await
    }
}
