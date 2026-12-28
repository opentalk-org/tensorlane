//! Plans of every file, and the source they and a run start from: the source
//! `tl plan` and `tl run` would use: the checkout frozen into a Git tree, or
//! on a hosted owner (bare repository, no checkout) the branch head's run
//! source. The browser never reads or parses project files.
use crate::project::Project;
use std::sync::{Arc, Mutex};
use tl_api::{FilePlan, HistoryEntry, Plan, PlanFiles, PlanFingerprint, Revision, Selection, Target};
use tl_core::{Map, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_run::{Caller, Preview};
use tl_store::{Catalog, PublicationStore, Store};

/// Plans per request: one per .tlane file that defines tables, each compiling the project.
const FILES: usize = 32;

/// The proposed source and its local dependency overrides.
pub type Proposed = (Preview, Map<String, Preview>);

/// Whether the checkout differs from a head commit's recorded source, for
/// the last (checkout fingerprint, head commit) asked. Freezing the checkout
/// reads its files, so a poll that changes neither key only lists stats.
pub type LocalChanges = Arc<Mutex<Option<((tl_core::Hash, String), bool)>>>;

impl<S: Send + Sync + 'static> Project<S>
where
    Store<S>: Catalog + PublicationStore + ArtifactReader + Clone + Send + 'static,
{
    /// The source a Workbench action plans, exactly as the CLI would.
    pub(in crate::project) async fn proposed(&self, head: Option<HistoryEntry>) -> Result<Proposed> {
        let (root, dir) = (self.repository.clone(), self.store_directory.clone());
        tokio::task::spawn_blocking(move || {
            let repo = tl_repo::GitRepository::open(&root)?;
            if repo.bare() {
                let head =
                    head.ok_or_else(|| invalid("a hosted project plans its branch head, which has no run"))?;
                return Ok((repo.run_source(&head.run_id, &head.git_sha)?, Map::new()));
            }
            repo.proposal(&dir, false, |v| Ok(tl_lang::project_manifest(v, None)?.deps.into_keys().collect()))
        })
        .await
        .map_err(runtime)?
    }

    pub(in crate::project) fn head(&self, caller: &Caller, branch: &str) -> Result<Option<HistoryEntry>> {
        // A full commit ID names that version.
        let commit = branch.len() == 64 && branch.bytes().all(|b| b.is_ascii_hexdigit());
        Ok(self.log(caller, branch.into(), commit.then(|| branch.into()), 1)?.page()?.pop())
    }

    /// A published commit of `branch`, or an error naming it.
    fn commit(&self, caller: &Caller, branch: String, commit: &str) -> Result<HistoryEntry> {
        self.log(caller, branch, Some(commit.into()), 1)?
            .page()?
            .pop()
            .filter(|entry| entry.commit == commit)
            .ok_or_else(|| invalid(format!("unknown commit {commit}")))
    }

    /// The exact source an earlier commit ran, as recorded with its run.
    pub(in crate::project) async fn recorded(&self, entry: HistoryEntry) -> Result<Preview> {
        let root = self.repository.clone();
        tokio::task::spawn_blocking(move || {
            tl_repo::GitRepository::open(&root)?.run_source(&entry.run_id, &entry.git_sha)
        })
        .await
        .map_err(runtime)?
    }

    /// What `tl plan` would do now for every .tlane file of the proposed
    /// source. Returns that source (for editor requests over the same
    /// snapshot) and one plan summary, or the planning error, per file.
    /// With `commit`, the proposed source is that commit's recorded source
    /// instead of the checkout: what `tl run` of that commit's code on this
    /// branch would do now, seeded by the branch head like any plan. Its
    /// source is frozen, so it carries no fingerprint to poll.
    pub async fn plan_files(
        &self,
        caller: &Caller,
        branch: String,
        commit: Option<String>,
    ) -> Result<PlanFiles> {
        self.authorize(caller)?;
        tl_core::repo_path(&branch)?;
        let (fingerprint, hosted, (source, overrides)) = match commit {
            Some(commit) => {
                let entry = self.commit(caller, branch.clone(), &commit)?;
                (None, false, (self.recorded(entry).await?, Map::new()))
            }
            None => {
                // Taken before freezing: an edit during planning changes the
                // next fingerprint the Workbench polls, so it plans again.
                let fingerprint = self.fingerprint().await?;
                let hosted = fingerprint.is_none();
                (fingerprint, hosted, self.proposed(self.head(caller, &branch)?).await?)
            }
        };
        let files = self.planned_files(branch.clone(), (source.clone(), overrides.clone())).await?;
        if files.len() > FILES {
            return Err(invalid(format!("Plan previews at most {FILES} .tlane files")));
        }
        let mut plans = Vec::new();
        for file in files {
            let plan = Plan {
                source: source.clone(),
                overrides: overrides.clone(),
                selection: Selection {
                    target: Target::File { path: file.clone(), names: Vec::new() },
                    from_ref: None,
                    cache: None,
                },
                branch: Some(branch.clone()),
                local_branch: None,
                user_branch: None,
                locked: false,
            };
            let (summary, error) = match self.plan(caller, plan).await {
                Ok(summary) => (Some(summary), None),
                Err(error) => (None, Some(error.to_string())),
            };
            plans.push(FilePlan { file, summary, error });
        }
        Ok(PlanFiles { source: Revision::Proposed(source, overrides), hosted, fingerprint, plans })
    }

    /// The Workbench's change signal for the checkout (the Local changes
    /// revision): its fingerprint, the branch head, and whether the
    /// checkout's source differs from that head's recorded source (`null`
    /// without a head). A hosted owner has no checkout: it reports `fixed`
    /// and the Workbench stops polling. See `GitRepository::fingerprint` for
    /// what a change means.
    pub async fn plan_fingerprint(&self, caller: &Caller, branch: String) -> Result<PlanFingerprint> {
        self.admit(caller, &branch)?;
        let caller = &super::super::access::internal(caller);
        let fingerprint = self.fingerprint().await?;
        let Some(fingerprint) = fingerprint else {
            return Ok(PlanFingerprint { fixed: true, fingerprint: None, head: None, local: None });
        };
        let head = self.head(caller, &branch)?.map(|entry| entry.commit);
        let local = match &head {
            Some(head) => Some(self.differs(caller, branch, &fingerprint, head.clone()).await?),
            None => None,
        };
        Ok(PlanFingerprint { fixed: false, fingerprint: Some(fingerprint), head, local })
    }

    /// Compare trees, not previews: a clean commit and a dirty tree can hold
    /// the same files. A head run with dependency overrides has no reusable
    /// recorded source (`PlanStale`), and local overrides are never recorded
    /// as such, so both count as differing.
    async fn differs(
        &self,
        caller: &Caller,
        branch: String,
        fingerprint: &tl_core::Hash,
        head: String,
    ) -> Result<bool> {
        let key = (fingerprint.clone(), head);
        if let Some((known, differs)) = self.local.lock().unwrap().as_ref()
            && *known == key
        {
            return Ok(*differs);
        }
        let entry = self.commit(caller, branch, &key.1)?;
        let (local, overrides) = self.proposed(None).await?;
        let differs = !overrides.is_empty()
            || match self.recorded(entry).await {
                Ok(recorded) => {
                    let root = self.repository.clone();
                    tokio::task::spawn_blocking(move || {
                        let repo = tl_repo::GitRepository::open(&root)?;
                        Ok::<_, tl_core::Error>(repo.source_tree(&local)? != repo.source_tree(&recorded)?)
                    })
                    .await
                    .map_err(runtime)??
                }
                Err(tl_core::Error::PlanStale) => true,
                Err(error) => return Err(error),
            };
        *self.local.lock().unwrap() = Some((key, differs));
        Ok(differs)
    }

    async fn fingerprint(&self) -> Result<Option<tl_core::Hash>> {
        let (root, dir) = (self.repository.clone(), self.store_directory.clone());
        tokio::task::spawn_blocking(move || tl_repo::GitRepository::open(&root)?.fingerprint(&dir))
            .await
            .map_err(runtime)?
    }
}
