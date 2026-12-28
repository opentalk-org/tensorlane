//! Turn the source a request names into the exact tree it plans and runs.
use super::super::{Project, access::internal};
use tl_api::{Revision, Source};
use tl_core::{Error, Map, Result, runtime};
use tl_pack::ArtifactReader;
use tl_repo::GitRepository;
use tl_run::{Caller, GitRevision, Preview};
use tl_store::{Catalog, PublicationStore, Store};

/// Where source without a usable branch of its own comes from.
const DEFAULT_BRANCH: &str = "main";

fn new_code() -> Error {
    Error::PermissionDenied("this token does not allow code: it can use only code the project ran".into())
}

impl<S: Send + Sync + 'static> Project<S>
where
    Store<S>: Catalog + PublicationStore + ArtifactReader + Clone + Send + 'static,
{
    /// The source and its local dependency overrides. A run on a new branch
    /// starts from the default branch's code.
    pub async fn freeze(
        &self,
        caller: &Caller,
        source: Source,
        branches: &[Option<&str>],
    ) -> Result<(Preview, Map<String, Preview>)> {
        self.known(caller)?;
        let inside = &internal(caller);
        let git = match source {
            Source::Tree(_) if !caller.scope.code => return Err(new_code()),
            Source::Current => {
                for name in branches.iter().flatten().chain([&DEFAULT_BRANCH]) {
                    if let Some(head) = self.head(inside, name)? {
                        return self.proposed(Some(head)).await;
                    }
                }
                return self.proposed(None).await;
            }
            Source::Commit(id) => {
                if !caller.scope.code && !self.ran(id.clone()).await? {
                    return Err(new_code());
                }
                Preview::Commit(id)
            }
            Source::Tree(id) => Preview::Tree(id),
            Source::Recorded(commit) => {
                let entry = self.head(caller, &commit)?.filter(|entry| entry.commit == commit);
                let entry = entry.ok_or_else(|| Error::NotFound(format!("unknown commit {commit}")))?;
                let revision = GitRevision::parse(&entry.git_sha)?;
                // Uncommitted changes are in the commit the run made for them. Their
                // bare tree would pass for a checkout's state, and so be stale. A
                // server has no checkout, and there that tree is what was sent.
                match self.recorded(entry).await? {
                    Preview::Tree(_) if !self.bare().await? => Preview::Commit(revision),
                    committed => committed,
                }
            }
        };
        Ok((git, Map::new()))
    }

    /// The version of the project's code a read names.
    pub async fn revision(&self, caller: &Caller, branch: &str, revision: Revision) -> Result<Revision> {
        self.authorize(caller)?;
        if !matches!(revision, Revision::Head | Revision::Checkout) {
            return Ok(revision);
        }
        if revision == Revision::Head
            && let Some(head) = self.head(caller, branch)?
        {
            return Ok(Revision::Commit(head.commit));
        }
        let (source, overrides) = self.freeze(caller, Source::Current, &[Some(branch)]).await?;
        Ok(Revision::Proposed(source, overrides))
    }

    async fn bare(&self) -> Result<bool> {
        let root = self.repository.clone();
        tokio::task::spawn_blocking(move || Ok(GitRepository::open(&root)?.bare())).await.map_err(runtime)?
    }

    /// Whether a run of this project used exactly this commit's code.
    async fn ran(&self, commit: GitRevision) -> Result<bool> {
        let root = self.repository.clone();
        tokio::task::spawn_blocking(move || GitRepository::open(&root)?.ran(&commit))
            .await
            .map_err(runtime)?
    }
}
