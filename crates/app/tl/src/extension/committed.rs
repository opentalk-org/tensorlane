//! The code of a project that others use: what somebody committed, never the files that lie in a checkout.
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use tl_api::Source;
use tl_core::{Error, Map, Result, Set};
use tl_run::{GitRevision, Preview};
use tl_server::{Dependency, Frozen, Sources};

use crate::project::Project;
use crate::source::{ProjectSources, Siblings, blocking, repository};

struct Committed {
    root: PathBuf,
    sources: ProjectSources,
}

/// What requests compile. Only whoever runs this process sees changes that no commit has.
pub fn sources(project: &Project, hosted: bool) -> Arc<dyn Sources> {
    sources_beside(project, hosted, Arc::default())
}

/// The same for one of several projects.
pub fn sources_beside(project: &Project, hosted: bool, siblings: Arc<Siblings>) -> Arc<dyn Sources> {
    let sources = project.sources().beside(siblings);
    if hosted { Arc::new(Committed { root: project.root.clone(), sources }) } else { Arc::new(sources) }
}

impl Committed {
    /// The commit that is out in a checkout. A bare repository has a Git branch for each branch of the data.
    async fn out(&self) -> Result<Option<GitRevision>> {
        let root = self.root.clone();
        blocking(move || {
            let repo = repository(&root)?;
            if repo.bare() {
                return Ok(None);
            }
            let missing = || Error::NotFound(format!("{} has no commit yet", root.display()));
            repo.head()?.map(Some).ok_or_else(missing)
        })
        .await
    }
}

#[async_trait]
impl Sources for Committed {
    async fn freeze(
        &self,
        branch: &str,
        source: &Source,
        overrides: &Map<String, Preview>,
    ) -> Result<Frozen> {
        if *source != Source::Current {
            return self.sources.freeze(branch, source, overrides).await;
        }
        let out = self.out().await?.map_or(Source::Current, Source::Commit);
        self.sources.freeze(branch, &out, overrides).await
    }

    async fn protects(&self, branch: &str) -> Result<bool> {
        let committed = match self.out().await {
            Ok(None) => self.sources.current(branch).await,
            out => out,
        };
        match committed {
            Ok(Some(sha)) => self.sources.keeps_clean(sha, branch).await,
            // Nobody has committed any rules yet.
            Ok(None) | Err(Error::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn dependencies(&self, branch: &str, visible: &Set<String>) -> Result<Vec<Dependency>> {
        match self.out().await? {
            None => self.sources.dependencies(branch, visible).await,
            out => self.sources.pins(out, visible).await,
        }
    }

    async fn against(
        &self,
        branch: &str,
        aliases: &[String],
        project: &str,
        new: &Preview,
    ) -> Result<Frozen> {
        match self.out().await? {
            None => self.sources.against(branch, aliases, project, new).await,
            out => self.sources.replacing(out, aliases, project, new).await,
        }
    }
}
