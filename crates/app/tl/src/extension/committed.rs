//! The code of a project that others use: what somebody committed, never the files that lie in a checkout.
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use tl_api::Source;
use tl_core::{Error, Map, Result};
use tl_run::Preview;
use tl_server::{Frozen, Sources};

use crate::project::Project;
use crate::source::{ProjectSources, blocking, repository};

struct Committed {
    root: PathBuf,
    sources: ProjectSources,
}

/// What requests compile. Only whoever runs this process sees changes that no commit has.
pub fn sources(project: &Project, hosted: bool) -> Arc<dyn Sources> {
    let sources = project.sources();
    if hosted { Arc::new(Committed { root: project.root.clone(), sources }) } else { Arc::new(sources) }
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
        let root = self.root.clone();
        // A bare repository has a Git branch for each branch of the data. A checkout has the commit that is out.
        let out = blocking(move || {
            let repo = repository(&root)?;
            if repo.bare() {
                return Ok(Source::Current);
            }
            let missing = || Error::NotFound(format!("{} has no commit yet", root.display()));
            repo.head()?.map(Source::Commit).ok_or_else(missing)
        });
        self.sources.freeze(branch, &out.await?, overrides).await
    }
}
