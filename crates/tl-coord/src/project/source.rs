use super::{ArtifactReader, Caller, Error, GitRepository, Project, Result, Store, invalid, runtime};
use std::fs::File;
use tl_pack::Scoped;
use tl_run::Preview;
mod freeze;
mod push;
pub use push::{StoreTransfer, UploadNode};

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub fn init_sources(&self) -> Result<()> {
        self.sync_sources(None)?;
        let repo = GitRepository::open(&self.repository)?;
        self.store
            .admin()
            .visit_protections(|mark, sha| repo.protect(mark, &tl_run::GitRevision::parse(sha)?))?;
        Ok(())
    }

    pub fn sync_sources(&self, backup: Option<&str>) -> Result<()> {
        GitRepository::init_sources(&self.repository)?;
        let repo = GitRepository::open(&self.repository)?;
        let protect = |sha: &str| {
            if let Some(watermark) = backup {
                repo.protect(watermark, &tl_run::GitRevision::parse(sha)?)?;
            }
            Ok::<_, tl_core::Error>(())
        };
        self.store.admin().restore_origins(|store, git, load| {
            let path = self.archives().origin_path(store);
            GitRepository::init_sources(&path)?;
            let mirror = GitRepository::open(&path)?;
            let source = Preview::Commit(git);
            if !matches!(mirror.stage_source(&source, None), Ok(None)) {
                mirror.stage_source(&source, Some(load()?))?;
            }
            Ok(())
        })?;
        self.store.admin().sync_git(
            backup.is_some(),
            |run, sha, edit, load| {
                if let Some(source) = edit {
                    repo.recover_edit(&source, load)?;
                } else {
                    repo.recover_run(run, sha, load)?;
                }
                protect(sha)
            },
            |run, sha, previous| {
                protect(sha)?;
                repo.archive_run(run, sha, previous)
            },
        )
    }

    pub async fn stage_source(
        &self,
        caller: &Caller,
        source: Preview,
        pack: Option<File>,
    ) -> Result<Option<File>> {
        self.known(caller)?;
        // Without a pack this only asks whether the commit is here.
        if pack.is_some() && !caller.scope.code {
            return Err(tl_core::Error::PermissionDenied("this token does not allow code".into()));
        }
        let root = self.repository.clone();
        let guard = self.admissions.clone().acquire_owned().await.map_err(runtime)?;
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            GitRepository::open(&root)?.stage_source(&source, pack)
        })
        .await
        .map_err(runtime)?
    }

    pub async fn require_source(&self, caller: &Caller, plan: &tl_api::Plan) -> Result<()> {
        if !plan.overrides.is_empty() || self.stage_source(caller, plan.source.clone(), None).await?.is_some()
        {
            return Err(invalid("expected a staged Git source without overrides"));
        }
        Ok(())
    }
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub async fn export_source(
        &self,
        caller: &Caller,
        branch: String,
    ) -> Result<(tl_run::Origin, tl_store::SeedInputs, File)> {
        self.authorize(caller)?;
        if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
            return Err(invalid("expected a successful branch"));
        }
        let archives = self.archives();
        let (store, root, active) = (self.store.clone(), self.repository.clone(), self.reserve().await?);
        tokio::task::spawn_blocking(move || {
            let _guard = active;
            let snapshot = store.history().read_branch(&branch)?;
            let base = snapshot.base();
            let authorized = super::inputs::authorize(base)?;
            if base.destination.is_none() || base.manifest.git.deps_overridden {
                return Err(invalid("expected a published branch without dependency overrides"));
            }
            let git = tl_run::GitRevision::parse(&base.manifest.git.git_sha)?;
            let file = GitRepository::open(&root)?.pack_source(&Preview::Commit(git.clone()))?;
            if file.metadata().map_err(runtime)?.len() > 64 << 20 {
                return Err(invalid("Git pack exceeds the 64 MiB staging budget"));
            }
            let mut metadata = store.history().export_seed(&snapshot)?;
            if metadata.clean.is_some() {
                let names = super::inputs::source_map(&archives, authorized)?;
                store.history().preview_dependencies(&snapshot, &names, &mut metadata)?;
            }
            Ok((
                tl_run::Origin {
                    branch,
                    store: store.store().clone(),
                    generation: base.generation,
                    commit: base.manifest.id.clone(),
                    git,
                },
                metadata,
                file,
            ))
        })
        .await
        .map_err(runtime)?
    }

    pub async fn tracked(
        &self,
        caller: &Caller,
        name: String,
    ) -> Result<(String, tl_run::Origin, Option<String>)> {
        self.authorize(caller)?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || store.history().tracking(&name)).await.map_err(runtime)?
    }

    pub async fn track(
        &self,
        caller: &Caller,
        remote: String,
        origin: tl_run::Origin,
        mut inputs: tl_store::SeedInputs,
        pack: File,
    ) -> Result<()> {
        self.authorize(caller)?;
        if !tl_run::remote_name(&remote)
            || !tl_lang::valid_reference(&origin.branch)
            || origin.branch.starts_with("failed/")
            || origin.commit.len() != 64
            || !origin.commit.bytes().all(|b| b.is_ascii_hexdigit())
            || origin.store.0.is_empty()
        {
            return Err(invalid("invalid remote tracking reference"));
        }
        let dir = self.archives().origin_path(&origin.store);
        let hosted = self.local_limits.is_none();
        let (store, active) = (self.store.clone(), self.reserve().await?);
        tokio::task::spawn_blocking(move || {
            let _guard = active;
            let source = GitRepository::unpack_assignment(&dir, origin.git.as_str(), pack)?;
            if let Some(run) = &inputs.clean {
                if run.git_sha != origin.git.as_str() {
                    return Err(Error::PlanStale);
                }
                GitRepository::open(&dir)?.retain_run(run)?;
                if tl_lang::project_manifest(&source, None)?.project.branch != origin.branch {
                    inputs.clean = None;
                }
            }
            if hosted {
                store.admin().archive_origin(&origin, || {
                    GitRepository::open(&dir)?.pack_source(&Preview::Commit(origin.git.clone()))
                })?;
            }
            store.history().track(&remote, &origin, inputs)
        })
        .await
        .map_err(runtime)?
    }
}
