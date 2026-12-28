//! Promotion and snapshot import share the destination branch policy.
use super::{
    super::{inputs, preview},
    ArtifactReader, Caller, Error, File, GitRepository, Preview, Project, Result, Scoped, Store, invalid,
    runtime,
};
use tl_store::SyncStore;
/// The client uploads the granted pack objects, then verifies them.
type PackRelays<'a> = (
    Relay<'a, Vec<tl_pack::PackGrant>, Vec<String>>,
    Relay<'a, tl_job::QueryAssignment<tl_pack::VerifyPack>, ()>,
);

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub async fn promote(&self, caller: &Caller, request: tl_api::Promotion) -> Result<String> {
        self.authorize(caller)?;
        let tl_api::Promotion { destination, origin, source } = request;
        if origin.store != *self.store()
            || !tl_lang::valid_reference(&destination)
            || destination.starts_with("failed/")
            || !tl_lang::valid_reference(&origin.branch)
            || origin.branch.starts_with("failed/")
        {
            return Err(invalid("invalid promotion scope"));
        }
        let (store, root, active) = (self.store.clone(), self.repository.clone(), self.reserve().await?);
        tokio::task::spawn_blocking(move || {
            let _guard = active;
            let target = store.history().read_branch(&destination)?;
            let head = target.base().head(destination);
            let snapshot = store.history().read_at(&origin.branch, Some(&origin.commit), false)?;
            let base = snapshot.base();
            inputs::authorize(base)?;
            let repo = GitRepository::open(&root)?;
            let tip = &base.manifest.git;
            if tip.git_sha != origin.git.as_str() || tip.deps_overridden || repo.run(&tip.run_id)? != *tip {
                return Err(invalid("invalid promoted run provenance"));
            }
            let archived = repo.at_preview(&Preview::Commit(origin.git.clone()))?;
            let config = tl_lang::project_manifest(&archived, None)?;
            preview::compile(&repo, archived, &config, true, None, &Default::default())?;
            let clean = clean(&head.branch, &origin.git, &source, tip);
            if config.project.protected(&head.branch) && !clean {
                return Err(tl_core::Error::PermissionDenied("protected branch requires clean Git".into()));
            }
            if let Some(prior) = &target.base().manifest.git.base_git_sha {
                repo.require_fast_forward(
                    prior,
                    tip.base_git_sha.as_deref().ok_or_else(|| invalid("missing Git base"))?,
                )?;
            }
            store.promote(&head, &origin.commit, clean, config.project.protected(&head.branch))?;
            Ok(origin.commit)
        })
        .await
        .map_err(runtime)?
    }
}

fn clean(reference: &str, revision: &tl_run::GitRevision, source: &Preview, tip: &tl_run::GitRun) -> bool {
    crate::Provenance {
        reference, revision,
        dirty_worktree: !matches!(source, Preview::Commit(sha) if Some(sha.as_str())==tip.base_git_sha.as_deref()),
        deps_overridden: tip.deps_overridden, locks_current: true, promoted_tip: Some(tip),
    }.clean()
}

type Relay<'a, Input, Output> =
    Box<dyn FnOnce(Input) -> std::pin::Pin<Box<dyn Future<Output = Result<Output>> + Send + 'a>> + Send + 'a>;

pub type UploadNode = fn(
    tl_pack::Outbound,
    Vec<tl_pack::PackGrant>,
) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send>>;

impl<S> Project<S>
where
    Store<S>: SyncStore + ArtifactReader + Clone + Send + 'static,
{
    pub fn with_upload_node(mut self, node: UploadNode) -> Self {
        self.upload = Some(node);
        self
    }

    pub async fn offer<F>(
        &self,
        caller: &Caller,
        branch: String,
        negotiate: impl FnOnce(tl_run::SourcePack, Vec<tl_pack::ReadGrant>) -> F + Send,
    ) -> Result<Option<Vec<String>>>
    where
        F: Future<Output = Result<Option<Vec<tl_pack::PackGrant>>>> + Send,
    {
        self.authorize(caller)?;
        let node = self.upload;
        if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
            return Err(invalid("expected a successful branch"));
        }
        let _active = self.reserve().await?;
        let (store, root) = (self.store.clone(), self.repository.clone());
        let (pack, data, reads) = tokio::task::spawn_blocking(move || {
            let snapshot = store.history().read_branch(&branch)?;
            let base = snapshot.base();
            inputs::authorize(base)?;
            let tip = &base.manifest.git;
            GitRepository::open(&root)?.verify_source(tip)?;
            let origin = tl_run::Origin {
                branch,
                store: store.store().clone(),
                generation: base.generation,
                commit: base.manifest.id.clone(),
                git: tl_run::GitRevision::parse(&tip.git_sha)?,
            };
            store.export(origin, node.is_none())
        })
        .await
        .map_err(runtime)??;
        match (node, negotiate(pack, reads).await?) {
            (Some(send), Some(grant)) => send(data, grant).await.map(Some),
            (_, None) => Ok(None),
            (None, Some(_)) => Err(invalid("unexpected hosted upload target")),
        }
    }
}

impl<S> Project<S>
where
    Store<S>: SyncStore + ArtifactReader + Clone + Send + 'static,
{
    pub async fn import<'a>(
        &'a self,
        caller: &Caller,
        destination: String,
        pack: tl_run::SourcePack,
        file: File,
        upload: Relay<'a, Vec<tl_pack::PackGrant>, Vec<String>>,
        verify: Relay<'a, tl_job::QueryAssignment<tl_pack::VerifyPack>, ()>,
    ) -> Result<String> {
        self.install(caller, destination, pack, file, false, (upload, verify)).await
    }

    async fn install<'a>(
        &'a self,
        caller: &Caller,
        destination: String,
        pack: tl_run::SourcePack,
        file: File,
        trusted: bool,
        (upload, verify): PackRelays<'a>,
    ) -> Result<String> {
        self.authorize(caller)?;
        if !tl_lang::valid_reference(&destination)
            || destination.starts_with("failed/")
            || pack.git.git_sha != pack.origin.git.as_str()
            || pack.origin.store == *self.store()
        {
            return Err(invalid("invalid incoming source scope"));
        }
        let _active = self.reserve().await?;
        let target = self.store.history().read_branch(&destination)?;
        let head = target.base().head(destination.clone());
        let root = self.repository.clone();
        let prior = target.base().manifest.git.base_git_sha.clone();
        let archive = self.store.clone();
        let (schema, pack) = tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&root)?;
            let source = Preview::Commit(pack.origin.git.clone());
            repo.stage_source(&source, Some(file))?;
            if let Some(base) = prior {
                repo.require_fast_forward(
                    &base,
                    pack.git.base_git_sha.as_deref().ok_or_else(|| invalid("missing Git base"))?,
                )?;
            }
            let archived = repo.at_preview(&source)?;
            let config = tl_lang::project_manifest(&archived, None)?;
            if !trusted && config.project.protected(&destination) {
                return Err(tl_core::Error::PermissionDenied(
                    "snapshot uploads require an unprotected destination".into(),
                ));
            }
            let compiled = preview::compile(&repo, archived, &config, true, None, &Default::default())?;
            let (schemas, _) = incoming(compiled.current, &pack)?;
            if pack.git.run_id.is_empty() {
                if schemas
                    .values()
                    .any(|op| !matches!(op.kind, tl_graph::OpKind::Input(tl_graph::InputSpec::Editable)))
                {
                    return Err(invalid("edit revision contains computed results"));
                }
                repo.retain_edit(&pack.git)?;
            } else {
                repo.retain_run(&pack.git)?;
            }
            archive.admin().archive_snapshot(&pack.git, || repo.pack_source(&source))?;
            Ok((schemas, pack))
        })
        .await
        .map_err(runtime)??;
        self.copy_snapshot(tl_store::TransferTarget::Branch { head, trusted }, pack, schema, upload, verify)
            .await
    }

    async fn copy_snapshot<'a>(
        &'a self,
        target: tl_store::TransferTarget,
        pack: tl_run::SourcePack,
        schema: Schemas,
        upload: Relay<'a, Vec<tl_pack::PackGrant>, Vec<String>>,
        verify: Relay<'a, tl_job::QueryAssignment<tl_pack::VerifyPack>, ()>,
    ) -> Result<String> {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
        self.store
            .commit_push(
                target,
                pack,
                schema,
                upload,
                Box::new(move |request| {
                    verify(tl_job::QueryAssignment {
                        id: uuid::Uuid::new_v4().to_string(),
                        expires_at_s: now.as_secs() + 300,
                        request,
                    })
                }),
            )
            .await
    }
}

type Schemas = tl_core::Map<String, tl_graph::OpNode>;
fn incoming(
    current: tl_graph::Compilation,
    pack: &tl_run::SourcePack,
) -> Result<(Schemas, tl_graph::SourceMap)> {
    let mut schemas = tl_core::Map::new();
    let pins = tl_store::transfer_versions(pack)?;
    let resolved = tl_plan::restore_versions(current, &pins)?;
    let resolved = tl_plan::transfer_graph(resolved, &pack.keep_map)?;
    for node in resolved.graph.nodes.values() {
        if !pack.tables.contains_key(&node.id.0) {
            continue;
        }
        if node.outputs.keys().ne(pack.tables[&node.id.0].keys())
            || node.persist == tl_graph::PersistMode::Ephemeral
        {
            return Err(invalid("push must include every stored output port"));
        }
        schemas.insert(node.id.0.clone(), node.clone());
    }
    if schemas.len() != pack.tables.len() {
        return Err(invalid("missing source in pinned revision"));
    }
    Ok((schemas, resolved.names))
}

mod hosted;
pub use hosted::StoreTransfer;
