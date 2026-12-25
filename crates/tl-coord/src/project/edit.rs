//! Bind a declared source on the owner's immutable checkout. The transport
//! receives only the schema needed to construct the edit's input stream.
use super::{Project, inputs, preview, streaming::compile_at_git_sha};
use arrow_schema::SchemaRef;
use futures_core::Stream;
use tl_api::{EditAction, EditRequest};
use tl_core::{Map, Result, invalid, repo_path, runtime};
use tl_graph::{Compilation, Schema, TargetPort};
use tl_pack::ArtifactReader;
use tl_repo::GitRepository;
use tl_run::{Caller, CommitId, GitRun};
use tl_store::{Edit, Editable, Store, StreamingStore};

pub(super) fn resolve_root(mut current: Compilation, path: &str, name: &str) -> Result<(TargetPort, Schema)> {
    let bad = || invalid("expected a declared editable table");
    repo_path(path)?;
    if !path.ends_with(".tlane") || path.starts_with('@') || path.contains(':') || name.contains(':') {
        return Err(bad());
    }
    let key = format!("{path}:{name}");
    let table = current.names.tables.remove(&key).ok_or_else(bad)?;
    // A name can be an alias, projection or mounted occurrence of the very
    // same input. It cannot confer write access to the original declaration.
    if !current.names.editable.contains(&key) {
        return Err(bad());
    }
    Ok((table.row.target(), table.schema))
}

impl<S> Project<S>
where
    Store<S>: Editable + StreamingStore + ArtifactReader + Clone + Send + 'static,
{
    pub async fn edit<B, T: Into<tl_store::EditBatch> + Send>(
        &self,
        caller: &Caller,
        request: EditRequest,
        rows: impl FnOnce(SchemaRef) -> B + Send,
    ) -> Result<CommitId>
    where
        B: Stream<Item = Result<T>> + Send,
    {
        if request.coalesce_ms.is_some() && matches!(request.action, EditAction::Append | EditAction::Upsert)
        {
            return self.edit_coalesced(caller, request, rows).await;
        }
        self.edit_direct(caller, request, rows).await
    }

    pub(super) async fn edit_direct<B, T: Into<tl_store::EditBatch> + Send>(
        &self,
        caller: &Caller,
        request: EditRequest,
        rows: impl FnOnce(SchemaRef) -> B + Send,
    ) -> Result<CommitId>
    where
        B: Stream<Item = Result<T>> + Send,
    {
        self.edit_with(caller, request, |head, target, schema, action| async move {
            let change = match action {
                EditAction::UpsertId | EditAction::DeleteId => {
                    let delete = action == EditAction::DeleteId;
                    let fields = tl_stream::edit_fields(&schema, delete);
                    Edit::ById { delete, input: rows(tl_sql::arrow_schema(&fields)?) }
                }
                EditAction::Append => Edit::Append(rows(tl_sql::arrow_schema(&schema)?)),
                EditAction::Upsert => Edit::Upsert(rows(tl_sql::arrow_schema(&schema)?)),
                EditAction::Delete => {
                    let keys: Schema = schema.iter().filter(|f| f.key).cloned().collect();
                    Edit::DeleteKeys(rows(tl_sql::arrow_schema(&keys)?))
                }
            };
            self.store.stage_edit(head, target, schema, change).await
        })
        .await
    }

    pub async fn remote_edit<F: Future<Output = Result<tl_store::StagedEdit>> + Send>(
        &self,
        caller: &Caller,
        request: EditRequest,
        stage: impl FnOnce(tl_store::EditGrant<S>) -> F + Send,
    ) -> Result<CommitId> {
        self.edit_with(caller, request, |head, target, schema, action| async move {
            let action = match action {
                EditAction::UpsertId | EditAction::DeleteId => {
                    Edit::ById { delete: action == EditAction::DeleteId, input: () }
                }
                EditAction::Append => Edit::Append(()),
                EditAction::Upsert => Edit::Upsert(()),
                EditAction::Delete => Edit::DeleteKeys(()),
            };
            stage(self.store.clone().edit_grant(head, target, schema, action)).await
        })
        .await
    }

    async fn edit_with<F: Future<Output = Result<tl_store::StagedEdit>> + Send>(
        &self,
        caller: &Caller,
        request: EditRequest,
        stage: impl FnOnce(tl_store::Head, TargetPort, Schema, EditAction) -> F + Send,
    ) -> Result<CommitId> {
        self.known(caller)?;
        let scope = caller.scope.clone();
        let active = self.reserve().await?;
        let store = self.store.clone();
        let streaming = self.streaming.clone();
        let directory = self.repository.clone();
        let storage = self.store_directory.clone();
        let syntax = self.syntax.clone();
        let action = request.action;
        let data_only = request.data_only;
        let bound = tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&directory)?;
            let branch = match request.branch.clone().or_else(|| request.local_branch.clone()) {
                Some(b) => b,
                None => {
                    let preview_vfs = repo.at_preview(&request.source)?;
                    let cfg = tl_lang::project_manifest(&preview_vfs, request.user_branch.as_deref())?;
                    cfg.project.branch
                }
            };
            if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
                return Err(invalid("expected a valid data branch"));
            }
            scope.branch(&branch)?;
            let snapshot = store.history().read_branch(&branch)?;
            let base = snapshot.base();
            inputs::authorize(base)?;
            let parent_id = base.destination.clone();
            let parent_sha = base.manifest.git.git_sha.clone();
            let can_reuse_git = data_only && parent_id.is_some() && !parent_sha.is_empty();
            let (source_opt, target, schema) = if can_reuse_git {
                let (compiled, cfg, _) = compile_at_git_sha(&streaming, &directory, &parent_sha, &syntax)?;
                if repo.bare() && cfg.project.protected(&branch) {
                    return Err(tl_core::Error::PermissionDenied(
                        "edit requires an unprotected branch".into(),
                    ));
                }
                let (target, schema) = resolve_root(compiled.as_ref().clone(), &request.path, &request.name)?;
                (None, target, schema)
            } else {
                let source = repo.assign_edit(&storage, &request.source)?;
                let cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
                if repo.bare() && cfg.project.protected(&branch) {
                    return Err(tl_core::Error::PermissionDenied(
                        "edit requires an unprotected branch".into(),
                    ));
                }
                let proposal =
                    preview::compile(&repo, source, &cfg, request.locked, Some(syntax), &Map::new())?;
                let (target, schema) = resolve_root(proposal.current, &request.path, &request.name)?;
                (Some(proposal.source), target, schema)
            };
            let head = base.head(branch.clone());
            Ok((active, repo, source_opt, snapshot, head, target, schema, branch, parent_id))
        })
        .await
        .map_err(|_| runtime("edit binding task failed"))??;
        let (active, repo, source_opt, snapshot, head, target, schema, branch, parent_id) = bound;
        if matches!(action, EditAction::Upsert | EditAction::Delete) && !schema.iter().any(|f| f.key) {
            return Err(invalid("upsert and delete require a key"));
        }
        let mut staged = stage(head, target, schema, action).await?;
        staged.answers.extend(caller.once.clone().map(|once| (once, staged.rows)));
        let store = self.store.clone();
        let streaming = self.streaming.clone();
        let commit_id = tokio::task::spawn_blocking(move || {
            let _guards = (active, snapshot);
            match (source_opt, parent_id) {
                (None, Some(parent)) => store.publish_edit_reusing_parent(staged, &parent),
                (Some(source), _) => {
                    let captured = repo.capture_edit(&source)?;
                    let git = GitRun {
                        git_sha: captured.revision.as_str().into(),
                        base_git_sha: captured.base.map(|sha| sha.as_str().into()),
                        dirty_worktree: captured.dirty,
                        ..Default::default()
                    };
                    if repo.bare() {
                        store.admin().archive_edit(&git, || {
                            repo.pack_source(&tl_run::Preview::Commit(captured.revision))
                        })?;
                    }
                    store.publish_edit(staged, git)
                }
                (None, None) => Err(invalid("data-only edit requires an existing parent commit")),
            }
        })
        .await
        .map_err(|_| runtime("edit publication task failed"))??;
        streaming.notify_head(&branch, commit_id.clone());
        Ok(commit_id)
    }
}
