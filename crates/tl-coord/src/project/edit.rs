//! Bind a declared source on the owner's immutable checkout. The transport
//! receives only the schema needed to construct the edit's input stream.
use super::{Project, inputs, preview};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures_core::Stream;
use tl_api::{EditAction, EditRequest};
use tl_core::{Map, Result, invalid, repo_path, runtime};
use tl_graph::{Compilation, Schema, TargetPort};
use tl_repo::GitRepository;
use tl_run::{Caller, CommitId, GitRun};
use tl_store::{ArtifactReader, Edit, Editable, Store};

fn root(mut current: Compilation, path: &str, name: &str) -> Result<(TargetPort, Schema)> {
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
    Store<S>: Editable + ArtifactReader + Clone + Send + 'static,
{
    pub async fn edit<B>(
        &self,
        caller: &Caller,
        request: EditRequest,
        rows: impl FnOnce(SchemaRef) -> B + Send,
    ) -> Result<CommitId>
    where
        B: Stream<Item = Result<RecordBatch>> + Send,
    {
        self.authorize(caller)?;
        let active = self.reserve().await?;
        let store = self.store.clone();
        let directory = self.repository.clone();
        let storage = self.store_directory.clone();
        let syntax = self.syntax.clone();
        let action = request.action;
        let bound = tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&directory)?;
            let source = repo.assign_edit(&storage, &request.source)?;
            let cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
            let branch =
                request.branch.or(request.local_branch).unwrap_or_else(|| cfg.project.branch.clone());
            if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
                return Err(invalid("expected a valid data branch"));
            }
            let proposal = preview::compile(&repo, source, &cfg, request.locked, Some(syntax), &Map::new())?;
            let (target, schema) = root(proposal.current, &request.path, &request.name)?;
            let snapshot = store.read_branch(&branch)?;
            let base = snapshot.base();
            inputs::authorize(base)?;
            let head = base.head(branch);
            Ok((active, repo, proposal.source, snapshot, head, target, schema))
        })
        .await
        .map_err(|_| runtime("edit binding task failed"))??;
        let (active, repo, source, snapshot, head, target, schema) = bound;
        let change = match action {
            EditAction::Append => Edit::Append(rows(tl_sql::arrow_schema(&schema)?)),
            EditAction::Upsert => {
                if !schema.iter().any(|f| f.key) {
                    return Err(invalid("upsert requires a key"));
                }
                Edit::Upsert(rows(tl_sql::arrow_schema(&schema)?))
            }
            EditAction::Delete => {
                let keys: Schema = schema.iter().filter(|f| f.key).cloned().collect();
                if keys.is_empty() {
                    return Err(invalid("delete requires a key"));
                }
                Edit::DeleteKeys(rows(tl_sql::arrow_schema(&keys)?))
            }
        };
        let staged = self.store.stage_edit(head, target, schema, change).await?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let _guards = (active, snapshot);
            let captured = repo.capture_edit(&source)?;
            store.publish_edit(
                staged,
                GitRun {
                    git_sha: captured.revision.as_str().into(),
                    base_git_sha: captured.base.map(|sha| sha.as_str().into()),
                    dirty_worktree: captured.dirty,
                    ..Default::default()
                },
            )
        })
        .await
        .map_err(|_| runtime("edit publication task failed"))?
    }
}
