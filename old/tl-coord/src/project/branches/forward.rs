//! Fast-forward a data branch to a complete descendant of its head. The move
//! is the in-store promotion: one fenced compare-and-swap on the head that
//! rechecks the expected head and generation, ancestry, availability and the
//! store's protected branches, then advances the generation.
use super::super::{Project, inputs};
use tl_core::{Error, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_repo::GitRepository;
use tl_run::{CommitId, GitRevision, Preview};
use tl_store::Store;

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    /// Moving to the current head is an idempotent success without a write,
    /// so a retry after a lost reply returns the same commit.
    pub(super) async fn fast_forward(&self, branch: &str, to: String) -> Result<CommitId> {
        if !tl_lang::valid_reference(&to) || to.starts_with("failed/") {
            return Err(invalid("expected a data branch or full commit ID to fast-forward to"));
        }
        let (store, root, active) = (self.store.clone(), self.repository.clone(), self.reserve().await?);
        let branch = branch.to_owned();
        tokio::task::spawn_blocking(move || {
            let _active = active;
            let head = store.head(&branch)?;
            if head.expected.is_none() {
                return Err(Error::NotFound("branch does not exist".into()));
            }
            let target = store.history().read_version(&to)?;
            inputs::authorize(target.base())?;
            let manifest = &target.base().manifest;
            let (commit, tip) = (manifest.id.clone(), manifest.git.clone());
            let overridden = tip.deps_overridden || !manifest.overrides.is_empty();
            drop(target);
            let repo = GitRepository::open(&root)?;
            // The destination policy comes from the archived source being
            // published, exactly as for a run. `protected` always covers
            // `main` and `v*`, whatever that source's tl.toml lists.
            let revision = GitRevision::parse(&tip.git_sha)?;
            let config =
                tl_lang::project_manifest(&repo.at_preview(&Preview::Commit(revision.clone()))?, None)?;
            let protected = config.project.protected(&branch);
            let clean = repo.run(&tip.run_id).ok().as_ref() == Some(&tip)
                && crate::Provenance {
                    reference: &branch,
                    revision: &revision,
                    dirty_worktree: tip.dirty_worktree,
                    deps_overridden: overridden,
                    locks_current: true,
                    promoted_tip: Some(&tip),
                }
                .clean();
            // A run enforces `require_clean_git_refs` at a hosted (bare)
            // owner; a local checkout may publish its working tree.
            if protected && repo.bare() && !clean {
                return Err(Error::PermissionDenied(format!(
                    "protected branch {branch} requires a clean Git revision, and {commit} is not"
                )));
            }
            store.promote(&head, &commit, clean, protected)?;
            Ok(commit)
        })
        .await
        .map_err(runtime)?
    }
}
