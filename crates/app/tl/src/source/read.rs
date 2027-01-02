//! The code of one request, read from Git before it is compiled.
use std::path::Path;
use std::sync::Arc;

use tempfile::TempDir;
use tl_core::{Map, Result, invalid, runtime};
use tl_lang::Project as Settings;
use tl_repo::{GitRepository, GitVfs, Repository};
use tl_run::{GitRevision, GitRun, Preview};

use super::{STAGED, mount, overrides};

/// A directory in which `mount` finds a commit of a bare repository. It only links to that repository, and nothing
/// needs it once the code is mounted.
pub fn archive(upstream: &GitRepository, new: &Preview) -> Result<TempDir> {
    let Preview::Commit(_) = new else {
        return Err(invalid("a repository without a checkout has no uncommitted code"));
    };
    // As if somebody had sent it, which has to happen once for each commit.
    if upstream.stage_source(new, None)?.is_some() {
        upstream.stage_source(new, Some(upstream.pack_source(new)?))?;
        upstream.prune_staged(STAGED)?;
    }
    let dir = tempfile::tempdir().map_err(runtime)?;
    std::os::unix::fs::symlink(upstream.root(), dir.path().join("overrides")).map_err(runtime)?;
    Ok(dir)
}

/// Code that was read, before anybody keeps it.
pub struct Read {
    pub view: GitVfs,
    pub preview: Preview,
    pub edited: bool,
    pub git: GitRun,
    /// Changes of a checkout that no commit has.
    pub edit: Option<Arc<GitVfs>>,
    /// The settings that its uncommitted changes started from, which they cannot weaken.
    pub base: Option<Settings>,
}

/// Read a checkout as it is, but with the dependencies `replaced`, which `archive` has if they are in no checkout.
pub fn checkout(
    repo: &GitRepository,
    replaced: &Map<String, Preview>,
    archive: Option<&Path>,
) -> Result<Read> {
    let view = repo.working_tree(&Map::new())?;
    let (preview, mut replacing) = (view.preview(), overrides(repo, &view)?);
    // All that replaces something is either in checkouts or in the archive.
    if archive.is_some() && replacing.keys().any(|alias| !replaced.contains_key(alias)) {
        return Err(invalid("tl.local.toml replaces other dependencies, so this needs a checkout of each"));
    }
    replacing.extend(replaced.clone());
    let edited = matches!(preview, Preview::Tree(_)) || !replacing.is_empty();
    if !replacing.is_empty() {
        // No commit could name these dependencies, so the run has no source that anybody could compile again.
        let git = GitRun { dirty_worktree: true, deps_overridden: true, ..GitRun::default() };
        return Ok(Read {
            view: mount(repo, view, &replacing, archive)?,
            preview,
            edited,
            git,
            edit: None,
            base: None,
        });
    }
    let edit = repo.assign_edit(repo.root(), &preview)?;
    let view = mount(repo, repo.at_preview(&preview)?, &Map::new(), None)?;
    Ok(Read { view, preview, edited, git: GitRun::default(), edit: Some(Arc::new(edit)), base: None })
}

/// A commit as it was, perhaps with other dependencies.
pub fn commit(
    repo: &GitRepository,
    sha: &str,
    replaced: &Map<String, Preview>,
    archive: Option<&Path>,
) -> Result<Read> {
    let source = repo.run_source("", sha)?;
    let view = mount(repo, repo.at_preview(&source)?, replaced, archive)?;
    let revision = GitRevision::parse(sha)?;
    let from = repo.base(&revision, &source)?;
    let base = match &from {
        Some(from) if matches!(source, Preview::Tree(_)) => {
            let before = repo.at_preview(&Preview::Commit(from.clone()))?;
            Some(tl_lang::project_manifest(&before, None)?.project)
        }
        _ => None,
    };
    let git = GitRun {
        git_sha: if replaced.is_empty() { sha.to_owned() } else { String::new() },
        base_git_sha: from.map(|from| from.as_str().into()),
        dirty_worktree: matches!(source, Preview::Tree(_)),
        deps_overridden: !replaced.is_empty(),
        ..GitRun::default()
    };
    let edited = git.dirty_worktree || git.deps_overridden;
    Ok(Read { view, preview: Preview::Commit(revision), edited, git, edit: None, base })
}
