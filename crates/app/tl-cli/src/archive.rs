//! What a store keeps of the source of a run, read from the checkout that captured it.
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use tl_core::{Result, invalid};
use tl_engine::{RunArchive, SourcePack};
use tl_graph::Compilation;
use tl_repo::{GitRepository, RunHistory};
use tl_run::{GitRevision, GitRun, Preview};

use crate::source::{Frozen, blocking};

/// The runs that this command line captured in a working tree. Unlike `tl_engine::GitArchive`, it needs no bare
/// repository and knows the dependencies of the project.
pub struct CheckoutArchive {
    root: PathBuf,
}

impl CheckoutArchive {
    /// `root` is the folder of the project.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
}

/// Refuse source that this checkout captured for the run differently. Another checkout may have captured it, or
/// an earlier run that this one repeats: those are only known by their commit.
fn verify(repo: &GitRepository, run: &GitRun) -> Result<()> {
    if run.run_id.is_empty() || repo.find_run(&run.run_id)?.is_none() {
        return Ok(());
    }
    let kept = repo.run(&run.run_id)?;
    if kept.git_sha != run.git_sha || kept.deps_overridden != run.deps_overridden {
        return Err(invalid(format!(
            "run {} was captured from other source than {}",
            run.run_id, run.git_sha
        )));
    }
    Ok(())
}

fn pack(root: &Path, run: &GitRun) -> Result<SourcePack> {
    let repo = GitRepository::open(root)?;
    verify(&repo, run)?;
    let source = Preview::Commit(GitRevision::parse(&run.git_sha)?);
    let (pack, index) = tl_repo::read_indexed(repo.pack_source(&source)?)?;
    Ok(SourcePack { pack: pack.into(), index: index.into() })
}

#[async_trait]
impl RunArchive for CheckoutArchive {
    async fn pack(&self, run: &GitRun) -> Result<Option<SourcePack>> {
        if run.git_sha.is_empty() {
            return Ok(None);
        }
        let (root, run) = (self.root.clone(), run.clone());
        blocking(move || pack(&root, &run).map(Some)).await
    }

    async fn compile(&self, run: &GitRun) -> Result<Compilation> {
        let (root, run) = (self.root.clone(), run.clone());
        blocking(move || {
            verify(&GitRepository::open(&root)?, &run)?;
            Ok(Frozen::archived(&root, &run.git_sha)?.compilation)
        })
        .await
    }

    async fn release(&self, run_id: &str) -> Result<()> {
        let (root, run) = (self.root.clone(), run_id.to_owned());
        blocking(move || {
            let mut repo = GitRepository::open(&root)?;
            // Another checkout may have made the run.
            match repo.find_run(&run)? {
                Some(revision) => repo.release(&run, &revision),
                None => Ok(()),
            }
        })
        .await
    }
}

#[test]
fn a_run_is_archived_with_the_source_that_was_captured_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = tl_repo::init(dir.path(), false).unwrap();
    std::fs::write(root.join("a.tlane"), "let a = [1]\n").unwrap();
    let capture = |run: &str| {
        let frozen = Frozen::checkout(&root, false).unwrap();
        frozen.capture(run.into(), String::new()).unwrap().0.git.clone()
    };
    let first = capture("first");
    std::fs::write(root.join("a.tlane"), "let a = [2]\n").unwrap();
    let second = capture("second");
    let repo = GitRepository::open(&root).unwrap();
    assert!(verify(&repo, &first).is_ok() && pack(&root, &second).is_ok());
    let swapped = GitRun { git_sha: second.git_sha.clone(), ..first.clone() };
    assert!(verify(&repo, &swapped).is_err() && pack(&root, &swapped).is_err());
    assert!(verify(&repo, &GitRun { deps_overridden: true, ..first.clone() }).is_err());
    // Known elsewhere, or not a run at all.
    assert!(verify(&repo, &GitRun { run_id: "third".into(), ..first.clone() }).is_ok());
    assert!(verify(&repo, &GitRun { run_id: String::new(), ..first }).is_ok());
}
