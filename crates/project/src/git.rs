//! A local cache of Git dependencies, filled from their remotes on demand.
//!
//! Layout under the cache directory:
//! - `repos/<owner>/<repo>.git`: a bare repository per remote, holding fetched commits;
//! - `trees/<sha>/`: a read-only checkout of one commit, shared by every project that pins it.

use manifest::{GitSha, GitUrl};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

#[derive(Debug, Clone)]
pub struct GitCache {
    dir: PathBuf,
    /// Extra `git -c` settings, such as `url.<mirror>.insteadOf`.
    config: Vec<(String, String)>,
}

impl GitCache {
    /// A relative `dir` is taken against the current directory now, since Git resolves some paths
    /// against the work tree it extracts into.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        Self { dir: std::path::absolute(&dir).unwrap_or(dir), config: Vec::new() }
    }

    /// Adds a `git -c key=value` setting to every command, for example to fetch from a mirror.
    pub fn with_config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.config.push((key.into(), value.into()));
        self
    }

    /// Whether the tree of `sha` is already extracted, so `tree` needs no fetch.
    pub fn cached(&self, sha: &GitSha) -> bool {
        self.tree_dir(sha).is_dir()
    }

    /// A directory holding `url`'s tree at `sha`, fetching and extracting it when the cache
    /// lacks it.
    pub fn tree(&self, url: &GitUrl, sha: &GitSha) -> Result<PathBuf, GitError> {
        let tree = self.tree_dir(sha);
        if tree.is_dir() {
            return Ok(tree);
        }
        let repo = self.repo(url)?;
        if self.object_type(&repo, sha)?.is_none() {
            self.fetch(&repo, url, sha)?;
        }
        match self.object_type(&repo, sha)?.as_deref() {
            Some("commit") => {}
            Some(kind) => {
                return Err(GitError::NotACommit {
                    url: url.clone(),
                    sha: sha.clone(),
                    kind: kind.to_owned(),
                });
            }
            None => return Err(GitError::MissingCommit { url: url.clone(), sha: sha.clone() }),
        }
        self.extract(&repo, sha, &tree)?;
        Ok(tree)
    }

    fn tree_dir(&self, sha: &GitSha) -> PathBuf {
        self.dir.join("trees").join(sha.as_str())
    }

    /// The bare repository for `url`, created empty when missing.
    fn repo(&self, url: &GitUrl) -> Result<PathBuf, GitError> {
        let (owner, name) = url.repository();
        let repo = self.dir.join("repos").join(owner).join(format!("{name}.git"));
        if !repo.join("HEAD").is_file() {
            fs::create_dir_all(&repo).map_err(GitError::Io)?;
            self.git(&repo, &["init", "--quiet", "--bare"])?;
        }
        Ok(repo)
    }

    /// The type of object `sha` names in `repo` (`commit`, `tag`, …), or `None` when absent.
    fn object_type(&self, repo: &Path, sha: &GitSha) -> Result<Option<String>, GitError> {
        let output = self.run(repo, &["cat-file", "-t", sha.as_str()])?;
        Ok(output.status.success().then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned()))
    }

    /// Fetches exactly `sha` from `url` into `repo`, without its history.
    fn fetch(&self, repo: &Path, url: &GitUrl, sha: &GitSha) -> Result<(), GitError> {
        let output =
            self.run(repo, &["fetch", "--quiet", "--no-tags", "--depth=1", url.as_str(), sha.as_str()])?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        if stderr.contains("not our ref") {
            return Err(GitError::MissingCommit { url: url.clone(), sha: sha.clone() });
        }
        Err(GitError::Command { command: format!("git fetch {url} {sha}"), stderr })
    }

    /// Writes the tree of `sha` into `tree`, through a temporary directory so a partial extraction is
    /// never visible.
    fn extract(&self, repo: &Path, sha: &GitSha, tree: &Path) -> Result<(), GitError> {
        let trees = self.dir.join("trees");
        let temporary = trees.join(format!(".{sha}.{}", std::process::id()));
        let index = trees.join(format!(".{sha}.{}.index", std::process::id()));
        let _ = fs::remove_dir_all(&temporary);
        fs::create_dir_all(&temporary).map_err(GitError::Io)?;
        let mut command = self.command(repo);
        command.env("GIT_INDEX_FILE", &index);
        command.arg("--work-tree").arg(&temporary).args([
            "checkout",
            "--quiet",
            "--force",
            sha.as_str(),
            "--",
            ".",
        ]);
        let result = check(command.output().map_err(GitError::Io)?, "git checkout");
        let _ = fs::remove_file(&index);
        if let Err(e) = result {
            let _ = fs::remove_dir_all(&temporary);
            return Err(e);
        }
        if fs::rename(&temporary, tree).is_err() {
            // Another process extracted the same commit first.
            let _ = fs::remove_dir_all(&temporary);
            if !tree.is_dir() {
                return Err(GitError::Io(std::io::Error::other(format!("cannot create {}", tree.display()))));
            }
        }
        Ok(())
    }

    /// Runs `git` in `repo` and fails unless it succeeds.
    fn git(&self, repo: &Path, args: &[&str]) -> Result<Output, GitError> {
        check(self.run(repo, args)?, &format!("git {}", args.join(" ")))
    }

    /// Runs `git` in `repo` and returns its output whatever its status.
    fn run(&self, repo: &Path, args: &[&str]) -> Result<Output, GitError> {
        self.command(repo).args(args).output().map_err(GitError::Io)
    }

    fn command(&self, repo: &Path) -> Command {
        let mut command = Command::new("git");
        command.env("GIT_TERMINAL_PROMPT", "0").arg("--git-dir").arg(repo);
        for (key, value) in &self.config {
            command.arg("-c").arg(format!("{key}={value}"));
        }
        command
    }
}

fn check(output: Output, command: &str) -> Result<Output, GitError> {
    if output.status.success() {
        return Ok(output);
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    Err(GitError::Command { command: command.to_owned(), stderr })
}

#[derive(Debug)]
pub enum GitError {
    /// `git` could not be started, or a cache directory could not be written.
    Io(std::io::Error),
    /// A `git` command exited unsuccessfully.
    Command { command: String, stderr: String },
    /// The remote does not have the pinned commit.
    MissingCommit { url: GitUrl, sha: GitSha },
    /// The pinned hash names another kind of object, such as an annotated tag.
    NotACommit { url: GitUrl, sha: GitSha, kind: String },
}

impl fmt::Display for GitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GitError::Io(e) => write!(f, "{e}"),
            GitError::Command { command, stderr } => write!(f, "`{command}` failed: {stderr}"),
            GitError::MissingCommit { url, sha } => write!(f, "{url} has no commit {sha}"),
            GitError::NotACommit { url, sha, kind } => write!(f, "{sha} in {url} is a {kind}, not a commit"),
        }
    }
}

impl std::error::Error for GitError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{TempDir, git_repo};

    const URL: &str = "https://github.com/org/dep";

    fn url() -> GitUrl {
        GitUrl::try_from(URL.to_owned()).unwrap()
    }

    fn sha(s: &str) -> GitSha {
        GitSha::try_from(s.to_owned()).unwrap()
    }

    #[test]
    fn fetches_a_pinned_commit_once_then_serves_it_from_the_cache() {
        let dir = TempDir::new();
        let remote = dir.path().join("remote");
        let first = git_repo(&remote, &[("tl.toml", ""), ("a.tlane", "let a = 1")]);
        let second = git_repo(&remote, &[("b.tlane", "let b = 2")]);
        let cache = GitCache::new(dir.path().join("cache"))
            .with_config(format!("url.{}.insteadOf", remote.display()), URL);

        // An older commit, not the remote's tip, still fetches by hash.
        assert!(!cache.cached(&sha(&first)));
        let tree = cache.tree(&url(), &sha(&first)).unwrap();
        assert!(cache.cached(&sha(&first)));
        assert_eq!(tree, dir.path().join("cache/trees").join(&first));
        assert_eq!(fs::read_to_string(tree.join("a.tlane")).unwrap(), "let a = 1");
        assert!(!tree.join("b.tlane").exists());
        assert!(dir.path().join("cache/repos/org/dep.git/HEAD").is_file());

        let tip = cache.tree(&url(), &sha(&second)).unwrap();
        assert!(tip.join("a.tlane").is_file() && tip.join("b.tlane").is_file());

        // With the remote gone, both commits still come from the cache.
        fs::remove_dir_all(&remote).unwrap();
        assert_eq!(cache.tree(&url(), &sha(&first)).unwrap(), tree);
        assert_eq!(cache.tree(&url(), &sha(&second)).unwrap(), tip);
    }

    #[test]
    fn a_relative_cache_dir_becomes_absolute() {
        let cache = GitCache::new(".tensorlane");
        assert!(cache.dir.is_absolute());
        assert_eq!(cache.dir, std::env::current_dir().unwrap().join(".tensorlane"));
    }

    #[test]
    fn a_commit_the_remote_lacks_is_reported() {
        let dir = TempDir::new();
        let remote = dir.path().join("remote");
        git_repo(&remote, &[("a.tlane", "")]);
        let cache = GitCache::new(dir.path().join("cache"))
            .with_config(format!("url.{}.insteadOf", remote.display()), URL);
        let missing = sha(&"1".repeat(40));
        let error = cache.tree(&url(), &missing).unwrap_err();
        assert!(matches!(&error, GitError::MissingCommit { sha, .. } if *sha == missing), "{error}");
        assert!(!dir.path().join("cache/trees").join(missing.as_str()).exists());
    }

    #[test]
    fn a_pin_must_name_a_commit_not_an_annotated_tag() {
        let dir = TempDir::new();
        let remote = dir.path().join("remote");
        git_repo(&remote, &[("a.tlane", "")]);
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .arg("-C")
                .arg(&remote)
                .args(["-c", "user.name=test", "-c", "user.email=test@example.invalid"])
                .args(args)
                .output()
                .unwrap();
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        };
        git(&["tag", "--annotate", "v1", "--message", "v1"]);
        let tag = git(&["rev-parse", "v1"]);
        let cache = GitCache::new(dir.path().join("cache"))
            .with_config(format!("url.{}.insteadOf", remote.display()), URL);
        let error = cache.tree(&url(), &sha(&tag)).unwrap_err();
        assert!(matches!(&error, GitError::NotACommit { kind, .. } if kind == "tag"), "{error}");
        assert!(!cache.cached(&sha(&tag)));
    }

    #[test]
    fn an_unreachable_remote_is_a_command_error() {
        let dir = TempDir::new();
        let cache = GitCache::new(dir.path().join("cache"))
            .with_config(format!("url.{}.insteadOf", dir.path().join("nowhere").display()), URL);
        let error = cache.tree(&url(), &sha(&"1".repeat(40))).unwrap_err();
        assert!(matches!(error, GitError::Command { .. }), "{error}");
    }
}
