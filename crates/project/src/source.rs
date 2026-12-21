//! Where a package's files come from.

use crate::git::{GitCache, GitError};
use crate::load::ignored_dir;
use manifest::{GitSha, GitUrl, LocalPath, RepoPath};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// A tree of files with paths relative to its root.
pub trait Source: std::fmt::Debug {
    /// Every file in the tree, in path order. Implementations may leave out files inside
    /// directories that discovery ignores (hidden ones and `__pycache__`).
    fn paths(&self) -> io::Result<Vec<RepoPath>>;

    fn read(&self, path: &RepoPath) -> io::Result<String>;
}

/// Opens the sources that packages refer to.
pub trait Loader {
    /// A local checkout named by a `[deps.override]` path.
    fn local(&self, path: &LocalPath) -> io::Result<Box<dyn Source>>;

    /// A Git dependency at a pinned commit.
    fn remote(&self, url: &GitUrl, sha: &GitSha) -> Result<Box<dyn Source>, GitError>;
}

/// A directory on disk.
#[derive(Debug)]
pub struct DirSource {
    root: PathBuf,
}

impl DirSource {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
}

impl Source for DirSource {
    fn paths(&self) -> io::Result<Vec<RepoPath>> {
        let mut paths = Vec::new();
        walk(&self.root, "", &mut paths)?;
        paths.sort();
        Ok(paths)
    }

    fn read(&self, path: &RepoPath) -> io::Result<String> {
        fs::read_to_string(self.root.join(path.as_str()))
    }
}

/// Collects files under `dir`, whose path relative to the root is `prefix`; symlinks to
/// directories are not followed.
fn walk(dir: &Path, prefix: &str, paths: &mut Vec<RepoPath>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("non-UTF-8 file name in {}", dir.display()),
            ));
        };
        let relative = if prefix.is_empty() { name.to_owned() } else { format!("{prefix}/{name}") };
        let kind = entry.file_type()?;
        if kind.is_dir() {
            if !ignored_dir(name) {
                walk(&entry.path(), &relative, paths)?;
            }
        } else if kind.is_file() || (kind.is_symlink() && entry.path().is_file()) {
            let path = RepoPath::try_from(relative)
                .map_err(|message| io::Error::new(io::ErrorKind::InvalidData, message))?;
            paths.push(path);
        }
    }
    Ok(())
}

/// Files held in memory, for tests and editors.
#[derive(Debug, Default, Clone)]
pub struct MemorySource {
    files: BTreeMap<RepoPath, String>,
}

impl MemorySource {
    pub fn new(files: impl IntoIterator<Item = (RepoPath, String)>) -> Self {
        Self { files: files.into_iter().collect() }
    }
}

impl Source for MemorySource {
    fn paths(&self) -> io::Result<Vec<RepoPath>> {
        Ok(self.files.keys().cloned().collect())
    }

    fn read(&self, path: &RepoPath) -> io::Result<String> {
        self.files.get(path).cloned().ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, path.to_string()))
    }
}

/// This machine: overrides resolve against the root project's directory, and Git dependencies
/// come from the cache, fetched when missing.
#[derive(Debug)]
pub struct Machine {
    pub root: PathBuf,
    pub cache: GitCache,
}

impl Loader for Machine {
    fn local(&self, path: &LocalPath) -> io::Result<Box<dyn Source>> {
        let dir = self.root.join(path.as_str());
        if !dir.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} is not a directory", dir.display()),
            ));
        }
        Ok(Box::new(DirSource::new(dir)))
    }

    fn remote(&self, url: &GitUrl, sha: &GitSha) -> Result<Box<dyn Source>, GitError> {
        Ok(Box::new(DirSource::new(self.cache.tree(url, sha)?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::TempDir;

    #[test]
    fn dir_source_lists_files_in_path_order_and_skips_ignored_dirs() {
        let dir = TempDir::new();
        dir.write("b.tlane", "let b = 1");
        dir.write("a/z.py", "");
        dir.write("a/b/c.tlane", "");
        dir.write(".git/config", "");
        dir.write("ops/__pycache__/x.pyc", "");
        dir.write(".hidden", "");
        let source = DirSource::new(dir.path());
        let paths: Vec<_> = source.paths().unwrap().iter().map(|p| p.to_string()).collect();
        assert_eq!(paths, [".hidden", "a/b/c.tlane", "a/z.py", "b.tlane"]);
        let b = RepoPath::try_from("b.tlane".to_owned()).unwrap();
        assert_eq!(source.read(&b).unwrap(), "let b = 1");
    }

    #[test]
    fn machine_opens_overrides_relative_to_the_root() {
        let dir = TempDir::new();
        dir.write("app/tl.toml", "");
        dir.write("dep/tl.toml", "");
        let machine =
            Machine { root: dir.path().join("app"), cache: GitCache::new(dir.path().join("cache")) };
        let local = |s: &str| machine.local(&LocalPath::try_from(s.to_owned()).unwrap());
        assert_eq!(local("../dep").unwrap().paths().unwrap().len(), 1);
        assert_eq!(local("../missing").unwrap_err().kind(), io::ErrorKind::NotFound);
    }
}
