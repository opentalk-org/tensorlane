//! Offline checkout discovery and lazy, version-checked source reads.
use std::{
    fs::{self, File, Metadata},
    io::Read,
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::{Path, PathBuf},
};
use tl_core::{Map, Result, Set, invalid, repo_path, runtime};
use tl_run::GitRevision;
use tl_source::Vfs;

use crate::{
    WorkingTree,
    git::{Blobs, git, utf8, verify_type},
};

/// Replacements and in-place edits (even with restored mtime) invalidate a read.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Stamp {
    dev: u64,
    ino: u64,
    ctime: (i64, i64),
    pub size: u64,
    pub executable: bool,
}

impl From<&Metadata> for Stamp {
    fn from(meta: &Metadata) -> Self {
        Self {
            dev: meta.dev(),
            ino: meta.ino(),
            ctime: (meta.ctime(), meta.ctime_nsec()),
            size: meta.len(),
            executable: meta.mode() & 0o100 != 0,
        }
    }
}

impl Stamp {
    pub fn check(&self, file: &File) -> Result<()> {
        let meta = file.metadata().map_err(runtime)?;
        if !meta.is_file() || *self != Self::from(&meta) {
            return Err(invalid("checkout changed during snapshot"));
        }
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
pub enum Entry {
    Local { stamp: Stamp, untracked: bool },
    Pinned(String),
}

pub fn included(path: &str) -> Result<bool> {
    if path == "tl.local.toml" || path.split('/').any(|p| p == ".tensorlane") {
        return Ok(false);
    }
    if path.starts_with('@') {
        return Err(invalid("paths beginning with @ are reserved for dependencies"));
    }
    repo_path(path)?;
    Ok(true)
}

pub fn visible(root: &Path, exclude: Option<&Path>) -> Result<Map<String, Entry>> {
    let ignored = git(root, &["ls-files", "-ci", "-z", "--exclude-standard"])?;
    let skip: Set<_> = utf8(&ignored)?.split_terminator('\0').collect();
    let paths = git(root, &["ls-files", "-cotz", "--exclude-standard"])?;
    let mut files = Map::new();
    for record in utf8(&paths)?.split_terminator('\0') {
        let (tag, path) = record.split_once(' ').ok_or_else(|| invalid("invalid Git listing"))?;
        if skip.contains(path) || path.ends_with('/') || !included(path)? {
            continue;
        }
        if exclude.is_some_and(|dir| Path::new(path).starts_with(dir)) {
            if tag != "?" {
                return Err(invalid("tracked file in the selected store directory"));
            }
            continue;
        }
        match fs::symlink_metadata(root.join(path)) {
            Ok(meta) if meta.is_symlink() => return Err(invalid(format!("linked project file {path}"))),
            Ok(meta) if meta.is_file() => {
                files.insert(path.into(), Entry::Local { stamp: Stamp::from(&meta), untracked: tag == "?" });
            }
            Ok(meta) if meta.is_dir() => (),
            Ok(_) => return Err(invalid(format!("unsupported project file {path}"))),
            Err(e)
                if matches!(e.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory) => {}
            Err(_) => return Err(invalid(format!("cannot inspect {path}"))),
        }
    }
    Ok(files)
}

pub fn open_file(root: &Path, path: &str, stamp: Stamp) -> Result<File> {
    let full = root.join(repo_path(path)?);
    let file = File::open(&full).map_err(|_| invalid(format!("cannot open {path}")))?;
    stamp.check(&file)?;
    if fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).ok().as_ref() != Some(&full) {
        return Err(invalid(format!("path escapes or changed in checkout: {path}")));
    }
    Ok(file)
}

impl Vfs for WorkingTree {
    fn paths(&self) -> Vec<String> {
        let mut paths: Vec<_> = self.files.keys().cloned().collect();
        if !self.mounts.is_empty() {
            for (alias, tree) in &self.mounts {
                paths.extend(tree.files.keys().map(|path| format!("@{alias}/{path}")));
            }
            paths.sort_unstable();
        }
        paths
    }

    fn read(&self, path: &str) -> Result<Vec<u8>> {
        let path = repo_path(path)?;
        if let Some((alias, name)) = path.strip_prefix('@').and_then(|s| s.split_once('/')) {
            return self.mounts.get(alias).ok_or_else(|| invalid("unknown dependency"))?.read(name);
        }
        match self.files.get(path) {
            Some(Entry::Local { stamp, .. }) => {
                let mut file = open_file(&self.root, path, *stamp)?;
                let mut data = Vec::new();
                (&mut file).take(stamp.size).read_to_end(&mut data).map_err(runtime)?;
                stamp.check(&file)?;
                if data.len() as u64 != stamp.size {
                    return Err(invalid("incomplete checkout read"));
                }
                Ok(data)
            }
            Some(Entry::Pinned(oid)) => {
                let mut blobs = self.blobs.lock().map_err(|_| invalid("Git blob reader unavailable"))?;
                if blobs.is_none() {
                    *blobs = Some(Blobs::start(&self.root)?);
                }
                let result = blobs.as_mut().unwrap().read(oid);
                if result.is_err() {
                    *blobs = None;
                }
                result
            }
            None => Err(invalid(format!("missing {path}"))),
        }
    }
}

pub fn checkout_root(dir: &Path) -> Result<PathBuf> {
    let base =
        git(dir, &["rev-parse", "--show-toplevel"]).map_err(|_| invalid("expected a Git working tree"))?;
    let path = utf8(&base)?.strip_suffix('\n').ok_or_else(|| invalid("invalid Git root"))?;
    PathBuf::from(path).canonicalize().map_err(runtime)
}

impl WorkingTree {
    pub(super) fn from_files(root: PathBuf, files: Map<String, Entry>) -> Self {
        Self { files, root, mounts: Map::new(), blobs: Default::default() }
    }

    pub(super) fn open(dir: &Path) -> Result<Self> {
        let root = checkout_root(dir)?;
        let files = visible(&root, None)?;
        Ok(Self::from_files(root, files))
    }

    pub(super) fn read_local_config(&self) -> Result<Option<String>> {
        let path = "tl.local.toml";
        let meta = match self.root.join(path).symlink_metadata() {
            Ok(meta) if meta.is_file() => meta,
            Ok(_) => return Err(invalid("invalid local configuration file")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(runtime(e)),
        };
        let stamp = Stamp::from(&meta);
        let mut file = open_file(&self.root, path, stamp)?;
        let mut data = String::new();
        file.read_to_string(&mut data).map_err(runtime)?;
        stamp.check(&file)?;
        Ok(Some(data))
    }

    pub(super) fn check_alias(&self, alias: &str) -> Result<()> {
        if alias.is_empty()
            || matches!(alias, "." | ".." | "override")
            || alias.starts_with('-')
            || !alias.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            return Err(invalid("invalid dependency alias"));
        }
        if self.mounts.contains_key(alias) {
            return Err(invalid(format!("duplicate dependency @{alias}")));
        }
        Ok(())
    }

    pub(super) fn attach_checkout(&mut self, alias: &str, dir: &Path) -> Result<()> {
        self.check_alias(alias)?;
        let dir = self.root.join(dir).canonicalize().map_err(runtime)?;
        let other = Self::discover(&dir)?;
        if dir != other.root {
            return Err(invalid("dependency override must be a Git root"));
        }
        self.mounts.insert(alias.to_owned(), other);
        Ok(())
    }

    pub(super) fn attach_commit(&mut self, alias: &str, sha: &GitRevision) -> Result<()> {
        self.check_alias(alias)?;
        verify_type(&self.root, sha, "commit").map_err(|_| {
            invalid(format!("missing or invalid commit for @{alias}, use tl check --update-lock"))
        })?;
        let mut tree = Self::from_git(&self.root, sha)?;
        // All pinned dependencies share the project's object database.
        tree.blobs = self.blobs.clone();
        self.mounts.insert(alias.to_owned(), tree);
        Ok(())
    }
}
