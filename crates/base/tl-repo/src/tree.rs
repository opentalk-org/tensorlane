//! Offline checkout discovery and lazy, version-checked source reads.
use std::{
    fs::{self, File, Metadata},
    io::{Read, Write},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::{Path, PathBuf},
};
use tl_core::{Map, Result, Set, invalid, repo_path, runtime};
use tl_run::GitRevision;
use tl_source::Vfs;

use crate::{
    Dependency, WorkingTree,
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
    /// Every field, for the stat fingerprint of a checkout (see `fingerprint.rs`).
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        let (seconds, nanos) = self.ctime;
        for field in [self.dev, self.ino, seconds as u64, nanos as u64, self.size] {
            out.extend(field.to_le_bytes());
        }
        out.push(u8::from(self.executable));
    }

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

// Bound one expanded assignment to a control frame of qualified pins and
// one plan summary of file identities. Charge the full UTF-8 path and
// 40-byte Git ID per occurrence, even through diamonds in the lock graph.
struct Expansion {
    pins: usize,
    files: usize,
}

impl Expansion {
    fn new() -> Self {
        Self { pins: 1 << 20, files: 16 << 20 }
    }

    fn reserve(&mut self, prefix: &str, pins: &Map<String, Dependency>) -> Result<()> {
        for (alias, pin) in pins {
            if pin.git.is_empty() {
                return Err(invalid("missing dependency repository"));
            }
            let bytes = prefix.len() + alias.len() + 2 + pin.git.len() + pin.revision.as_str().len();
            self.pins = self
                .pins
                .checked_sub(bytes)
                .ok_or_else(|| invalid("expanded dependency pins exceed the project byte budget"))?;
        }
        Ok(())
    }

    fn charge(&mut self, prefix_len: usize, tree: &WorkingTree) -> Result<()> {
        for name in tree.files.keys() {
            self.files = self
                .files
                .checked_sub(prefix_len + name.len() + 40)
                .ok_or_else(|| invalid("expanded dependency files exceed the project byte budget"))?;
        }
        Ok(())
    }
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
            let mut pending = vec![(String::new(), self)];
            while let Some((prefix, tree)) = pending.pop() {
                for (alias, child) in &tree.mounts {
                    let mount = format!("{prefix}@{alias}/");
                    paths.extend(child.files.keys().map(|path| format!("{mount}{path}")));
                    pending.push((mount, child));
                }
            }
            paths.sort_unstable();
        }
        paths
    }

    fn size(&self, path: &str) -> Result<u64> {
        match self.entry(path)? {
            (_, _, Entry::Local { stamp, .. }) => Ok(stamp.size),
            (tree, _, Entry::Pinned(oid)) => {
                let out = crate::git::git(&tree.root, &["cat-file", "-s", oid])?;
                crate::git::utf8(&out)?.trim_end().parse().map_err(runtime)
            }
        }
    }

    fn read(&self, path: &str) -> Result<Vec<u8>> {
        let (tree, name, entry) = self.entry(path)?;
        match entry {
            Entry::Local { stamp, .. } => {
                let mut file = open_file(&tree.root, name, *stamp)?;
                let mut data = Vec::new();
                (&mut file).take(stamp.size).read_to_end(&mut data).map_err(runtime)?;
                stamp.check(&file)?;
                if data.len() as u64 != stamp.size {
                    return Err(invalid("incomplete checkout read"));
                }
                Ok(data)
            }
            Entry::Pinned(oid) => {
                let mut data = Vec::new();
                tree.copy_blob(oid, u64::MAX, &mut data)?;
                Ok(data)
            }
        }
    }
}

pub(super) fn index_path(root: &Path) -> Result<PathBuf> {
    // --git-path index follows the last symlink. Resolve only the directory
    // of this worktree so that the link itself stays visible to index_stamp.
    let path = git(root, &["rev-parse", "--absolute-git-dir"])?;
    let dir = utf8(&path)?.strip_suffix('\n').ok_or_else(|| invalid("invalid Git directory"))?;
    Ok(Path::new(dir).join("index"))
}

pub(super) fn index_stamp(index: &Path) -> Result<Option<Stamp>> {
    match index.symlink_metadata() {
        Ok(meta) if meta.is_file() => Ok(Some(Stamp::from(&meta))),
        Ok(_) => Err(invalid("invalid Git index file")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(runtime(e)),
    }
}

impl WorkingTree {
    pub(super) fn copy_blob(&self, oid: &str, limit: u64, out: &mut impl Write) -> Result<u64> {
        let mut blobs = self.blobs.lock().map_err(|_| invalid("Git blob reader unavailable"))?;
        if blobs.is_none() {
            *blobs = Some(Blobs::start(&self.root)?);
        }
        let result = blobs.as_mut().unwrap().copy(oid, limit, out);
        // An interrupted stream need not end on the next object boundary.
        if result.is_err() {
            *blobs = None;
        }
        result
    }

    pub(super) fn entry<'p>(&self, path: &'p str) -> Result<(&Self, &'p str, &Entry)> {
        let mut name = repo_path(path)?;
        let mut tree = self;
        while let Some((alias, rest)) = name.strip_prefix('@').and_then(|s| s.split_once('/')) {
            tree = tree.mounts.get(alias).ok_or_else(|| invalid("unknown dependency"))?;
            name = rest;
        }
        let entry = tree.files.get(name).ok_or_else(|| invalid(format!("missing {path}")))?;
        Ok((tree, name, entry))
    }

    pub(super) fn from_files(root: PathBuf, files: Map<String, Entry>) -> Self {
        Self { files, root, mounts: Map::new(), blobs: Default::default() }
    }

    pub(super) fn open(dir: &Path) -> Result<Self> {
        let root = crate::project::checkout_root(dir)?;
        let index = index_path(&root)?;
        let before = index_stamp(&index)?;
        let files = visible(&root, None)?;
        if index_stamp(&index)? != before {
            return Err(invalid("Git index changed during discovery"));
        }
        let mut tree = Self::from_files(root, files);
        tree.attach_local(&crate::project::prefix(&tree.root)?)?;
        Ok(tree)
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
        if dir != other.root || dir == self.root {
            return Err(invalid("dependency override must be a Git root"));
        }
        self.mounts.insert(alias.to_owned(), other);
        Ok(())
    }

    pub(super) fn attach_commit(&mut self, alias: &str, sha: &GitRevision, path: Option<&str>) -> Result<()> {
        self.check_alias(alias)?;
        verify_type(&self.root, sha, "commit").map_err(|_| {
            invalid(format!("missing or invalid commit for @{alias}, use tl check --update-lock"))
        })?;
        // A project below the top level of its repository is that directory
        // of the pinned commit. Its manifest and lock are read from there.
        let source = match path {
            None => sha.clone(),
            Some(path) => crate::git::project_tree(&self.root, sha, path)?
                .ok_or_else(|| invalid(format!("@{alias} has no directory {path} at its pinned commit")))?,
        };
        let mut tree = Self::from_git(&self.root, &source)?;
        // All pinned dependencies share the project's object database.
        tree.blobs = self.blobs.clone();
        self.mounts.insert(alias.to_owned(), tree);
        Ok(())
    }

    pub(super) fn expand_children(
        &mut self,
        pins: &Map<String, Dependency>,
        fetch: bool,
        mut mount: impl FnMut(&mut Self, &str, &Dependency) -> Result<()>,
        mut resolve: impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>,
    ) -> Result<()> {
        let mut budget = Expansion::new();
        budget.reserve("", pins)?;
        for (alias, pin) in pins {
            mount(self, alias, pin)?;
            let child = self.mounts.get_mut(alias).ok_or_else(|| invalid("unmounted dependency"))?;
            let prefix = format!("@{alias}/");
            budget.charge(prefix.len(), child)?;
            // An override has its own checkout and object database. Its
            // proposed source replaces the parent's direct pin.
            let id = (child.root == self.root).then_some(&pin.revision);
            child.expand(prefix, id, fetch, &mut budget, &mut resolve)?;
        }
        Ok(())
    }

    // Each traversal stays in one object database. Track active commits
    // along the current path only, so two siblings can share a dependency.
    fn expand(
        &mut self,
        prefix: String,
        id: Option<&GitRevision>,
        fetch: bool,
        budget: &mut Expansion,
        resolve: &mut impl FnMut(&str, &dyn Vfs) -> Result<Map<String, Dependency>>,
    ) -> Result<()> {
        enum Step<'a> {
            Enter(String, &'a mut WorkingTree, Option<String>),
            Leave(String),
        }
        let mut active = Set::new();
        let mut pending = vec![Step::Enter(prefix, self, id.map(|id| id.as_str().to_owned()))];
        while let Some(step) = pending.pop() {
            let (prefix, tree, id) = match step {
                Step::Leave(id) => {
                    active.remove(&id);
                    continue;
                }
                Step::Enter(prefix, tree, id) => (prefix, tree, id),
            };
            if let Some(id) = id {
                active.insert(id.clone());
                pending.push(Step::Leave(id));
            }
            let pins = resolve(&prefix, tree).map_err(|e| e.context(&prefix))?;
            budget.reserve(&prefix, &pins)?;
            for (alias, pin) in &pins {
                tree.check_alias(alias)?;
                let sha = pin.revision.as_str();
                if active.contains(sha) {
                    return Err(invalid(format!("cyclic dependency at {prefix}@{alias}")));
                }
                if fetch {
                    crate::transfer::pin(&tree.root, &pin.git, sha, Some(sha))?;
                }
                tree.attach_commit(alias, &pin.revision, pin.path.as_deref())
                    .map_err(|e| e.context(&prefix))?;
                budget.charge(prefix.len() + alias.len() + 2, &tree.mounts[alias])?;
            }
            for (alias, child) in tree.mounts.iter_mut().rev() {
                // An override also has the directories its checkout mounts by
                // path. Those have no pin and no dependencies of their own.
                let Some(pin) = pins.get(alias) else { continue };
                let sha = pin.revision.as_str().to_owned();
                pending.push(Step::Enter(format!("{prefix}@{alias}/"), child, Some(sha)));
            }
        }
        Ok(())
    }
}
