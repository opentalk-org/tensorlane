//! Capture raw bytes once. Neither checkout filters nor subsequent file edits
//! can change what compilation, planning and run publication have in common.
use crate::{
    Dependency, Repository, WorkingTree,
    git::{command, git, input, output, resolve, revision, tree_id, utf8, verify_objects, verify_type},
    project::{checkout_root, prefix},
    tree::{Entry, Stamp, index_path, index_stamp, open_file, visible},
};
use std::{
    fs::File,
    io::Write,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tl_core::{Map, Result, invalid, runtime};
use tl_run::GitRevision;
use tl_source::Vfs;

/// A local checkout or a bare repository. The cache holds only the latest
/// checkout's file identities and immutable Git blob IDs.
pub struct GitRepository {
    /// The project directory, or the Git directory of a bare repository.
    pub(super) root: PathBuf,
    /// The project's path below the Git top level. Empty at the top level
    /// and in a bare repository, whose commits are rooted at the project.
    pub(super) prefix: String,
    pub(super) common: PathBuf,
    pub(super) index: Option<PathBuf>,
    cache: Mutex<Option<CachedTree>>,
    /// Owner-supplied `tl.local.toml` text that replaces the file on disk
    /// (see `upstream.rs`). It never crosses a session or reaches a commit.
    pub(super) local: Option<String>,
}

struct CachedTree {
    tree: GitRevision,
    blobs: Map<String, (Stamp, String)>,
}

use tl_run::Preview;

/// How a project base commit's message begins, before the commit it names.
const BASE: &str = "Tensorlane project base\n\nTensorlane-Base: ";

#[derive(PartialEq, Eq)]
pub(super) enum Assignment {
    Preview,
    Run,
    Edit,
}

/// An assigned snapshot has no public repository, write, or transfer handle.
pub struct GitVfs {
    pub(super) view: WorkingTree,
    pub(super) tree: GitRevision,
    /// A commit rooted at the project: the checked-out commit, or for a
    /// project in a subdirectory its `project_base`.
    pub(super) base: Option<GitRevision>,
    pub(super) dirty: bool,
    pub(super) untracked: u64,
    pub(super) overridden: bool,
    pub(super) assignment: Assignment,
}

impl Vfs for GitVfs {
    fn paths(&self) -> Vec<String> {
        self.view.paths()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.view.read(path)
    }
    fn size(&self, path: &str) -> Result<u64> {
        self.view.size(path)
    }
}

impl GitVfs {
    pub fn preview(&self) -> Preview {
        if let Some(base) = &self.base
            && !self.dirty
        {
            return Preview::Commit(base.clone());
        }
        Preview::Tree(self.tree.clone())
    }

    /// Stream one immutable staged file without allocating the entire object.
    pub fn copy_file(&self, path: &str, limit: u64, out: &mut impl Write) -> Result<u64> {
        let (tree, _, entry) = self.view.entry(path)?;
        let Entry::Pinned(oid) = entry else { return Err(invalid("expected a Git blob")) };
        tree.copy_blob(oid, limit, out)
    }

    /// Consume a pinned blob using a dedicated reader. Reject sizes above
    /// the supplied limit before calling the consumer. A slow consumer
    /// holds no lock on other files in this snapshot.
    pub fn stream_file<T>(
        &self,
        path: &str,
        limit: u64,
        read: impl FnOnce(&mut dyn std::io::BufRead) -> Result<T>,
    ) -> Result<T> {
        let (tree, _, entry) = self.view.entry(path)?;
        let Entry::Pinned(oid) = entry else { return Err(invalid("expected a Git blob")) };
        crate::git::Blobs::start(tree.root())?.consume(oid, limit, read)
    }

    pub(super) fn mount(mut self, deps: &Map<String, Dependency>) -> Result<Self> {
        for (alias, dep) in deps {
            if dep.git.is_empty() {
                return Err(invalid("missing dependency repository"));
            }
            if !self.view.mounts.contains_key(alias) {
                self.view.attach_commit(alias, &dep.revision, dep.path.as_deref())?;
            }
        }
        Ok(self)
    }
}

impl GitRepository {
    pub fn open(dir: &Path) -> Result<Self> {
        let result =
            git(dir, &["rev-parse", "--path-format=absolute", "--git-common-dir", "--is-bare-repository"])?;
        let (common, kind) =
            utf8(&result)?.trim_end().rsplit_once('\n').ok_or_else(|| invalid("invalid Git directory"))?;
        let common = PathBuf::from(common).canonicalize().map_err(runtime)?;
        let bare = kind == "true";
        let root = if bare { common.clone() } else { checkout_root(dir)? };
        let index = if bare { None } else { Some(index_path(&root)?) };
        let prefix = if bare { String::new() } else { prefix(&root)? };
        Ok(Self { root, prefix, common, index, cache: Mutex::default(), local: None })
    }

    /// The commit a snapshot of this project is compared with and descends
    /// from. At the top level that is the checked-out commit. A project in
    /// a subdirectory cannot use it: its tree is the whole checkout and its
    /// history would follow every run to a remote. Such a project gets a
    /// parentless commit of its own directory at `head`, which names `head`
    /// and is the same object whenever it is derived again. None when
    /// `head` has no such directory.
    pub(super) fn project_base(&self, head: &GitRevision) -> Result<Option<GitRevision>> {
        if self.prefix.is_empty() {
            return Ok(Some(head.clone()));
        }
        let Some(tree) = self.base_tree(head)? else { return Ok(None) };
        let message = format!("{BASE}{}\nTensorlane-Prefix: {}\n", head.as_str(), self.prefix);
        let mut cmd = command(&self.root);
        for role in ["AUTHOR", "COMMITTER"] {
            cmd.env(format!("GIT_{role}_NAME"), "Tensorlane")
                .env(format!("GIT_{role}_EMAIL"), "tensorlane@localhost")
                .env(format!("GIT_{role}_DATE"), "@0 +0000");
        }
        cmd.args(["-c", "i18n.commitEncoding=UTF-8", "commit-tree", tree.as_str()]);
        let out = input(&mut cmd, message.as_bytes())?;
        if !out.status.success() {
            return Err(invalid("cannot create the project base commit"));
        }
        revision(&out.stdout).map(Some)
    }

    /// The checked-out commit a project base stands for, if `commit` is one.
    pub(super) fn checked_out(&self, commit: &GitRevision) -> Result<Option<GitRevision>> {
        let data = git(&self.root, &["cat-file", "commit", commit.as_str()])?;
        let Some((headers, body)) = utf8(&data)?.split_once("\n\n") else { return Ok(None) };
        let named = body.strip_prefix(BASE).and_then(|rest| rest.lines().next());
        if headers.lines().any(|line| line.starts_with("parent ")) {
            return Ok(None);
        }
        named.map(GitRevision::parse).transpose()
    }

    /// Reopen a proposed tree by exact ID without manufacturing a commit.
    pub fn at_tree(&self, tree: &GitRevision, deps: &Map<String, Dependency>) -> Result<GitVfs> {
        verify_type(&self.root, tree, "tree")?;
        GitVfs {
            view: WorkingTree::from_git(&self.root, tree)?,
            tree: tree.clone(),
            base: None,
            dirty: true,
            untracked: 0,
            overridden: false,
            assignment: Assignment::Preview,
        }
        .mount(deps)
    }

    /// Overrides are resolved only for an explicitly local working snapshot.
    pub fn with_overrides(
        &self,
        deps: &Map<String, Dependency>,
        overrides: &Map<String, PathBuf>,
    ) -> Result<GitVfs> {
        let mut snapshot = self.freeze(None)?;
        for (alias, path) in overrides {
            snapshot.view.check_alias(alias)?;
            if !deps.contains_key(alias) {
                return Err(invalid("undeclared dependency override"));
            }
            let other = self.checkout(path)?;
            snapshot.view.mounts.insert(alias.clone(), other.freeze(None)?.view);
            snapshot.overridden = true;
        }
        snapshot.mount(deps)
    }

    pub(super) fn freeze(&self, exclude: Option<&Path>) -> Result<GitVfs> {
        let index = self.index.as_ref().ok_or_else(|| invalid("bare repository has no working tree"))?;
        let mut cache = self.cache.lock().map_err(|_| invalid("snapshot cache unavailable"))?;
        let root = &self.root;
        let before = index_stamp(index)?;
        let head = resolve(root, "HEAD")?;
        if head.is_none() {
            git(root, &["symbolic-ref", "--quiet", "HEAD"])?;
        }
        let base = head.as_ref().map(|head| self.project_base(head)).transpose()?.flatten();
        let mounts = crate::mounts::on_disk(root, &self.prefix)?;
        // Each listed directory with the name its files take in the tree.
        let mut sources = vec![(String::new(), root.clone(), visible(root, exclude)?)];
        for (alias, _, dir) in &mounts {
            sources.push((format!("@{alias}/"), dir.clone(), visible(dir, None)?));
        }
        // Previews have no keep-ref. Git may have collected any unreferenced
        // object since the previous call, even if the checkout never changed.
        let previous = cache.as_ref().filter(|old| verify_objects(root, &old.tree, false).is_ok());
        let mut blobs = Map::new();
        let mut unchanged = true;
        let mut untracked = 0u64;
        for (name, dir, listing) in &sources {
            let mut changed = Vec::new();
            for (path, entry) in listing {
                let Entry::Local { stamp, untracked: new } = entry else { unreachable!() };
                if *new {
                    untracked = untracked
                        .checked_add(stamp.size)
                        .ok_or_else(|| invalid("untracked size overflow"))?;
                }
                let key = format!("{name}{path}");
                if let Some((old, oid)) = previous.and_then(|c| c.blobs.get(&key))
                    && old == stamp
                {
                    blobs.insert(key, (*stamp, oid.clone()));
                } else {
                    changed.push((path.as_str(), *stamp));
                }
            }
            unchanged &= changed.is_empty();
            let mut hashed = Map::new();
            for chunk in changed.chunks(96) {
                hash_files(dir, chunk, &mut hashed)?;
            }
            blobs.extend(hashed.into_iter().map(|(path, blob)| (format!("{name}{path}"), blob)));
        }
        let tree = match previous {
            Some(old) if unchanged && old.blobs.len() == blobs.len() => old.tree.clone(),
            _ => filtered_tree(root, &blobs)?,
        };
        // Only this project's directory decides: the rest of the checkout
        // may change, or hold staged work, without touching the snapshot.
        let dirty = match (&base, &head) {
            (Some(base), Some(head)) => {
                let paths = mounts.iter().map(|(_, path, _)| format!(":(top,literal){path}"));
                tree != tree_id(root, base)? || staged(root, head, paths)?
            }
            _ => true,
        };
        // A second pass also detects changes in the set of paths, visibility,
        // index membership and file modes during the first pass.
        let moved = |(name, dir, listing): &(String, PathBuf, Map<String, Entry>)| {
            visible(dir, exclude.filter(|_| name.is_empty())).map(|now| now != *listing)
        };
        if sources.iter().map(moved).collect::<Result<Vec<bool>>>()?.contains(&true)
            || resolve(root, "HEAD")? != head
            || index_stamp(index)? != before
        {
            return Err(invalid("checkout changed during snapshot"));
        }
        let mut view = WorkingTree::from_files(root.clone(), Map::new());
        for (alias, _, dir) in &mounts {
            view.mounts.insert(alias.clone(), WorkingTree::from_files(dir.clone(), Map::new()));
        }
        for (path, (_, oid)) in &blobs {
            let (files, name) = match path.strip_prefix('@').and_then(|rest| rest.split_once('/')) {
                Some((alias, name)) => (&mut view.mounts.get_mut(alias).unwrap().files, name),
                None => (&mut view.files, path.as_str()),
            };
            files.insert(name.to_owned(), Entry::Pinned(oid.clone()));
        }
        *cache = Some(CachedTree { tree: tree.clone(), blobs });
        Ok(GitVfs { view, tree, base, dirty, untracked, overridden: false, assignment: Assignment::Run })
    }
}

impl Repository for GitRepository {
    type Snapshot = GitVfs;
    fn working_tree(&self, deps: &Map<String, Dependency>) -> Result<GitVfs> {
        self.freeze(None)?.mount(deps)
    }
    fn at_commit(&self, sha: &GitRevision, deps: &Map<String, Dependency>) -> Result<GitVfs> {
        verify_type(&self.root, sha, "commit")?;
        let tree = tree_id(&self.root, sha)?;
        GitVfs {
            view: WorkingTree::from_git(&self.root, sha)?,
            tree,
            base: Some(sha.clone()),
            dirty: false,
            untracked: 0,
            overridden: false,
            assignment: Assignment::Run,
        }
        .mount(deps)
    }
}

/// Whether the index differs from `head` in the project or a mount.
fn staged(root: &Path, head: &GitRevision, mounts: impl Iterator<Item = String>) -> Result<bool> {
    let mut cmd = command(root);
    cmd.args(["diff-index", "--cached", "--quiet", "--no-ext-diff", head.as_str(), "--", "."]).args(mounts);
    let out = output(&mut cmd)?;
    match out.status.code() {
        Some(0) => Ok(false),
        Some(1) => Ok(true),
        _ => Err(invalid("could not check staged changes")),
    }
}

/// Pass open descriptors to Git in bounded groups. Reopening paths by name
/// here would permit a symlink substitution between validation and hashing.
fn hash_files(root: &Path, paths: &[(&str, Stamp)], blobs: &mut Map<String, (Stamp, String)>) -> Result<()> {
    let mut files: Vec<File> = Vec::with_capacity(paths.len());
    let mut cmd = command(root);
    cmd.args(["hash-object", "-w", "--no-filters", "--"]);
    for &(path, stamp) in paths {
        let file = open_file(root, path, stamp)?;
        cmd.arg(format!("/proc/{}/fd/{}", std::process::id(), file.as_raw_fd()));
        files.push(file);
    }
    let out = output(&mut cmd)?;
    if !out.status.success() {
        return Err(invalid("could not write snapshot blobs from open files"));
    }
    let mut ids = utf8(&out.stdout)?.lines();
    for (&(path, stamp), file) in paths.iter().zip(files) {
        stamp.check(&file)?;
        let id = ids.next().ok_or_else(|| invalid("missing Git blob ID"))?;
        GitRevision::parse(id)?;
        blobs.insert(path.to_owned(), (stamp, id.to_owned()));
    }
    Ok(())
}

fn filtered_tree(root: &Path, blobs: &Map<String, (Stamp, String)>) -> Result<GitRevision> {
    let dir = tempfile::tempdir().map_err(runtime)?;
    let index = dir.path().join("index");
    let mut entries = Vec::new();
    for (path, (stamp, oid)) in blobs {
        let mode = if stamp.executable { "100755" } else { "100644" };
        write!(entries, "{mode} {oid}\t{path}\0").map_err(runtime)?;
    }
    let mut cmd = command(root);
    cmd.env("GIT_INDEX_FILE", &index).args(["update-index", "-z", "--index-info"]);
    if !input(&mut cmd, &entries)?.status.success() {
        return Err(invalid("cannot stage snapshot index"));
    }
    let result = output(command(root).env("GIT_INDEX_FILE", index).arg("write-tree"))?;
    if !result.status.success() {
        return Err(invalid("cannot write snapshot tree"));
    }
    revision(&result.stdout)
}
