//! Capture raw bytes once. Neither checkout filters nor subsequent file edits
//! can change what compilation, planning and run publication have in common.
use crate::{
    Dependency, Repository, WorkingTree,
    git::{command, git, input, output, resolve, revision, tree_id, utf8, verify_objects, verify_type},
    tree::{Entry, Stamp, checkout_root, index_path, index_stamp, open_file, visible},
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
    pub(super) root: PathBuf,
    pub(super) common: PathBuf,
    pub(super) index: Option<PathBuf>,
    cache: Mutex<Option<CachedTree>>,
}

struct CachedTree {
    tree: GitRevision,
    blobs: Map<String, (Stamp, String)>,
}

use tl_run::Preview;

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

    pub(super) fn mount(mut self, deps: &Map<String, Dependency>) -> Result<Self> {
        for (alias, dep) in deps {
            if dep.git.is_empty() {
                return Err(invalid("missing dependency repository"));
            }
            if !self.view.mounts.contains_key(alias) {
                self.view.mount(alias, &dep.revision)?;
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
        Ok(Self { root, common, index, cache: Mutex::default() })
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
        let base = resolve(root, "HEAD")?;
        if base.is_none() {
            git(root, &["symbolic-ref", "--quiet", "HEAD"])?;
        }
        let listing = visible(root, exclude)?;
        // Previews have no keep-ref. Git may have collected any unreferenced
        // object since the previous call, even if the checkout never changed.
        let previous = cache.as_ref().filter(|old| verify_objects(root, &old.tree, false).is_ok());
        let mut blobs = Map::new();
        let mut changed = Vec::new();
        let mut untracked = 0u64;
        for (path, entry) in &listing {
            let Entry::Local { stamp, untracked: new } = entry else { unreachable!() };
            if *new {
                untracked =
                    untracked.checked_add(stamp.size).ok_or_else(|| invalid("untracked size overflow"))?;
            }
            if let Some((old, oid)) = previous.and_then(|c| c.blobs.get(path))
                && old == stamp
            {
                blobs.insert(path.clone(), (*stamp, oid.clone()));
            } else {
                changed.push((path.as_str(), *stamp));
            }
        }
        for chunk in changed.chunks(96) {
            hash_files(root, chunk, &mut blobs)?;
        }
        let tree = match previous {
            Some(old) if changed.is_empty() && old.blobs.len() == blobs.len() => old.tree.clone(),
            _ => filtered_tree(root, &blobs)?,
        };
        let dirty = match &base {
            None => true,
            Some(head) => tree != tree_id(root, head)? || staged(root, head)?,
        };
        // A second pass also detects changes in the set of paths, visibility,
        // index membership and file modes during the first pass.
        if visible(root, exclude)? != listing
            || resolve(root, "HEAD")? != base
            || index_stamp(index)? != before
        {
            return Err(invalid("checkout changed during snapshot"));
        }
        let files = blobs.iter().map(|(p, (_, oid))| (p.clone(), Entry::Pinned(oid.clone()))).collect();
        *cache = Some(CachedTree { tree: tree.clone(), blobs });
        Ok(GitVfs {
            view: WorkingTree::from_files(root.clone(), files),
            tree,
            base,
            dirty,
            untracked,
            overridden: false,
            assignment: Assignment::Run,
        })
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

fn staged(root: &Path, head: &GitRevision) -> Result<bool> {
    let out = output(command(root).args([
        "diff-index",
        "--cached",
        "--quiet",
        "--no-ext-diff",
        head.as_str(),
        "--",
    ]))?;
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
