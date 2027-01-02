//! Read a Git tree without consulting a checkout or its ignore rules.
use crate::{
    GitVfs, WorkingTree,
    git::{bounded, command, git, input, utf8},
    tree::{Entry, included},
};
use std::{fs, path::Path};
use tl_core::{Map, Result, invalid, runtime};
use tl_run::GitRevision;

/// Most files of a tree, and bytes that describe them.
const MAX_ENTRIES: usize = 1 << 20;
const MAX_LISTING: u64 = 128 << 20;
/// Most bytes of one ignore file, and of all with those of mounts.
const MAX_RULES: u64 = 1 << 20;
const MAX_ALL_RULES: u64 = 64 << 20;

/// A file of a version, as its tree describes it.
pub struct TreeFile {
    pub path: String,
    pub size: u64,
    pub executable: bool,
}

impl GitVfs {
    /// The project's own files in the order of their names, without those that it mounts below `@`. One process of Git
    /// describes all of them.
    pub fn own_files(&self) -> Result<Vec<TreeFile>> {
        let listing = listing(&self.view.root, "-rlz", &self.tree)?;
        let mut files = Vec::new();
        for record in utf8(&listing)?.split_terminator('\0') {
            let (meta, path) = record.split_once('\t').ok_or_else(|| invalid("invalid Git tree"))?;
            if !self.view.files.contains_key(path) {
                continue;
            }
            let mut fields = meta.split_whitespace();
            let executable = fields.next() == Some("100755");
            let size = fields.nth(2).and_then(|size| size.parse().ok());
            let size = size.ok_or_else(|| invalid("missing Git blob size"))?;
            files.push(TreeFile { path: path.to_owned(), size, executable });
        }
        Ok(files)
    }

    /// The dependencies and projects of the same repository that it mounts.
    pub fn mount_names(&self) -> impl Iterator<Item = &String> {
        self.view.mounts.keys()
    }
}

/// What `git ls-tree` says about all files of a tree, which anybody can have made.
fn listing(root: &Path, how: &str, tree: &GitRevision) -> Result<Vec<u8>> {
    // Without --full-tree, Git lists a tree relative to the directory
    // the project occupies in the checkout, which an archived tree lacks.
    let found = bounded(command(root).args(["ls-tree", how, "--full-tree", tree.as_str()]), MAX_LISTING)?;
    let few = |found: &Vec<u8>| found.iter().filter(|byte| **byte == 0).count() <= MAX_ENTRIES;
    found.filter(few).ok_or_else(|| invalid("the Git tree has too many files"))
}

impl WorkingTree {
    pub(super) fn from_git(root: &Path, revision: &GitRevision) -> Result<Self> {
        crate::git::verify_objects(root, revision, false)?;
        let listing = listing(root, "-rz", revision)?;
        let mut view = Self::from_files(root.to_owned(), Map::new());
        for record in utf8(&listing)?.split_terminator('\0') {
            let (meta, path) = record.split_once('\t').ok_or_else(|| invalid("invalid Git tree"))?;
            // A snapshot keeps each same-repository mount under `@alias/`.
            let (files, path) = match path.strip_prefix('@').and_then(|rest| rest.split_once('/')) {
                Some((alias, rest)) => {
                    if !view.mounts.contains_key(alias) {
                        view.check_alias(alias)?;
                        view.mounts.insert(alias.to_owned(), Self::from_files(root.to_owned(), Map::new()));
                    }
                    (&mut view.mounts.get_mut(alias).unwrap().files, rest)
                }
                None => (&mut view.files, path),
            };
            if !included(path)? {
                continue;
            }
            let mut fields = meta.split_whitespace();
            if !matches!(fields.next(), Some("100644" | "100755")) || fields.next() != Some("blob") {
                return Err(invalid(format!("unsupported Git link in {path}")));
            }
            let oid = fields.next().ok_or_else(|| invalid("missing Git blob ID"))?;
            if files.insert(path.into(), Entry::Pinned(oid.into())).is_some() {
                return Err(invalid("duplicate path in Git tree"));
            }
        }
        let mut left = MAX_ALL_RULES;
        view.filter_ignored(&mut left)?;
        for mount in view.mounts.values_mut() {
            mount.blobs = view.blobs.clone();
            mount.filter_ignored(&mut left)?;
        }
        Ok(view)
    }

    /// Use Git's own pattern engine, including nested negations. Only ignore
    /// files are materialized. An unrelated local .git/info/exclude must not
    /// influence an archived revision (or another project's dependency).
    fn filter_ignored(&mut self, left: &mut u64) -> Result<()> {
        let rules = self.files.iter().filter(|(p, _)| *p == ".gitignore" || p.ends_with("/.gitignore"));
        let mut rules = rules.peekable();
        if rules.peek().is_none() {
            return Ok(());
        }
        let temp = tempfile::tempdir().map_err(runtime)?;
        let dir = temp.path();
        git(dir, &["init", "--quiet", "--template="])?;
        for (path, entry) in rules {
            let Entry::Pinned(oid) = entry else { return Err(invalid("expected an archived tree")) };
            let dest = dir.join(path);
            fs::create_dir_all(dest.parent().unwrap()).map_err(runtime)?;
            let mut dest = fs::File::create(dest).map_err(runtime)?;
            *left -=
                self.copy_blob(oid, MAX_RULES.min(*left), &mut dest).map_err(|error| error.context(path))?;
        }
        let mut paths = Vec::new();
        for path in self.files.keys() {
            paths.extend_from_slice(path.as_bytes());
            paths.push(0);
        }
        let out = input(
            command(dir).args([
                "-c",
                "core.excludesFile=/dev/null",
                "-c",
                "core.ignoreCase=false",
                "check-ignore",
                "--no-index",
                "--stdin",
                "-z",
            ]),
            &paths,
        )?;
        if !matches!(out.status.code(), Some(0 | 1)) {
            return Err(invalid("cannot evaluate archived ignore rules"));
        }
        for path in utf8(&out.stdout)?.split_terminator('\0') {
            self.files.remove(path);
        }
        Ok(())
    }
}
