//! Read a Git tree without consulting a checkout or its ignore rules.
use crate::{
    WorkingTree,
    git::{command, git, input, utf8},
    tree::{Entry, included},
};
use std::{fs, path::Path};
use tl_core::{Map, Result, invalid, runtime};
use tl_run::GitRevision;
use tl_source::Vfs;

impl WorkingTree {
    pub(super) fn from_git(root: &Path, revision: &GitRevision) -> Result<Self> {
        crate::git::verify_objects(root, revision, false)?;
        let listing = git(root, &["ls-tree", "-rz", revision.as_str()])?;
        let mut files = Map::new();
        for record in utf8(&listing)?.split_terminator('\0') {
            let (meta, path) = record.split_once('\t').ok_or_else(|| invalid("invalid Git tree"))?;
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
        let mut view = Self::from_files(root.to_owned(), files);
        view.filter_ignored()?;
        Ok(view)
    }

    /// Use Git's own pattern engine, including nested negations. Only ignore
    /// files are materialized. An unrelated local .git/info/exclude must not
    /// influence an archived revision (or another project's dependency).
    fn filter_ignored(&mut self) -> Result<()> {
        let mut rules =
            self.files.keys().filter(|p| *p == ".gitignore" || p.ends_with("/.gitignore")).peekable();
        if rules.peek().is_none() {
            return Ok(());
        }
        let temp = tempfile::tempdir().map_err(runtime)?;
        let dir = temp.path();
        git(dir, &["init", "--quiet", "--template="])?;
        for path in rules {
            let dest = dir.join(path);
            fs::create_dir_all(dest.parent().unwrap()).map_err(runtime)?;
            fs::write(dest, self.read(path)?).map_err(runtime)?;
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
