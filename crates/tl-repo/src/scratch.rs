//! Stage a bounded copy of Git-visible source. A preview gets its own Git
//! objects, index, run refs and catalog. It never writes to the original Git DB.
use crate::{
    GitRepository, WorkingTree,
    git::git,
    preview::overrides,
    tree::{Entry, visible},
};
use std::{
    fs::{self, File},
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
};
use tl_core::{Error, Result, invalid, runtime};
use tl_source::Vfs;

pub struct Scratch(tempfile::TempDir);

impl Scratch {
    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl GitRepository {
    pub fn scratch(
        &self,
        store: &Path,
        mut prepare: impl FnMut(&str, Vec<u8>) -> Result<Vec<u8>>,
    ) -> Result<Scratch> {
        if !overrides(self.local_config()?)?.is_empty() {
            return Err(invalid("scratch requires pinned dependencies without local overrides"));
        }
        let tmp = tempfile::Builder::new().prefix("tl-preview-").tempdir().map_err(runtime)?;
        let dir = tmp.path().canonicalize().map_err(runtime)?;
        if dir.starts_with(&self.root) {
            return Err(invalid("choose a temporary directory outside the project"));
        }
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).map_err(runtime)?;
        let location = store.canonicalize().ok().filter(|p| p.join("catalog/catalog.sqlite").is_file());
        let exclude = location.as_ref().and_then(|p| p.strip_prefix(&self.root).ok());
        let tree = WorkingTree::from_files(self.root.clone(), visible(&self.root, exclude)?);
        if tree.files.len() > 8192 {
            return Err(invalid("scratch source exceeds 8192 files"));
        }
        let mut budget = 32_u64 << 20;
        for (path, entry) in &tree.files {
            let Entry::Local { stamp, .. } = entry else { unreachable!() };
            budget =
                budget.checked_sub(stamp.size).ok_or_else(|| invalid("scratch source exceeds 32 MiB"))?;
            if path.split('/').any(|p| p.eq_ignore_ascii_case(".git")) {
                return Err(invalid("unexpected Git metadata in project source"));
            }
        }
        git(&dir, &["init", "--quiet", "--template="])?;
        for (path, entry) in &tree.files {
            let Entry::Local { stamp, .. } = entry else { unreachable!() };
            let data = prepare(path, tree.read(path)?)?;
            let destination = dir.join(path);
            fs::create_dir_all(destination.parent().unwrap()).map_err(runtime)?;
            let mut file = File::create_new(destination).map_err(runtime)?;
            if stamp.executable {
                file.set_permissions(fs::Permissions::from_mode(0o700)).map_err(runtime)?;
            }
            file.write_all(&data).map_err(runtime)?;
        }
        if visible(&self.root, exclude)? != tree.files {
            return Err(Error::PlanStale);
        }
        // Use the ordinary byte-preserving snapshot code. Git add/checkout
        // would invoke configured clean/smudge filters and line conversion.
        let staged = Self::open(&dir)?.freeze(None)?;
        if staged.paths() != tree.paths() {
            return Err(invalid("scratch checkout would change source visibility"));
        }
        git(&dir, &["read-tree", staged.tree.as_str()])?;
        Ok(Scratch(tmp))
    }
}
