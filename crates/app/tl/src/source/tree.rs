//! Files of one version in a directory, where the worker processes start.
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tl_core::{Digest, Result, runtime};
use tl_repo::GitVfs;
use tl_source::Vfs;

use crate::paths::{hit, private_dir, sweep};

/// Unused versions stay this long.
const KEEP: Duration = Duration::from_secs(14 * 24 * 3600);
/// No project has source files of this size. Data belongs into the store.
const MAX_FILE: u64 = 1 << 30;

/// One version on disk. Equal versions share a directory, also between processes.
pub struct Tree {
    pub dir: PathBuf,
    pub view: Arc<GitVfs>,
}

impl Tree {
    pub fn create(view: Arc<GitVfs>) -> Result<Self> {
        let paths = view.paths();
        let mut key = Digest::new("source-tree-v1");
        for path in &paths {
            key.add(path.as_bytes());
            match view.blob_id(path) {
                Some(id) => key.add(id.as_bytes()),
                None => key.add(&view.read(path)?),
            }
        }
        let parent = crate::paths::cache()?.join("sources");
        let dir = parent.join(key.finish());
        // Complete, because it gets its name last.
        if hit(&dir)? {
            return Ok(Self { dir, view });
        }
        private_dir(&parent)?;
        sweep(&parent, KEEP)?;
        let staged = tempfile::Builder::new().prefix(".new").tempdir_in(&parent).map_err(runtime)?;
        for path in &paths {
            write(&view, path, &staged.path().join(path))?;
        }
        let staged = staged.keep();
        if let Err(error) = fs::rename(&staged, &dir) {
            fs::remove_dir_all(&staged).map_err(runtime)?;
            if !dir.is_dir() {
                return Err(runtime(error));
            }
        }
        Ok(Self { dir, view })
    }
}

fn write(view: &GitVfs, path: &str, to: &Path) -> Result<()> {
    if let Some(dir) = to.parent() {
        fs::create_dir_all(dir).map_err(runtime)?;
    }
    if view.blob_id(path).is_some() {
        return view.copy_file(path, MAX_FILE, &mut File::create(to).map_err(runtime)?).map(drop);
    }
    fs::write(to, view.read(path)?).map_err(runtime)
}
