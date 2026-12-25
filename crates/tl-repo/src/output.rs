//! Stage outputs on their destination filesystem. Hold the parent directory
//! open until the rename so a replaced symlink cannot redirect a pending write.
use crate::{
    WorkingTree,
    git::{command, input},
    tree::{Entry, Stamp},
};
use std::{
    fs::{self, File},
    io::Write,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;
use tl_core::{Map, Result, invalid, repo_path, runtime};
use tl_source::Vfs;

pub(super) fn anchored(dir: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()))
}

pub(super) fn parent(root: &Path, relative: &Path) -> Result<File> {
    let mut dir = File::open(root).map_err(runtime)?;
    let mut expected = root.to_path_buf();
    for component in relative.components() {
        let path = anchored(&dir).join(component);
        expected.push(component);
        if !path.try_exists().map_err(runtime)?
            && let Err(e) = fs::create_dir(&path)
            && e.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(runtime(e));
        }
        if !path.symlink_metadata().map_err(runtime)?.is_dir() {
            return Err(invalid("refusing linked or invalid output directory"));
        }
        dir = File::open(path).map_err(runtime)?;
        if anchored(&dir).canonicalize().map_err(runtime)? != expected {
            return Err(invalid("output directory changed"));
        }
    }
    Ok(dir)
}

impl WorkingTree {
    pub(super) fn replace_files(&self, changes: &Map<String, String>) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let mut paths = Vec::new();
        for path in changes.keys() {
            repo_path(path)?;
            if path.starts_with('@') || path == "tl.local.toml" {
                return Err(invalid("read-only target"));
            }
            paths.extend_from_slice(path.as_bytes());
            paths.push(0);
        }
        let check = input(command(&self.root).args(["check-ignore", "--no-index", "--stdin", "-z"]), &paths)?;
        if check.status.code() != Some(1) {
            return Err(invalid("ignored or invalid output path"));
        }
        let mut pending = Vec::new();
        for (path, text) in changes {
            let relative = Path::new(path);
            let original = match self.files.get(path) {
                Some(Entry::Local { stamp, .. }) => {
                    if self.read(path)? == text.as_bytes() {
                        continue;
                    }
                    Some(*stamp)
                }
                Some(Entry::Pinned(_)) => return Err(invalid("cannot write pinned source")),
                None => None,
            };
            let dir = parent(&self.root, relative.parent().unwrap())?;
            let parent = anchored(&dir);
            let dest = parent.join(relative.file_name().unwrap());
            let mut scratch = NamedTempFile::new_in(&parent).map_err(runtime)?;
            match dest.symlink_metadata() {
                Ok(meta) if meta.is_file() && Some(Stamp::from(&meta)) == original => {
                    scratch.as_file().set_permissions(meta.permissions()).map_err(runtime)?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && original.is_none() => (),
                _ => return Err(invalid(format!("hidden, changed or linked output {path}"))),
            }
            scratch.write_all(text.as_bytes()).map_err(runtime)?;
            scratch.as_file().sync_all().map_err(runtime)?;
            pending.push((scratch, dest, dir, original, path));
        }
        for (file, dest, dir, original, path) in pending {
            if anchored(&dir).canonicalize().map_err(runtime)? != self.root.join(path).parent().unwrap() {
                return Err(invalid("output directory changed"));
            }
            if let Some(stamp) = original {
                let meta = dest.symlink_metadata().map_err(runtime)?;
                if !meta.is_file() || Stamp::from(&meta) != stamp {
                    return Err(invalid(format!("output changed while staging {path}")));
                }
                file.persist(&dest).map_err(|e| runtime(e.error))?;
            } else {
                file.persist_noclobber(&dest).map_err(|e| runtime(e.error))?;
            }
            dir.sync_all().map_err(runtime)?;
        }
        Ok(())
    }
}
