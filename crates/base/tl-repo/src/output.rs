//! Stage outputs on their destination filesystem. Hold the parent directory
//! open until the rename so a replaced symlink cannot redirect a pending write.
use crate::{
    WorkingTree,
    git::{command, input},
    tree::{Entry, Stamp},
};
use std::{fs::File, path::Path};
use tl_core::{Map, Result, invalid, repo_path, runtime};
use tl_source::Vfs;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(any(test, not(target_os = "linux")))]
#[cfg_attr(target_os = "linux", expect(dead_code, reason = "Linux only tests it"))]
mod posix;
#[cfg(target_os = "linux")]
use linux as system;
#[cfg(not(target_os = "linux"))]
use posix as system;

use system::{Scratch, enter, inspect};
pub(super) use system::{anchored, create_repository, is_at, is_source, lend, open_source};

pub(super) fn parent(root: &Path, relative: &Path) -> Result<File> {
    let mut dir = File::open(root).map_err(runtime)?;
    let mut path = std::path::PathBuf::new();
    if !is_at(&dir, root, &path)? {
        return Err(invalid("output directory changed"));
    }
    for component in relative.components() {
        path.push(component);
        dir = enter(&dir, component.as_os_str())?;
        if !is_at(&dir, root, &path)? {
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
            let mut scratch = Scratch::new(&dir).map_err(runtime)?;
            match inspect(&dir, relative.file_name().unwrap()) {
                Ok(meta) if meta.is_file() && Some(Stamp::from(&meta)) == original => {
                    scratch.file().set_permissions(meta.permissions()).map_err(runtime)?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && original.is_none() => (),
                _ => return Err(invalid(format!("hidden, changed or linked output {path}"))),
            }
            scratch.write(text.as_bytes()).map_err(runtime)?;
            scratch.file().sync_all().map_err(runtime)?;
            pending.push((scratch, dir, original, relative));
        }
        for (file, dir, original, path) in pending {
            let name = path.file_name().unwrap();
            if !is_at(&dir, &self.root, path.parent().unwrap())? {
                return Err(invalid("output directory changed"));
            }
            if let Some(stamp) = original {
                let meta = inspect(&dir, name).map_err(runtime)?;
                if !meta.is_file() || Stamp::from(&meta) != stamp {
                    return Err(invalid(format!("output changed while staging {}", path.display())));
                }
                file.replace(&dir, name).map_err(runtime)?;
            } else {
                file.create(&dir, name).map_err(runtime)?;
            }
            dir.sync_all().map_err(runtime)?;
        }
        Ok(())
    }
}
