//! Ordered directory walk that visits only the directories a page can touch.
use std::io;

use rustix::fs::{Dir as Entries, FileType};
use tl_core::Result;

use super::root::{Dir, is_absent, kind, modified_ms, stat};
use super::{Disk, io_error};
use crate::ObjectEntry;
use crate::keys::{STAGING, is_name};

impl Disk {
    pub(super) fn list(&self, prefix: &str, after: &str, limit: usize) -> Result<Vec<ObjectEntry>> {
        let mut page = Vec::new();
        let dir = prefix.rfind('/').map_or("", |slash| &prefix[..=slash]);
        self.walk(dir, prefix, after, limit, &mut page)?;
        Ok(page)
    }

    /// Append matching objects below `dir` (empty or ending in `/`) until the page is full. Symbolic
    /// links and names that cannot be keys are foreign files and stay out of the listing.
    fn walk(
        &self,
        dir: &str,
        prefix: &str,
        after: &str,
        limit: usize,
        page: &mut Vec<ObjectEntry>,
    ) -> Result<()> {
        let handle = match self.root.dir(dir) {
            Ok(handle) => handle,
            Err(e) if is_absent(&e) => return Ok(()),
            Err(e) => return Err(io_error(dir, e)),
        };
        let mut found = Vec::new();
        for (name, kind) in names(&handle).map_err(|e| io_error(dir, e))? {
            if !is_name(&name) || (dir.is_empty() && name == STAGING) {
                continue;
            }
            // The slash makes a directory sort where its children do: `a-b` before `a/x` before `a0`.
            let slash = if kind == FileType::Directory { "/" } else { "" };
            let key = format!("{dir}{name}{slash}");
            let pending = key.as_str() > after || (!slash.is_empty() && after.starts_with(&key));
            if matches!(kind, FileType::Directory | FileType::RegularFile)
                && key.starts_with(prefix)
                && pending
            {
                found.push(key);
            }
        }
        found.sort_unstable();
        for key in found {
            if page.len() >= limit {
                break;
            }
            if key.ends_with('/') {
                self.walk(&key, prefix, after, limit, page)?;
                continue;
            }
            let meta = stat(&handle, &key[dir.len()..]).map_err(|e| io_error(&key, e))?;
            // Deleted or replaced by something else since the directory was read.
            let Some(meta) = meta.filter(|meta| kind(meta) == FileType::RegularFile) else { continue };
            page.push(ObjectEntry { key, len: meta.st_size as u64, modified_ms: modified_ms(&meta) });
        }
        Ok(())
    }
}

/// UTF-8 names in a directory. Some filesystems report the type only through `stat`.
pub(super) fn names(dir: &Dir) -> io::Result<Vec<(String, FileType)>> {
    let mut names = Vec::new();
    for entry in Entries::read_from(dir)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().to_str() else { continue };
        let kind = match entry.file_type() {
            FileType::Unknown => stat(dir, name)?.map_or(FileType::Unknown, |meta| kind(&meta)),
            known => known,
        };
        names.push((name.to_owned(), kind));
    }
    Ok(names)
}
