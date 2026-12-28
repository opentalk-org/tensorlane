//! Stable directory blobs. Resolve every child relative to an open directory
//! and sort names before writing the immutable tree. Never follow links.
use super::{blob::open, ipc::Limited};
use std::{
    fs::{File, read_dir},
    io::{Read, Seek},
    os::fd::AsRawFd,
    path::Path,
};
use tar::{Builder, EntryType, Header};
use tl_core::{Result, invalid, runtime};

type Archive = Builder<Limited<File>>;

pub(super) fn encode(dir: File, scratch: &Path, limit: u64) -> Result<File> {
    if !dir.metadata().map_err(runtime)?.is_dir() {
        return Err(invalid("expected a blob directory"));
    }
    // Keep the spool outside the worker’s mutable directory. The regular
    // file path then streams large archives through the same part uploader.
    let out = tempfile::tempfile_in(scratch).map_err(runtime)?;
    let mut archive = Builder::new(Limited { out, remaining: limit.try_into().map_err(runtime)? });
    append(&mut archive, dir, Path::new("."), &mut 16_384)?;
    let mut out = archive.into_inner().map_err(runtime)?.out;
    out.rewind().map_err(runtime)?;
    Ok(out)
}

fn append(archive: &mut Archive, file: File, path: &Path, budget: &mut usize) -> Result<()> {
    let meta = file.metadata().map_err(runtime)?;
    let mut header = Header::new_gnu();
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(0);
    if meta.is_file() {
        header.set_mode(0o644);
        header.set_entry_type(EntryType::Regular);
        header.set_size(meta.len());
        let mut reader = file.take(meta.len());
        archive.append_data(&mut header, path, &mut reader).map_err(runtime)?;
        if reader.limit() != 0 {
            return Err(invalid("directory blob changed during upload"));
        }
        return Ok(());
    }
    if !meta.is_dir() || path.components().count() > 64 {
        return Err(invalid("unsupported directory blob entry"));
    }
    header.set_mode(0o755);
    header.set_entry_type(EntryType::Directory);
    header.set_size(0);
    archive.append_data(&mut header, path, std::io::empty()).map_err(runtime)?;
    let mut entries = Vec::new();
    for entry in read_dir(format!("/proc/self/fd/{}", file.as_raw_fd())).map_err(runtime)? {
        *budget = budget.checked_sub(1).ok_or_else(|| invalid("too many directory blob entries"))?;
        entries.push(entry.map_err(runtime)?.file_name());
    }
    entries.sort_unstable();
    for name in entries {
        let child = open(&file, Path::new(&name))?;
        append(archive, child, &path.join(name), budget)?;
    }
    Ok(())
}
