//! A directory blob: an uncompressed GNU tar whose bytes only depend on the names and contents of its files.
//! Every child is opened relative to its open directory, so nothing outside can get in, and links and special
//! files are refused.
use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rustix::fs::{Mode, OFlags};
use tl_core::{Result, invalid, runtime};
use tl_mesh::Bounded;

const BLOCK: usize = 512;
const MAX_ENTRIES: usize = 16_384;
const MAX_DEPTH: usize = 64;
/// Names that fill the field of a header are written in front of it.
const NAME: usize = 100;

const READ: OFlags = OFlags::RDONLY.union(OFlags::CLOEXEC).union(OFlags::NONBLOCK);

/// Open `path` below `dir`, without following any link.
#[cfg(target_os = "linux")]
pub(super) fn open_below(dir: &File, path: &Path) -> Result<File> {
    use rustix::fs::{ResolveFlags, openat2};
    let resolve = ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS;
    openat2(dir, path, READ, Mode::empty(), resolve).map(File::from).map_err(runtime)
}

/// The names in the open `dir`, in any order.
#[cfg(target_os = "linux")]
fn names(dir: &File) -> Result<impl Iterator<Item = Result<OsString>>> {
    use std::os::fd::AsRawFd;
    let entries = std::fs::read_dir(format!("/proc/self/fd/{}", dir.as_raw_fd())).map_err(runtime)?;
    Ok(entries.map(|entry| Ok(entry.map_err(runtime)?.file_name())))
}

#[cfg(not(target_os = "linux"))]
use portable::names;
#[cfg(not(target_os = "linux"))]
pub(super) use portable::open_below;

/// The same with what every Unix has.
#[cfg(any(test, not(target_os = "linux")))]
mod portable {
    use std::ffi::OsStr;
    use std::path::Component;

    use rustix::fs::{Dir, openat};

    use super::*;

    /// Enter one directory at a time, as the kernel cannot refuse links within a longer path.
    pub fn open_below(dir: &File, path: &Path) -> Result<File> {
        let flags = READ | OFlags::NOFOLLOW;
        // Also reopens `dir` itself for a path without names.
        let mut file = File::from(openat(dir, ".", flags, Mode::empty()).map_err(runtime)?);
        for part in path.components() {
            match part {
                Component::CurDir => {}
                Component::Normal(name) => {
                    file = openat(&file, name, flags, Mode::empty()).map_err(runtime)?.into();
                }
                _ => return Err(invalid("expected a path below its directory")),
            }
        }
        Ok(file)
    }

    pub fn names(dir: &File) -> Result<impl Iterator<Item = Result<OsString>>> {
        // Reads through a descriptor of its own, so the position of `dir` stays.
        let entries = Dir::read_from(dir).map_err(runtime)?;
        let name = |entry: rustix::io::Result<rustix::fs::DirEntry>| match entry {
            Ok(entry) => match entry.file_name().to_bytes() {
                b"." | b".." => None,
                name => Some(Ok(OsStr::from_bytes(name).to_owned())),
            },
            Err(error) => Some(Err(runtime(error))),
        };
        Ok(entries.filter_map(name))
    }
}

/// Pack `dir` into an unnamed file in `scratch`, which the worker cannot reach, of at most `limit` bytes.
pub(super) fn encode(dir: &File, scratch: &Path, limit: u64) -> Result<File> {
    let mut file = tempfile::tempfile_in(scratch).map_err(runtime)?;
    let mut out = Bounded::new(std::io::BufWriter::new(&mut file), limit);
    let mut left = MAX_ENTRIES;
    append(&mut out, dir, b".", 0, &mut left)?;
    out.write_all(&[0; 2 * BLOCK]).and_then(|()| out.flush()).map_err(runtime)?;
    drop(out);
    file.rewind().map_err(runtime)?;
    Ok(file)
}

fn append(out: &mut impl Write, file: &File, name: &[u8], depth: usize, left: &mut usize) -> Result<()> {
    let meta = file.metadata().map_err(runtime)?;
    if meta.is_file() {
        header(out, name, b'0', 0o644, meta.len())?;
        let copied = std::io::copy(&mut file.take(meta.len()), out).map_err(runtime)?;
        if copied != meta.len() {
            return Err(invalid("a directory blob changed during its upload"));
        }
        return pad(out, meta.len());
    }
    if !meta.is_dir() || depth >= MAX_DEPTH {
        return Err(invalid("a directory blob holds files and at most 64 levels of directories"));
    }
    header(out, name, b'5', 0o755, 0)?;
    let mut entries = Vec::new();
    for entry in names(file)? {
        *left = left.checked_sub(1).ok_or_else(|| invalid("a directory blob holds at most 16384 entries"))?;
        entries.push(entry?);
    }
    entries.sort_unstable();
    for entry in entries {
        let child = open_below(file, Path::new(&entry))?;
        append(out, &child, &[name, b"/", entry.as_bytes()].concat(), depth + 1, left)?;
    }
    Ok(())
}

fn pad(out: &mut impl Write, len: u64) -> Result<()> {
    let end = (len % BLOCK as u64) as usize;
    out.write_all(&[0; BLOCK][..(BLOCK - end) % BLOCK]).map_err(runtime)
}

fn header(out: &mut impl Write, name: &[u8], kind: u8, mode: u64, size: u64) -> Result<()> {
    if name.len() > NAME {
        // The extension of GNU: the real name is the content of an entry of its own.
        let len = name.len() as u64 + 1;
        record(out, b"././@LongLink", b'L', 0o644, len)?;
        out.write_all(name).and_then(|()| out.write_all(&[0])).map_err(runtime)?;
        pad(out, len)?;
    }
    record(out, &name[..name.len().min(NAME)], kind, mode, size)
}

fn record(out: &mut impl Write, name: &[u8], kind: u8, mode: u64, size: u64) -> Result<()> {
    let mut block = [0_u8; BLOCK];
    block[..name.len()].copy_from_slice(name);
    let mut octal = |start: usize, width: usize, value: u64| {
        let digits = format!("{value:0width$o}", width = width - 1);
        block[start..start + digits.len()].copy_from_slice(digits.as_bytes());
    };
    octal(100, 8, mode);
    octal(108, 8, 0);
    octal(116, 8, 0);
    // Twelve bytes hold eleven digits. Larger files are written in binary.
    if size < 1 << 33 {
        octal(124, 12, size);
    }
    octal(136, 12, 0);
    if size >= 1 << 33 {
        block[124] = 0x80;
        block[128..136].copy_from_slice(&size.to_be_bytes());
    }
    block[156] = kind;
    block[257..265].copy_from_slice(b"ustar  \0");
    // The checksum counts its own field as blanks.
    block[148..156].fill(b' ');
    let sum: u64 = block.iter().map(|byte| u64::from(*byte)).sum();
    block[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
    out.write_all(&block).map_err(runtime)
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    fn pack(dir: &Path) -> Result<Vec<u8>> {
        let mut file = encode(&File::open(dir).unwrap(), &std::env::temp_dir(), 1 << 20)?;
        let mut data = Vec::new();
        file.read_to_end(&mut data).unwrap();
        Ok(data)
    }

    #[test]
    fn other_tools_read_a_directory_and_its_bytes_are_stable() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let long = "n".repeat(120);
        std::fs::create_dir_all(source.join("b/empty")).unwrap();
        for (name, data) in [("a.txt", "one"), ("b/two.txt", &"2".repeat(600)), (&long, "three")] {
            std::fs::write(source.join(name), data).unwrap();
        }
        let first = pack(&source).unwrap();
        std::fs::remove_file(source.join("a.txt")).unwrap();
        std::fs::write(source.join("a.txt"), "one").unwrap();
        assert_eq!(pack(&source).unwrap(), first, "times and owners do not count");

        let (tar, target) = (dir.path().join("out.tar"), dir.path().join("target"));
        std::fs::write(&tar, first).unwrap();
        std::fs::create_dir(&target).unwrap();
        let status = Command::new("tar").arg("-xf").arg(&tar).arg("-C").arg(&target).status().unwrap();
        assert!(status.success());
        assert_eq!(std::fs::read_to_string(target.join("a.txt")).unwrap(), "one");
        assert_eq!(std::fs::read_to_string(target.join("b/two.txt")).unwrap(), "2".repeat(600));
        assert_eq!(std::fs::read_to_string(target.join(&long)).unwrap(), "three");
        assert!(target.join("b/empty").is_dir());
    }

    #[test]
    fn links_and_oversized_directories_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("large"), vec![0; 2 << 20]).unwrap();
        assert!(pack(dir.path()).is_err());
        std::fs::remove_file(dir.path().join("large")).unwrap();
        std::os::unix::fs::symlink("/etc/passwd", dir.path().join("link")).unwrap();
        assert!(pack(dir.path()).is_err());
    }

    #[test]
    fn the_portable_walk_stays_below_its_directory() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("a/b/file"), "data").unwrap();
        std::fs::write(temp.path().join("outside"), "secret").unwrap();
        std::os::unix::fs::symlink("b", root.join("a/link")).unwrap();
        std::os::unix::fs::symlink("b/file", root.join("a/last")).unwrap();
        let dir = File::open(&root).unwrap();
        for path in ["a/b/file", "./a/./b/file"] {
            let file = portable::open_below(&dir, Path::new(path)).unwrap();
            assert_eq!(std::io::read_to_string(file).unwrap(), "data");
        }
        for path in ["/etc/passwd", "../outside", "a/../../outside", "a/link/file", "a/last", "a/none"] {
            assert!(portable::open_below(&dir, Path::new(path)).is_err(), "{path}");
        }
        let inner = portable::open_below(&dir, Path::new("a")).unwrap();
        for _ in 0..2 {
            let mut names = portable::names(&inner).unwrap().collect::<Result<Vec<_>>>().unwrap();
            names.sort_unstable();
            assert_eq!(names, ["b", "last", "link"]);
        }
    }
}
