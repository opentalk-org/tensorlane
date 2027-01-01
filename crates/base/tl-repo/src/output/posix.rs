//! Without `/proc`, every name is resolved relative to its open directory and no link is followed, so that a
//! replaced directory cannot redirect anything.
use std::{
    ffi::{OsStr, OsString},
    fs::{File, Metadata, OpenOptions, Permissions},
    hash::{BuildHasher, RandomState},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};

use rustix::fs::{AtFlags, CWD, Mode, OFlags, RawMode, linkat, mkdirat, openat, renameat, unlinkat};
use rustix::io::Errno;
use tempfile::TempDir;
use tl_core::{Result, invalid, runtime};

use crate::git::git;

/// A blocking open of a pipe would wait for its writer.
const READ: OFlags = OFlags::RDONLY.union(OFlags::NOFOLLOW).union(OFlags::CLOEXEC).union(OFlags::NONBLOCK);

/// The path of the open `dir`. Git only takes paths, so callers check with `is_at` before and after they use it.
pub fn anchored(_dir: &File, path: &Path) -> PathBuf {
    path.to_owned()
}

/// Whether `dir` is still at `relative` below `root`, with no link on the way.
pub fn is_at(dir: &File, root: &Path, relative: &Path) -> Result<bool> {
    match open_source(root, relative) {
        Ok(named) => {
            Ok(identity(&named.metadata().map_err(runtime)?) == identity(&dir.metadata().map_err(runtime)?))
        }
        // Another file, a link or nothing at all took its place.
        Err(e) if matches!(Errno::from_io_error(&e), Some(Errno::NOENT | Errno::NOTDIR | Errno::LOOP)) => {
            Ok(false)
        }
        Err(e) => Err(runtime(e)),
    }
}

fn identity(meta: &Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

/// A name that nobody can guess and prepare. The system seeds every `RandomState`.
fn fresh_name() -> OsString {
    format!(".tl-{:016x}", RandomState::new().hash_one(0)).into()
}

/// Call `make` with fresh names until one is not taken.
fn with_fresh_name<T>(make: impl Fn(&OsStr) -> rustix::io::Result<T>) -> io::Result<(OsString, T)> {
    for _ in 0..16 {
        let name = fresh_name();
        match make(&name) {
            Ok(made) => return Ok((name, made)),
            Err(Errno::EXIST) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(Errno::EXIST.into())
}

/// Copy a freshly initialized directory tree from our private temp dir into `dest` using only open directory handles.
fn copy_tree(src: &Path, dest: &File) -> io::Result<()> {
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name();
        let meta = entry.file_type()?;
        if meta.is_dir() {
            let mode = Mode::from_raw_mode((entry.metadata()?.mode() & 0o777) as RawMode);
            mkdirat(dest, &name, mode)?;
            let child = File::from(openat(dest, &name, READ | OFlags::DIRECTORY, Mode::empty())?);
            copy_tree(&entry.path(), &child)?;
        } else if meta.is_file() {
            let mode = Mode::from_raw_mode((entry.metadata()?.mode() & 0o777) as RawMode);
            let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let mut out = File::from(openat(dest, &name, flags, mode)?);
            let mut input = File::open(entry.path())?;
            io::copy(&mut input, &mut out)?;
        }
    }
    Ok(())
}

/// Remove a staging tree relative to `parent`, ignoring errors on best-effort cleanup.
fn remove_tree(parent: &File, name: &OsStr) {
    if let Ok(dir) = openat(parent, name, READ | OFlags::DIRECTORY, Mode::empty())
        && let Ok(mut entries) = rustix::fs::Dir::read_from(&dir)
    {
        let dir = File::from(dir);
        while let Some(Ok(entry)) = entries.next() {
            let child = OsStr::new(std::str::from_utf8(entry.file_name().to_bytes()).unwrap_or(""));
            if child.is_empty() || child == "." || child == ".." {
                continue;
            }
            if unlinkat(&dir, child, AtFlags::empty()).is_err() {
                remove_tree(&dir, child);
            }
        }
    }
    let _ = unlinkat(parent, name, AtFlags::REMOVEDIR);
}

/// Create an empty repository in `dir` at `path`. Git runs in a private `0700` temp dir so path swaps cannot
/// redirect it, and `.git` is staged and renamed solely through open directory handles.
pub fn create_repository(dir: &File, path: &Path, args: &[&str]) -> Result<()> {
    let expected = identity(&dir.metadata().map_err(runtime)?);
    let same = || open_root(path).and_then(|d| d.metadata()).is_ok_and(|m| identity(&m) == expected);
    if !same() {
        return Err(invalid("project directory changed"));
    }
    let temp =
        tempfile::Builder::new().permissions(Permissions::from_mode(0o700)).tempdir().map_err(runtime)?;
    git(temp.path(), args)?;
    let (name, ()) = with_fresh_name(|name| mkdirat(dir, name, Mode::RWXU)).map_err(runtime)?;
    let staging = File::from(openat(dir, &name, READ | OFlags::DIRECTORY, Mode::empty()).map_err(runtime)?);
    let made = (|| -> Result<()> {
        mkdirat(&staging, ".git", Mode::from_raw_mode(0o755)).map_err(runtime)?;
        let git_dir = openat(&staging, ".git", READ | OFlags::DIRECTORY, Mode::empty()).map_err(runtime)?;
        copy_tree(&temp.path().join(".git"), &File::from(git_dir)).map_err(runtime)?;
        if !same() {
            return Err(invalid("project directory changed"));
        }
        renameat(&staging, ".git", dir, ".git").map_err(|_| invalid("project directory changed"))
    })();
    if made.is_err() {
        remove_tree(dir, &name);
        return made;
    }
    unlinkat(dir, &name, AtFlags::REMOVEDIR).map_err(runtime)
}

/// The directory `name` in `dir`, which is created if it is missing.
pub fn enter(dir: &File, name: &OsStr) -> Result<File> {
    let made = mkdirat(dir, name, Mode::from_raw_mode(0o777));
    match openat(dir, name, READ | OFlags::DIRECTORY, Mode::empty()) {
        Ok(dir) => Ok(dir.into()),
        Err(Errno::LOOP | Errno::NOTDIR) => Err(invalid("refusing linked or invalid output directory")),
        Err(Errno::NOENT) => Err(runtime(made.err().unwrap_or(Errno::NOENT))),
        Err(error) => Err(runtime(error)),
    }
}

/// Open `root`. Fails if it is a link or a link leads to it.
fn open_root(root: &Path) -> io::Result<File> {
    let dir = File::from(openat(CWD, root, READ | OFlags::DIRECTORY, Mode::empty())?);
    // Compare after the open: what was opened is then still what the path without links names.
    if root.canonicalize()? != root || identity(&dir.metadata()?) != identity(&root.symlink_metadata()?) {
        return Err(Errno::LOOP.into());
    }
    Ok(dir)
}

/// Open `relative` below `root`. Fails if a link is on the way, to the root or from there.
pub fn open_source(root: &Path, relative: &Path) -> io::Result<File> {
    let mut file = open_root(root)?;
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "expected a path below its root"));
        };
        file = openat(&file, name, READ, Mode::empty())?.into();
    }
    Ok(file)
}

/// `open_source` already refused every link, and names may be spelled differently on disk.
pub fn is_source(_file: &File, _full: &Path) -> bool {
    true
}

/// Copies of the open `files` in a directory that only this user can enter, as other processes have no path to an
/// open file here. The caller checks afterwards that no file changed meanwhile.
pub fn lend(files: &[File]) -> Result<(TempDir, Vec<PathBuf>)> {
    let private = Permissions::from_mode(0o700);
    let dir = tempfile::Builder::new().permissions(private).tempdir().map_err(runtime)?;
    let mut names = Vec::with_capacity(files.len());
    for (i, file) in files.iter().enumerate() {
        let name = dir.path().join(i.to_string());
        let mut data = file.take(file.metadata().map_err(runtime)?.len());
        let copy = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&name);
        io::copy(&mut data, &mut copy.map_err(runtime)?).map_err(runtime)?;
        names.push(name);
    }
    Ok((dir, names))
}

/// What `name` in `dir` is, without following it. Fails for a link.
pub fn inspect(dir: &File, name: &OsStr) -> io::Result<Metadata> {
    File::from(openat(dir, name, READ, Mode::empty())?).metadata()
}

/// A file staged inside a private `0700` subdirectory of `dir`. Dropping it removes both.
pub struct Scratch {
    file: File,
    dir: File,
    stage: File,
    name: OsString,
    /// Whether the staged file still exists inside `stage`. After a rename it does not.
    named: bool,
}

const STAGED: &str = "file";

impl Scratch {
    pub fn new(dir: &File) -> io::Result<Self> {
        let dir = dir.try_clone()?;
        let (name, ()) = with_fresh_name(|name| mkdirat(&dir, name, Mode::RWXU))?;
        let stage = File::from(openat(&dir, &name, READ | OFlags::DIRECTORY, Mode::empty())?);
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = match openat(&stage, STAGED, flags, Mode::RUSR | Mode::WUSR) {
            Ok(file) => File::from(file),
            Err(error) => {
                let _ = unlinkat(&dir, &name, AtFlags::REMOVEDIR);
                return Err(error.into());
            }
        };
        Ok(Self { file, dir, stage, name, named: true })
    }

    pub fn file(&self) -> &File {
        &self.file
    }

    pub fn write(&mut self, data: &[u8]) -> io::Result<()> {
        self.file.write_all(data)
    }

    fn verify(&self) -> io::Result<()> {
        let staged = inspect(&self.stage, OsStr::new(STAGED))?;
        if identity(&staged) != identity(&self.file.metadata()?) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "staged output changed"));
        }
        Ok(())
    }

    /// Take the place of `name` in `dir`, the directory of this file.
    pub fn replace(mut self, dir: &File, name: &OsStr) -> io::Result<()> {
        self.verify()?;
        renameat(&self.stage, STAGED, dir, name)?;
        self.named = false;
        Ok(())
    }

    /// Become `name` in `dir`, which must not exist yet. A rename would replace it, a link does not.
    pub fn create(self, dir: &File, name: &OsStr) -> io::Result<()> {
        self.verify()?;
        Ok(linkat(&self.stage, STAGED, dir, name, AtFlags::empty())?)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if self.named {
            // Nobody is left to hear of a failure.
            let _ = unlinkat(&self.stage, STAGED, AtFlags::empty());
        }
        let _ = unlinkat(&self.dir, &self.name, AtFlags::REMOVEDIR);
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn links_are_never_followed() {
        let temp = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
        let (root, outside) = (temp.path().join("root"), temp.path().join("outside"));
        fs::create_dir_all(root.join("real")).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("file"), "secret").unwrap();
        fs::write(root.join("real/file"), "source").unwrap();
        symlink(&outside, root.join("linked")).unwrap();
        symlink(outside.join("file"), root.join("real/link")).unwrap();

        let open = |path: &str| open_source(&root, Path::new(path));
        assert_eq!(io::read_to_string(open("real/file").unwrap()).unwrap(), "source");
        for path in ["linked/file", "real/link", "../outside/file", "/etc/passwd", "real/file/x"] {
            assert!(open(path).is_err(), "{path}");
        }
        let dir = File::open(&root).unwrap();
        assert!(enter(&dir, OsStr::new("linked")).is_err());
        assert!(enter(&dir, OsStr::new("real")).is_ok() && enter(&dir, OsStr::new("new")).is_ok());
        assert!(inspect(&open("real").unwrap(), OsStr::new("link")).is_err());
    }

    #[test]
    fn a_replaced_directory_is_noticed_and_gets_nothing() {
        let temp = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
        let (root, outside) = (temp.path().join("root"), temp.path().join("outside"));
        fs::create_dir_all(root.join("a/b")).unwrap();
        fs::create_dir_all(outside.join("b")).unwrap();
        let path = Path::new("a/b");
        let dir = open_source(&root, path).unwrap();
        assert!(is_at(&dir, &root, path).unwrap());
        let mut file = Scratch::new(&dir).unwrap();
        file.write(b"data").unwrap();

        fs::rename(root.join("a"), root.join("old")).unwrap();
        symlink(&outside, root.join("a")).unwrap();
        assert!(!is_at(&dir, &root, path).unwrap(), "a link");
        fs::remove_file(root.join("a")).unwrap();
        assert!(!is_at(&dir, &root, path).unwrap(), "nothing");
        fs::write(root.join("a"), "").unwrap();
        assert!(!is_at(&dir, &root, path).unwrap(), "a file");
        fs::remove_file(root.join("a")).unwrap();
        fs::create_dir_all(root.join("a/b")).unwrap();
        assert!(!is_at(&dir, &root, path).unwrap(), "another directory");

        fs::rename(&root, temp.path().join("moved")).unwrap();
        symlink(temp.path().join("moved"), &root).unwrap();
        let moved = temp.path().join("moved");
        let other = open_source(&moved, path).unwrap();
        assert!(
            is_at(&other, &moved, path).unwrap() && !is_at(&other, &root, path).unwrap(),
            "a linked root"
        );
        assert!(open_source(&root, path).is_err() && open_source(&root.join("a"), Path::new("b")).is_err());

        file.create(&dir, OsStr::new("file")).unwrap();
        assert_eq!(fs::read_to_string(root.join("old/b/file")).unwrap(), "data");
        assert_eq!(fs::read_dir(outside.join("b")).unwrap().count(), 0);
    }

    #[test]
    fn a_scratch_file_replaces_only_when_asked_and_leaves_nothing_behind() {
        let temp = tempfile::tempdir().unwrap();
        let (dir, name) = (File::open(temp.path()).unwrap(), OsStr::new("file"));
        let scratch = |data: &[u8]| {
            let mut file = Scratch::new(&dir).unwrap();
            file.write(data).unwrap();
            file
        };
        let (first, second, unused) = (scratch(b"1"), scratch(b"2"), scratch(b"3"));
        first.create(&dir, name).unwrap();
        assert_eq!(second.create(&dir, name).unwrap_err().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read_to_string(temp.path().join(name)).unwrap(), "1");
        scratch(b"4").replace(&dir, name).unwrap();
        assert_eq!(fs::read_to_string(temp.path().join(name)).unwrap(), "4");
        let (third, fourth) = (scratch(b"5"), scratch(b"6"));
        assert_ne!(third.name, fourth.name);
        assert_eq!(third.file.metadata().unwrap().mode() & 0o777, 0o600);
        drop((third, fourth, unused));
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    }

    #[test]
    fn lent_files_hold_what_is_open_and_not_what_a_path_leads_to() {
        let source = tempfile::tempdir().unwrap();
        let path = source.path().join("file");
        let mut files = Vec::new();
        for text in ["first", ""] {
            fs::write(&path, text).unwrap();
            files.push(File::open(&path).unwrap());
            fs::remove_file(&path).unwrap();
        }
        let (dir, names) = lend(&files).unwrap();
        let read = |name: &PathBuf| fs::read_to_string(name).unwrap();
        assert_eq!(names.iter().map(read).collect::<Vec<_>>(), ["first", ""]);
        // Whatever the umask is, nobody else may read sources that only their owner could.
        let mode = |path: &Path| path.metadata().unwrap().mode() & 0o777;
        assert_eq!((mode(dir.path()), mode(&names[0])), (0o700, 0o600));
        drop(dir);
        assert!(!names[0].exists());
    }

    #[test]
    fn a_replaced_directory_gets_no_repository() {
        let temp = tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap();
        let (path, moved) = (temp.path().join("project"), temp.path().join("moved"));
        let args = ["init", "--quiet", "--template="];
        fs::create_dir(&path).unwrap();
        let dir = File::open(&path).unwrap();
        fs::rename(&path, &moved).unwrap();
        for linked in [false, true] {
            let other = temp.path().join("other");
            match linked {
                false => fs::create_dir(&path).unwrap(),
                true => fs::rename(&path, &other).and_then(|()| symlink(&other, &path)).unwrap(),
            }
            assert!(create_repository(&dir, &path, &args).is_err());
            for dir in [&path, &moved] {
                assert_eq!(fs::read_dir(dir).unwrap().count(), 0, "{}", dir.display());
            }
        }
        create_repository(&dir, &moved, &args).unwrap();
        assert_eq!(fs::read_dir(&moved).unwrap().count(), 1);
        assert!(git(&moved, &["rev-parse", "--verify", "--quiet", "HEAD"]).is_err(), "no commit yet");
        assert_eq!(crate::project::top_level(&moved).unwrap(), moved);
    }
}
