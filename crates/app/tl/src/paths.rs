//! Files of this user outside any project: caches that may be deleted at any time, and private keys.
use std::ffi::OsString;
use std::fs::{self, DirBuilder, File, OpenOptions, Permissions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use rustix::fs::OFlags;
use tl_core::{Error, Result, invalid, runtime};
use tl_server::Wiped;
use tokio::net::UnixListener;

/// Most bytes of a private file.
const MAX_PRIVATE: u64 = 1 << 20;

fn home() -> Result<PathBuf> {
    let home = std::env::var_os("HOME").and_then(absolute);
    home.ok_or_else(|| invalid("HOME is not set to an absolute path"))
}

fn absolute(path: OsString) -> Option<PathBuf> {
    Some(PathBuf::from(path)).filter(|path| path.is_absolute())
}

/// What an XDG variable names, or its usual place below the home. The specification ignores a relative one.
fn base(named: Option<OsString>, usual: &str) -> Result<PathBuf> {
    match named.and_then(absolute) {
        Some(named) => Ok(named),
        None => Ok(home()?.join(usual)),
    }
}

/// `$XDG_CACHE_HOME/tensorlane`, usually `~/.cache/tensorlane`.
pub fn cache() -> Result<PathBuf> {
    Ok(base(std::env::var_os("XDG_CACHE_HOME"), ".cache")?.join("tensorlane"))
}

fn config_home() -> Result<PathBuf> {
    base(std::env::var_os("XDG_CONFIG_HOME"), ".config")
}

/// `$XDG_CONFIG_HOME/tensorlane`, usually `~/.config/tensorlane`.
pub fn config() -> Result<PathBuf> {
    let own = config_home()?.join("tensorlane");
    Ok(match home() {
        Ok(home) => with_keys(own, home.join(".config/tensorlane")),
        Err(_) => own,
    })
}

/// Versions that ignored `XDG_CONFIG_HOME` kept the keys of stores in `before`. New ones would open no secret that
/// was sealed with those, so that place counts for as long as it alone has keys.
fn with_keys(own: PathBuf, before: PathBuf) -> PathBuf {
    if !own.join("keys").exists() && before.join("keys").exists() { before } else { own }
}

/// The `config.toml` of this user, if there is one. `tl-cli` reads its `store` and `branch` from the same file.
pub fn user_settings() -> Result<Option<PathBuf>> {
    let home = home().ok().map(|home| home.join(".config"));
    Ok(settings_in(&config_home()?, home.as_deref()))
}

/// Older versions read it from `tl`, and always below the home.
fn settings_in(config: &Path, usual: Option<&Path>) -> Option<PathBuf> {
    let places = [Some(config.join("tensorlane")), Some(config.join("tl")), usual.map(|dir| dir.join("tl"))];
    let mut files = places.into_iter().flatten().map(|dir| dir.join("config.toml"));
    files.find(|file| file.symlink_metadata().is_ok())
}

/// An error with the file that it is about.
fn at(path: &Path) -> impl Fn(std::io::Error) -> Error {
    move |error| runtime(format!("{error}: {}", path.display()))
}

fn ours(meta: &fs::Metadata) -> bool {
    meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0
}

/// Whether there is a directory that only this user may enter. Fails if there is another one, or a link to one.
pub fn has_private_dir(dir: &Path) -> Result<bool> {
    let meta = match fs::symlink_metadata(dir) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(at(dir)(error)),
    };
    if meta.is_dir() && ours(&meta) {
        return Ok(true);
    }
    let place = dir.display();
    Err(invalid(format!("this has to be a directory of this user alone, with mode 0700: {place}")))
}

/// Create a directory that only this user may enter. Fails if there is another one, or a link to one.
pub fn private_dir(dir: &Path) -> Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(dir).map_err(at(dir))?;
    if has_private_dir(dir)? {
        Ok(())
    } else {
        Err(runtime(format!("a directory disappeared: {}", dir.display())))
    }
}

/// What only an account of its own may open. A link, or a pipe that would block, is no such file.
fn private_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.mode(0o600).custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits().cast_signed());
    options
}

/// The contents of a small file that nobody else may read, or `None` if there is no such file.
pub fn read_private(path: &Path) -> Result<Option<Wiped<Vec<u8>>>> {
    let file = match private_options().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(at(path)(error)),
    };
    read_opened(file, path).map(Some)
}

/// The contents of a file that was opened as `path` if it is such a file.
pub fn read_opened(file: File, path: &Path) -> Result<Wiped<Vec<u8>>> {
    let meta = file.metadata().map_err(at(path))?;
    let place = path.display();
    if !meta.is_file() || !ours(&meta) {
        return Err(invalid(format!("this has to be a file of this user alone, with mode 0600: {place}")));
    }
    // With all the room from the start, so that growing leaves no copy behind.
    let room = usize::try_from(meta.len().min(MAX_PRIVATE)).map_err(runtime)? + 1;
    let mut bytes = Vec::with_capacity(room);
    file.take(MAX_PRIVATE + 1).read_to_end(&mut bytes).map_err(at(path))?;
    let bytes = Wiped::from(bytes);
    if bytes.len() as u64 > MAX_PRIVATE {
        return Err(invalid(format!("a private file has at most {MAX_PRIVATE} bytes: {place}")));
    }
    Ok(bytes)
}

/// Write a private file next to `path`, complete and on the disk before it gets its name.
fn staged(path: &Path, bytes: &[u8]) -> Result<(tempfile::NamedTempFile, File)> {
    let dir = path.parent().ok_or_else(|| invalid("a private file needs a directory"))?;
    private_dir(dir)?;
    let mut staged = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o600))
        .tempfile_in(dir)
        .map_err(at(dir))?;
    staged.write_all(bytes).and_then(|()| staged.as_file().sync_all()).map_err(at(path))?;
    Ok((staged, File::open(dir).map_err(at(dir))?))
}

/// The contents of a private file that `make` fills if it does not exist. All processes get the same.
pub fn private_file(path: &Path, make: impl FnOnce() -> Result<Wiped<Vec<u8>>>) -> Result<Wiped<Vec<u8>>> {
    if let Some(found) = read_private(path)? {
        return Ok(found);
    }
    let bytes = make()?;
    let (staged, dir) = staged(path, &bytes)?;
    match staged.persist_noclobber(path) {
        // Something may be sealed with it from now on, so its name has to survive a crash as well.
        Ok(_) => dir.sync_all().map(|()| bytes).map_err(at(path)),
        Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
            read_private(path)?.ok_or_else(|| runtime(format!("a file disappeared: {}", path.display())))
        }
        Err(error) => Err(at(path)(error.error)),
    }
}

/// Replace a private file.
pub fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let (staged, dir) = staged(path, bytes)?;
    staged.persist(path).map_err(|error| at(path)(error.error))?;
    dir.sync_all().map_err(at(path))
}

/// An empty private file for the output of another process.
pub fn private_log(path: &Path) -> Result<File> {
    let file = private_options().write(true).create(true).truncate(true).open(path).map_err(at(path))?;
    file.set_permissions(Permissions::from_mode(0o600)).map_err(at(path))?;
    Ok(file)
}

/// Listen on a socket in a private directory. Whoever calls this knows that nobody listens there any more.
pub fn private_socket(path: &Path) -> Result<UnixListener> {
    let _none = fs::remove_file(path);
    let listener = tl_server::with_address(path, |address| UnixListener::bind(address))
        .map_err(|error| runtime(format!("cannot listen on {}: {error}", path.display())))?;
    fs::set_permissions(path, Permissions::from_mode(0o600)).map_err(at(path))?;
    Ok(listener)
}

/// Open a lock file. The lock ends with the returned file, also if this process dies.
pub fn lock_file(path: &Path) -> Result<File> {
    if let Some(dir) = path.parent() {
        private_dir(dir)?;
    }
    private_options().read(true).write(true).create(true).truncate(false).open(path).map_err(at(path))
}

/// A directory of this process alone. Those of dead processes disappear with the next one that starts.
pub struct Scratch {
    dir: PathBuf,
    _lock: File,
}

impl Scratch {
    pub fn new() -> Result<Self> {
        let parent = cache()?.join("scratch");
        private_dir(&parent)?;
        sweep_scratch(&parent)?;
        let name = uuid::Uuid::now_v7().simple().to_string();
        let lock = lock_file(&parent.join(format!("{name}.lock")))?;
        lock.lock().map_err(runtime)?;
        let dir = parent.join(name);
        private_dir(&dir)?;
        Ok(Self { dir, _lock: lock })
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // The next process sweeps what cannot be deleted now.
        let _ = fs::remove_dir_all(&self.dir);
        let _ = fs::remove_file(self.dir.with_extension("lock"));
    }
}

fn is_lock(path: &Path) -> bool {
    path.extension().is_some_and(|kind| kind == "lock")
}

fn sweep_scratch(parent: &Path) -> Result<()> {
    for entry in fs::read_dir(parent).map_err(at(parent))? {
        let path = entry.map_err(runtime)?.path();
        if !is_lock(&path) {
            continue;
        }
        // Another process may sweep the same one.
        let Ok(lock) = File::open(&path) else { continue };
        let old = lock.metadata().and_then(|meta| meta.modified()).ok();
        let old = old.and_then(|time| time.elapsed().ok()).is_some_and(|age| age.as_secs() > 60);
        // A new one may exist for a moment before its owner locks it. No name comes twice, so nobody else waits
        // for this lock.
        if old && lock.try_lock().is_ok() {
            let _ = fs::remove_dir_all(path.with_extension(""));
            let _ = fs::remove_file(&path);
        }
    }
    Ok(())
}

/// Whether a cache has this entry, which counts as a use of it.
pub fn hit(path: &Path) -> Result<bool> {
    match File::open(path).and_then(|file| file.set_modified(SystemTime::now())) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(at(path)(error)),
    }
}

/// Delete entries of a cache that nobody used for `keep`. Locks stay: a process that waits for one would hold a
/// file without a name, and the next one would lock another.
pub fn sweep(parent: &Path, keep: Duration) -> Result<()> {
    for entry in fs::read_dir(parent).map_err(at(parent))?.flatten() {
        let Ok(meta) = entry.metadata() else { continue };
        let age = meta.modified().ok().and_then(|time| time.elapsed().ok());
        if is_lock(&entry.path()) || age.is_none_or(|age| age <= keep) {
            continue;
        }
        // Another process may sweep the same one.
        let _ = if meta.is_dir() { fs::remove_dir_all(entry.path()) } else { fs::remove_file(entry.path()) };
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mode(path: &Path, mode: u32) {
        fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn xdg_directories_come_before_those_of_the_home() {
        assert_eq!(base(Some("/xdg".into()), ".config").unwrap(), Path::new("/xdg"));
        for ignored in [None, Some(OsString::new()), Some("relative".into())] {
            assert_eq!(base(ignored, ".config").unwrap(), home().unwrap().join(".config"));
        }
    }

    #[test]
    fn settings_and_keys_of_older_versions_still_count() {
        let dir = tempfile::tempdir().unwrap();
        let [xdg, usual] = ["xdg", "home"].map(|name| dir.path().join(name));
        let found = || settings_in(&xdg, Some(&usual));
        assert_eq!(found(), None);
        // From the oldest place to the one that comes first.
        for folder in [usual.join("tl"), xdg.join("tl"), xdg.join("tensorlane")] {
            fs::create_dir_all(&folder).unwrap();
            fs::write(folder.join("config.toml"), "").unwrap();
            assert_eq!(found(), Some(folder.join("config.toml")));
        }

        let [own, before] = [&xdg, &usual].map(|dir| dir.join("tensorlane"));
        assert_eq!(with_keys(own.clone(), before.clone()), own);
        fs::create_dir_all(before.join("keys")).unwrap();
        assert_eq!(with_keys(own.clone(), before.clone()), before, "its secrets need these keys");
        fs::create_dir_all(own.join("keys")).unwrap();
        assert_eq!(with_keys(own.clone(), before), own);
    }

    #[test]
    fn private_files_keep_their_first_contents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keys/one");
        assert_eq!(**private_file(&path, || Ok(vec![1].into())).unwrap(), [1]);
        assert_eq!(**private_file(&path, || Ok(vec![2].into())).unwrap(), [1]);
        write_private(&path, &[3]).unwrap();
        assert_eq!(**read_private(&path).unwrap().unwrap(), [3]);
        assert!(read_private(&dir.path().join("none")).unwrap().is_none());
    }

    #[test]
    fn a_file_that_others_control_is_not_private() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("own/key");
        write_private(&path, &[7; 32]).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(read_private(&link).is_err(), "a link");
        mode(&path, 0o640);
        assert!(read_private(&path).is_err(), "the group may read it");
        let pipe = dir.path().join("pipe");
        let made = std::process::Command::new("mkfifo").args(["-m", "600"]).arg(&pipe).status().unwrap();
        assert!(made.success());
        assert!(read_private(&pipe).is_err(), "a pipe must not block either");
        let large = dir.path().join("own/large");
        write_private(&large, &vec![0; MAX_PRIVATE as usize]).unwrap();
        assert_eq!(read_private(&large).unwrap().unwrap().len() as u64, MAX_PRIVATE);
        write_private(&large, &vec![0; MAX_PRIVATE as usize + 1]).unwrap();
        assert!(read_private(&large).is_err(), "nothing is cut off");
    }

    #[test]
    fn a_directory_that_others_may_enter_is_not_private() {
        let dir = tempfile::tempdir().unwrap();
        let (own, link) = (dir.path().join("own"), dir.path().join("link"));
        private_dir(&own).unwrap();
        private_dir(&own).unwrap();
        std::os::unix::fs::symlink(&own, &link).unwrap();
        assert!(private_dir(&link).is_err());
        mode(&own, 0o755);
        assert!(private_dir(&own).is_err());
    }

    #[tokio::test]
    async fn sockets_and_logs_are_for_this_user_only() {
        let dir = tempfile::tempdir().unwrap();
        let (socket, log) = (dir.path().join("sock"), dir.path().join("log"));
        fs::write(&log, "old").unwrap();
        mode(&log, 0o644);
        let _listener = private_socket(&socket).unwrap();
        let _again = private_socket(&socket).unwrap();
        private_log(&log).unwrap();
        for path in [&socket, &log] {
            assert_eq!(fs::metadata(path).unwrap().mode() & 0o777, 0o600);
        }
        assert_eq!(fs::read(&log).unwrap(), b"");
    }

    #[test]
    fn a_sweep_leaves_locks_and_what_is_in_use() {
        let dir = tempfile::tempdir().unwrap();
        let old = SystemTime::now() - Duration::from_secs(100);
        for name in ["old", "used", "old.lock"] {
            File::create(dir.path().join(name)).unwrap().set_modified(old).unwrap();
        }
        assert!(hit(&dir.path().join("used")).unwrap());
        assert!(!hit(&dir.path().join("none")).unwrap());
        sweep(dir.path(), Duration::from_secs(50)).unwrap();
        let mut left: Vec<_> =
            fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap().file_name()).collect();
        left.sort();
        assert_eq!(left, ["old.lock", "used"]);
    }
}
