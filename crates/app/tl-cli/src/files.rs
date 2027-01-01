//! Small files of this account: read with a bound, replaced whole.
use std::{
    env,
    ffi::OsString,
    fs,
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use rustix::fs::OFlags;
use serde::Serialize;
use tl_core::{Error, Result, invalid, runtime};

/// Most bytes of a file that an older version left.
const MAX_ADOPTED: u64 = 1 << 20;

/// A regular file of at most `limit` bytes.
pub(crate) fn read(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    // Opening a pipe that nobody writes would wait for ever.
    bounded(path, limit, OFlags::NONBLOCK)
}

/// The same for what must be the file itself, such as a credential. A link is refused.
pub(crate) fn read_private(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    bounded(path, limit, OFlags::NONBLOCK | OFlags::NOFOLLOW)
}

fn bounded(path: &Path, limit: u64, flags: OFlags) -> io::Result<Vec<u8>> {
    let file = fs::OpenOptions::new().read(true).custom_flags(flags.bits() as i32).open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "expected a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1)).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(io::Error::new(io::ErrorKind::FileTooLarge, format!("larger than {limit} bytes")));
    }
    Ok(bytes)
}

/// Where the files of this account are: `tensorlane` in `$XDG_CONFIG_HOME`, usually `~/.config`. Older versions had
/// them in `tl`, and always below the home.
struct Config {
    own: PathBuf,
    /// Nothing new goes there. The best one comes first.
    older: Vec<PathBuf>,
}

impl Config {
    fn here() -> Option<Self> {
        Self::of(env::var_os("XDG_CONFIG_HOME"), env::var_os("HOME"))
    }

    /// The specification ignores a relative directory, and an empty home is none.
    fn of(xdg: Option<OsString>, home: Option<OsString>) -> Option<Self> {
        let absolute = |path: OsString| Some(PathBuf::from(path)).filter(|path| path.is_absolute());
        let usual = home.and_then(absolute).map(|home| home.join(".config"));
        let xdg = xdg.and_then(absolute);
        let own = xdg.clone().or_else(|| usual.clone())?.join("tensorlane");
        Some(Self { own, older: xdg.into_iter().chain(usual).map(|dir| dir.join("tl")).collect() })
    }

    fn settings(&self) -> Option<PathBuf> {
        let mut files = std::iter::once(&self.own).chain(&self.older).map(|dir| dir.join("config.toml"));
        files.find(|file| file.symlink_metadata().is_ok())
    }

    fn folder_lock(&self) -> Result<fs::File> {
        fs::DirBuilder::new().mode(0o700).recursive(true).create(&self.own).map_err(runtime)?;
        check_private(&self.own)?;
        let dir = fs::File::open(&self.own).map_err(runtime)?;
        dir.lock().map_err(runtime)?;
        Ok(dir)
    }

    fn folder(&self, name: &str) -> Result<PathBuf> {
        let dir = self.own.join(name);
        if !dir.exists() {
            let _guard = self.folder_lock()?;
            if !dir.exists() {
                if let Some(older) = self.older.iter().map(|dir| dir.join(name)).find(|dir| dir.is_dir()) {
                    check_private(&older)?;
                    adopt(&older, &dir)?;
                } else {
                    fs::DirBuilder::new().mode(0o700).recursive(true).create(&dir).map_err(runtime)?;
                }
            }
        }
        check_private(&dir)?;
        Ok(dir)
    }

    /// Delete a file of the folder `name` here and where older versions had it, so that it never comes back. Says
    /// whether there was one.
    fn forget(&self, name: &str, file: &str) -> Result<bool> {
        let _guard = self.folder_lock()?;
        let own = self.own.join(name).join(file);
        let mut found = false;
        // The own one comes last: as long as something failed, it is still there to try again.
        for path in self.older.iter().map(|dir| dir.join(name).join(file)).chain([own]) {
            match fs::remove_file(path) {
                Ok(()) => found = true,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(runtime(error)),
            }
        }
        Ok(found)
    }
}

fn check_private(dir: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(dir).map_err(runtime)?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 || meta.uid() != rustix::process::geteuid().as_raw() {
        // Messages end at the first absolute path.
        let name = dir.iter().rev().take(2).collect::<Vec<_>>();
        let name = name.iter().rev().collect::<PathBuf>();
        let place = "in $XDG_CONFIG_HOME or ~/.config";
        return Err(Error::PermissionDenied(format!("other accounts can use {} {place}", name.display())));
    }
    Ok(())
}

/// Start the folder `own` with the private files of `older`, which stay for older versions. It gets its name once it
/// is complete.
fn adopt(older: &Path, own: &Path) -> Result<()> {
    let parent = own.parent().ok_or_else(|| invalid("a private folder needs a parent"))?;
    fs::DirBuilder::new().mode(0o700).recursive(true).create(parent).map_err(runtime)?;
    // Only this account may enter it.
    let only_ours = fs::Permissions::from_mode(0o700);
    let staged = tempfile::Builder::new().permissions(only_ours).tempdir_in(parent).map_err(runtime)?;
    for entry in fs::read_dir(older).map_err(runtime)? {
        let path = entry.map_err(runtime)?.path();
        let unfinished = path.extension().is_some_and(|kind| kind == "part");
        let Some(name) = path.file_name().filter(|_| !unfinished) else { continue };
        // What is no small regular file, or is gone by now, is none of ours.
        let Ok(bytes) = read_private(&path, MAX_ADOPTED) else { continue };
        let copy =
            fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(staged.path().join(name));
        copy.and_then(|mut copy| copy.write_all(&bytes)).map_err(runtime)?;
    }
    match fs::rename(staged.path(), own) {
        // Another process was faster.
        Err(_) if own.is_dir() => Ok(()),
        done => done.map_err(runtime),
    }
}

/// The `config.toml` of this account, if there is one.
pub(crate) fn user_settings() -> Option<PathBuf> {
    Config::here()?.settings()
}

fn config() -> Result<Config> {
    Config::here().ok_or_else(|| invalid("HOME is not set to an absolute path"))
}

/// The folder `name` in the configuration of this account, which nobody else may use.
pub(crate) fn private_folder(name: &str) -> Result<PathBuf> {
    config()?.folder(name)
}

/// Delete a file of such a folder, also where an older version left it. Says whether there was one.
pub(crate) fn forget(name: &str, file: &str) -> Result<bool> {
    config()?.forget(name, file)
}

/// Replace a small private file whole, so that nobody ever reads half of it.
pub(crate) fn save(path: &Path, value: &impl Serialize) -> Result<()> {
    let part = path.with_extension(format!("{}.part", uuid::Uuid::new_v4().simple()));
    let open = fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&part);
    let mut file = open.map_err(runtime)?;
    let written = serde_json::to_writer(&mut file, value).map_err(io::Error::from);
    let done = written.and_then(|()| file.sync_all()).and_then(|()| fs::rename(&part, path));
    if done.is_err() {
        // The first error is the one to report.
        let _ = fs::remove_file(&part);
    }
    done.map_err(runtime)
}

#[test]
fn a_private_file_is_regular_small_and_no_link() {
    let dir = tempfile::tempdir().unwrap();
    let (path, link) = (dir.path().join("a.json"), dir.path().join("b.json"));
    save(&path, &"secret").unwrap();
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert_eq!(read_private(&path, 8).unwrap(), b"\"secret\"");
    assert_eq!(read(&link, 8).unwrap(), b"\"secret\"");
    assert!(read_private(&link, 8).is_err() && read(&path, 7).is_err() && read(dir.path(), 8).is_err());
}

#[test]
fn a_failed_save_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.json");
    fs::create_dir(&path).unwrap();
    assert!(save(&path, &"secret").is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn xdg_comes_before_the_home_and_older_settings_still_count() {
    let dir = tempfile::tempdir().unwrap();
    let [xdg, home] = ["xdg", "home"].map(|name| dir.path().join(name));
    let config = Config::of(Some(xdg.clone().into()), Some(home.clone().into())).unwrap();
    assert_eq!(config.own, xdg.join("tensorlane"));
    for ignored in [None, Some("".into()), Some("relative".into())] {
        let usual = Config::of(ignored, Some(home.clone().into())).unwrap();
        assert_eq!(usual.own, home.join(".config/tensorlane"));
    }
    for home in [None, Some("".into()), Some("relative".into())] {
        assert!(Config::of(None, home).is_none());
    }

    assert_eq!(config.settings(), None);
    // From the oldest place to the one that comes first.
    for folder in [home.join(".config/tl"), xdg.join("tl"), xdg.join("tensorlane")] {
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("config.toml"), "").unwrap();
        assert_eq!(config.settings(), Some(folder.join("config.toml")));
    }
}

#[test]
fn logins_of_older_versions_are_read_and_new_ones_are_kept_apart() {
    let dir = tempfile::tempdir().unwrap();
    let config = Config::of(None, Some(dir.path().into())).unwrap();
    let older = dir.path().join(".config/tl/logins");
    fs::DirBuilder::new().mode(0o700).recursive(true).create(&older).unwrap();
    save(&older.join("one"), &"old").unwrap();
    std::os::unix::fs::symlink(older.join("one"), older.join("link")).unwrap();

    let own = config.folder("logins").unwrap();
    assert_eq!(own, dir.path().join(".config/tensorlane/logins"));
    assert_eq!(read_private(&own.join("one"), 8).unwrap(), b"\"old\"");
    assert_eq!(fs::metadata(own.join("one")).unwrap().mode() & 0o777, 0o600);
    save(&own.join("two"), &"new").unwrap();
    assert!(config.forget("logins", "one").unwrap());
    assert!(!config.forget("logins", "one").unwrap(), "there is none any more");
    // A login that was removed is gone everywhere, and nothing else is.
    assert_eq!(config.folder("logins").unwrap(), own);
    let names = |dir: &Path| fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name()).collect::<Vec<_>>();
    assert_eq!(names(&own), ["two"]);
    assert_eq!(names(&older), ["link"]);
    // Nor does it come back with another configuration directory.
    let moved = Config::of(Some(dir.path().join("xdg").into()), Some(dir.path().into())).unwrap();
    assert!(names(&moved.folder("logins").unwrap()).is_empty());
    assert_eq!(names(own.parent().unwrap()), ["logins"], "nothing is left beside it");

    let open = dir.path().join(".config/tl/ui");
    fs::create_dir(&open).unwrap();
    fs::set_permissions(&open, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(config.folder("ui").unwrap_err().to_string().contains("can use tl/ui"));
}
