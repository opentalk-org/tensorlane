//! The interpreter that has the SDK. Installations bring one along. A binary without one makes its own, once for
//! each version.
use std::env::{split_paths, var_os};
use std::ffi::OsString;
use std::fs::{self, Permissions};
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use rustix::fs::{Access, access};
use tl_core::{Map, Result, invalid, runtime};

use super::probe::{complete, probe, trusted_dir, trusted_environment};
use super::{KEEP, isolated};
use crate::paths::{cache, hit, lock_file, private_dir, sweep};

const VERSION: &str = env!("CARGO_PKG_VERSION");
/// For each call of uv, which may download an interpreter and packages.
const INSTALL: Duration = Duration::from_secs(600);
const HELP: &str = "set TL_WORKER_PYTHON to a Python with the package tensorlane[worker], or run `uv sync --project \
                    sdks/python --extra worker` in a checkout of Tensorlane";

/// What decides which interpreter it is.
struct Search {
    /// `TL_WORKER_PYTHON`, which nothing else replaces.
    named: Option<PathBuf>,
    exe: PathBuf,
    /// The active virtual environment.
    active: Option<PathBuf>,
    /// Directory of the environments that `tl` makes.
    managed: PathBuf,
    offline: bool,
    uv: Option<PathBuf>,
}

/// What names an interpreter: the executable of `tl`, `TL_WORKER_PYTHON` and the active environment.
type Names = (PathBuf, Option<PathBuf>, Option<PathBuf>);

/// Interpreters that worked, since a probe imports for a while.
static FOUND: Mutex<Map<Names, PathBuf>> = Mutex::new(Map::new());

/// The interpreter that has the SDK.
pub fn base() -> Result<PathBuf> {
    let search = Search::here()?;
    let names = (search.exe.clone(), search.named.clone(), search.active.clone());
    // Nobody waits here for a process of somebody else.
    let found = || FOUND.lock().unwrap_or_else(PoisonError::into_inner);
    let known = found().get(&names).cloned();
    // Somebody may have deleted or loosened its environment since.
    if let Some(known) = known.filter(|python| search.still_trusted(python)) {
        return Ok(known);
    }
    let python = search.find()?;
    found().insert(names, python.clone());
    Ok(python)
}

impl Search {
    /// Revalidate cached managed and checkout environments before reusing them.
    fn still_trusted(&self, python: &Path) -> bool {
        if self.named.is_some() {
            return true;
        }
        if !python.is_file() {
            return false;
        }
        let managed = self.managed.join(VERSION);
        if python.starts_with(&managed) {
            return trusted_dir(&self.managed) && trusted_environment(&managed);
        }
        if let Some(env) = python.parent().and_then(Path::parent)
            && env.ends_with("sdks/python/.venv")
        {
            return trusted_environment(env);
        }
        true
    }
    fn here() -> Result<Self> {
        let set = |name: &str| var_os(name).filter(|value| !value.is_empty());
        let on = |name: &str| set(name).is_some_and(|value| value != "0" && value != "false");
        let runs = |uv: &PathBuf| uv.is_file() && access(uv, Access::EXEC_OK).is_ok();
        let uv = |path: OsString| split_paths(&path).map(|dir| dir.join("uv")).find(runs);
        Ok(Self {
            named: set("TL_WORKER_PYTHON").map(PathBuf::from),
            exe: std::env::current_exe().map_err(runtime)?,
            active: set("VIRTUAL_ENV").map(PathBuf::from),
            managed: cache()?.join("worker"),
            offline: on("TL_OFFLINE") || on("UV_OFFLINE"),
            uv: set("PATH").and_then(uv),
        })
    }

    /// Interpreters that somebody else made and that exist, the best one first.
    fn candidates(&self) -> Vec<PathBuf> {
        let beside = ["python3", "python"].map(|name| self.exe.with_file_name(name));
        let active = self.active.as_ref().map(|env| env.join("bin/python"));
        let found = beside.into_iter().chain(active).filter(|python| python.is_file());
        found.chain(self.checkout()).collect()
    }

    /// The interpreter of the checkout that Cargo built `tl` in. Anybody could have put one above another place.
    fn checkout(&self) -> Option<PathBuf> {
        let target = self.exe.ancestors().skip(1).find(|dir| dir.ends_with("target"))?;
        let mut environments = target.ancestors().skip(1).map(|dir| dir.join("sdks/python/.venv"));
        environments.find(|env| trusted_environment(env)).map(|env| env.join("bin/python"))
    }

    fn find(&self) -> Result<PathBuf> {
        if let Some(named) = &self.named {
            let wrong =
                |why| invalid(format!("TL_WORKER_PYTHON cannot run a worker: {why}: {}", named.display()));
            return probe(named).map(|()| named.clone()).map_err(wrong);
        }
        let mut failed = Vec::new();
        for python in self.candidates() {
            match probe(&python) {
                Ok(()) => return Ok(python),
                Err(why) => failed.push(format!("{why}: {}", python.display())),
            }
        }
        self.own().map_err(|why| {
            // Messages end at the first path, so what helps comes before those.
            let tried = std::iter::once(why.to_string()).chain(failed).collect::<Vec<_>>().join("; ");
            invalid(format!("no Python for operations was found, {HELP}: {tried}"))
        })
    }

    /// The environment that `tl` made for this version, made now if it is missing.
    fn own(&self) -> Result<PathBuf> {
        let target = self.managed.join(VERSION);
        let python = target.join("bin/python");
        // Nothing in there runs before it is clear that only this account could have put it there.
        let trusted = || trusted_dir(&self.managed) && trusted_environment(&target);
        let works = || Ok::<_, tl_core::Error>(trusted() && hit(&target)? && probe(&python).is_ok());
        if works()? {
            return Ok(python);
        }
        if self.offline {
            return Err(invalid("TL_OFFLINE or UV_OFFLINE keeps tl from installing one"));
        }
        let uv = self.uv.as_ref().ok_or_else(|| invalid("there is no uv on the PATH to install one"))?;
        private_dir(&self.managed)?;
        let guard = lock_file(&self.managed.join(format!("{VERSION}.lock")))?;
        guard.lock().map_err(runtime)?;
        if works()? {
            return Ok(python);
        }
        eprintln!("Preparing Tensorlane Python worker (one-time)...");
        sweep(&self.managed, KEEP)?;
        // It disappears with everything in it unless all went well.
        let scratch = tempfile::tempdir_in(&self.managed).map_err(runtime)?;
        let made = install(uv, scratch.path())?;
        // One that does not work would be in the way.
        match fs::remove_dir_all(&target) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(runtime(error)),
            _ => {}
        }
        fs::rename(made, &target).map_err(runtime)?;
        Ok(python)
    }
}

/// Make an environment with the SDK of this version in `dir`, where no settings of a project change what uv does.
fn install(uv: &Path, dir: &Path) -> Result<PathBuf> {
    let env = dir.join("env");
    let python = env.join("bin/python");
    // Scripts have to work after the rename.
    let make = |version: &[&str]| {
        let mut command = isolated(uv);
        let command = command.current_dir(dir).args(["venv", "--quiet", "--relocatable"]);
        complete(command.args(version).arg(&env), INSTALL)
    };
    let made = make(&["--python", "3.12"]).or_else(|_| {
        // What the first attempt left would be in the way.
        let _ = fs::remove_dir_all(&env);
        make(&[])
    });
    made.map_err(|why| runtime(format!("uv cannot make an environment: {why}")))?;
    let package = format!("tensorlane[worker]=={VERSION}");
    let mut command = isolated(uv);
    command.current_dir(dir).args(["pip", "install", "--quiet", "--python"]).arg(&python).arg(&package);
    complete(&mut command, INSTALL).map_err(|why| runtime(format!("uv cannot install {package}: {why}")))?;
    // The usual permissions of some accounts let their group write.
    for dir in [&env, &env.join("bin")] {
        fs::set_permissions(dir, Permissions::from_mode(0o700)).map_err(runtime)?;
    }
    if !trusted_environment(&env) {
        return Err(runtime("other accounts can change the interpreter that uv chose"));
    }
    probe(&python).map_err(|why| runtime(format!("{package} does not work: {why}")))?;
    Ok(env)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;
    use std::process::Command;

    use super::*;

    /// Write a program from another process: one that this process has open for writing cannot start yet, and a test
    /// that forks at the same time keeps it open.
    fn program(path: &Path, script: &str) -> PathBuf {
        let write = "umask 022; mkdir -p \"$(dirname \"$1\")\"; printf '#!/bin/sh\n%s\n' \"$2\" > \"$1\" && chmod 755 \"$1\"";
        let done = Command::new("sh").args(["-c", write, "sh"]).arg(path).arg(script).status().unwrap();
        assert!(done.success());
        path.to_owned()
    }

    /// An installation in `dir` without any interpreter.
    fn search(dir: &Path) -> Search {
        Search {
            named: None,
            exe: dir.join("checkout/target/bin/tl"),
            active: Some(dir.join("active")),
            managed: dir.join("managed"),
            offline: true,
            uv: None,
        }
    }

    #[test]
    fn the_best_interpreter_that_works_is_used() {
        let dir = tempfile::tempdir().unwrap();
        let search = search(dir.path());
        assert!(search.candidates().is_empty());
        let mut best = Vec::new();
        for name in [
            "checkout/sdks/python/.venv/bin/python",
            "active/bin/python",
            "checkout/target/bin/python",
            "checkout/target/bin/python3",
        ] {
            let python = dir.path().join(name);
            // One without the SDK is no reason to stop.
            program(&python, "echo no SDK >&2; exit 1");
            assert_eq!(search.find().ok().as_ref(), best.first());
            best.insert(0, program(&python, "exit 0"));
            assert_eq!(search.candidates(), best);
            assert_eq!(search.find().unwrap(), python);
        }
    }

    #[test]
    fn a_checkout_counts_only_for_what_was_built_in_it() {
        let dir = tempfile::tempdir().unwrap();
        let python = program(&dir.path().join("checkout/sdks/python/.venv/bin/python"), "exit 0");
        let built = search(dir.path());
        assert_eq!(built.candidates(), std::slice::from_ref(&python));
        let installed = Search { exe: dir.path().join("checkout/bin/tl"), ..search(dir.path()) };
        assert!(installed.candidates().is_empty());
        fs::set_permissions(python.parent().unwrap(), Permissions::from_mode(0o777)).unwrap();
        assert!(built.candidates().is_empty(), "others can replace it");
    }

    #[test]
    fn a_kept_environment_that_others_can_change_never_runs() {
        let dir = tempfile::tempdir().unwrap();
        let (offline, ran) = (search(dir.path()), dir.path().join("ran"));
        let env = offline.managed.join(VERSION);
        program(&env.join("bin/python"), &format!("touch '{}'", ran.display()));
        let bin = env.join("bin");
        for path in [&offline.managed, &env, &bin] {
            fs::set_permissions(path, Permissions::from_mode(0o777)).unwrap();
            assert!(offline.find().is_err() && !ran.exists(), "{}", path.display());
            fs::set_permissions(path, Permissions::from_mode(0o755)).unwrap();
        }
        let away = dir.path().join("away");
        fs::rename(&env, &away).unwrap();
        symlink(&away, &env).unwrap();
        assert!(offline.find().is_err() && !ran.exists(), "a link");
        fs::remove_file(&env).unwrap();
        fs::rename(&away, &env).unwrap();
        assert!(offline.find().is_ok() && ran.exists());
    }

    #[test]
    fn a_named_interpreter_works_or_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let good = program(&dir.path().join("active/bin/python"), "exit 0");
        let bad = program(&dir.path().join("bad"), "echo 'No module named pyarrow' >&2; exit 1");
        let find = |named: &Path| Search { named: Some(named.to_owned()), ..search(dir.path()) }.find();
        assert_eq!(find(&good).unwrap(), good);
        for (named, why) in [(bad, "No module named pyarrow"), (dir.path().join("none"), "No such file")] {
            let error = find(&named).unwrap_err().to_string();
            assert!(error.contains("TL_WORKER_PYTHON") && error.contains(why), "{error}");
        }
    }

    /// Makes an environment whose interpreter works once the SDK is installed, and notes each call.
    const UV: &str = "echo \"$1\" >> \"$(dirname \"$0\")/calls\"
case \"$*\" in
*'--python 3.12'*) exit 2;;
venv*) for env; do :; done; mkdir -p \"$env/bin\"
  printf '#!/bin/sh\\ntest -e \"$(dirname \"$0\")/sdk\"\\n' > \"$env/bin/python\"; chmod 755 \"$env/bin/python\";;
pip*'tensorlane[worker]=='*) touch \"$(dirname \"$5\")/sdk\";;
esac";

    #[test]
    fn an_environment_is_made_once_and_never_offline() {
        let dir = tempfile::tempdir().unwrap();
        let calls = || fs::read_to_string(dir.path().join("calls")).unwrap_or_default();
        let uv = program(&dir.path().join("uv"), UV);
        let offline = Search { uv: Some(uv.clone()), ..search(dir.path()) };
        let error = offline.find().unwrap_err().to_string();
        assert!(error.contains("TL_OFFLINE") && error.contains("TL_WORKER_PYTHON"), "{error}");
        assert!(calls().is_empty() && !offline.managed.exists());

        let online = Search { offline: false, ..offline };
        let python = online.managed.join(VERSION).join("bin/python");
        std::thread::scope(|scope| {
            let all = [(); 4].map(|()| scope.spawn(|| online.find().unwrap()));
            assert!(all.into_iter().all(|found| found.join().unwrap() == python));
        });
        assert_eq!(calls(), "venv\nvenv\npip\n", "the second one is without a version");
        // What is there needs neither uv nor the network.
        assert_eq!(Search { offline: true, uv: None, ..online }.find().unwrap(), python);
    }

    #[test]
    fn a_failed_installation_leaves_nothing_and_says_what_helps() {
        let dir = tempfile::tempdir().unwrap();
        let uv = program(&dir.path().join("uv"), "echo 'no such package' >&2; exit 1");
        let failing = Search { offline: false, uv: Some(uv), ..search(dir.path()) };
        let error = failing.find().unwrap_err().to_string();
        for part in ["no such package", "TL_WORKER_PYTHON", "uv sync --project sdks/python --extra worker"] {
            assert!(error.contains(part), "{error}");
        }
        let left: Vec<_> =
            fs::read_dir(&failing.managed).unwrap().map(|entry| entry.unwrap().path()).collect();
        assert_eq!(left, [failing.managed.join(format!("{VERSION}.lock"))]);
    }
}
