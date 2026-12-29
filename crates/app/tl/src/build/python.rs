//! Python environments of projects. One with a `uv.lock` gets the packages that it pins, on top of the
//! environment that has the SDK. It is built once, and complete as soon as it has its name.
use std::fs::{self, Permissions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tl_core::{Map, Result, digest, invalid, runtime};

use crate::paths::{hit, lock_file, private_dir, sweep};

const LOCK: &str = "uv.lock";
const PROJECT: &str = "pyproject.toml";
/// The file in an environment that names the one below it. Python reads these files by name, and those of the
/// packages that a project pins come first.
const LAYER: &str = "zzzz_tensorlane_worker.pth";
/// Unused environments stay this long.
const KEEP: Duration = Duration::from_secs(60 * 24 * 3600);
/// All that uv needs. Credentials never reach an environment.
const UV_ENV: [&str; 7] =
    ["PATH", "HOME", "UV_CACHE_DIR", "UV_OFFLINE", "UV_PYTHON_INSTALL_DIR", "SSL_CERT_FILE", "SSL_CERT_DIR"];
/// Runs without `site`, since code in the `.pth` files of packages could write to the output. Older versions of Python
/// only find a virtual environment through `site`, so its directory is found here.
const QUERY: &str = "import os, sys, sysconfig
own = os.path.dirname(os.path.dirname(os.path.abspath(sys.executable)))
venv = os.path.exists(os.path.join(own, 'pyvenv.cfg'))
place = {'scheme': 'venv', 'vars': {'base': own, 'platbase': own}} if venv else {}
print(sysconfig.get_path('purelib', **place))
print(sysconfig.get_path('platlib', **place))
print(sys.base_prefix, sys.version, sys.implementation.cache_tag, sysconfig.get_platform())";

/// What an environment depends on in its interpreter.
#[derive(Clone)]
struct Interpreter {
    /// Its pure packages and those with native code, which some systems keep apart.
    sites: [PathBuf; 2],
    identity: String,
}

static KNOWN: Mutex<Map<PathBuf, Interpreter>> = Mutex::new(Map::new());

/// The interpreter that has the SDK: `TL_WORKER_PYTHON`, or that of the source tree this binary was built in.
pub fn base() -> Result<PathBuf> {
    if let Some(python) = std::env::var_os("TL_WORKER_PYTHON") {
        return Ok(python.into());
    }
    let exe = std::env::current_exe().map_err(runtime)?;
    let built =
        exe.ancestors().map(|dir| dir.join("sdks/python/.venv/bin/python")).find(|python| python.exists());
    built.ok_or_else(|| {
        invalid("Python operations need TL_WORKER_PYTHON, an interpreter with the tensorlane package")
    })
}

/// The interpreter for the project whose files are in `dir`.
pub fn interpreter(dir: &Path) -> Result<PathBuf> {
    let python = base()?;
    if !dir.join(LOCK).exists() {
        return Ok(python);
    }
    let read = |name: &str| {
        fs::read(dir.join(name)).map_err(|error| invalid(format!("{LOCK} needs {PROJECT}: {name}: {error}")))
    };
    let (lock, project) = (read(LOCK)?, read(PROJECT)?);
    let under = inspect(&python)?;
    let version = run(uv().arg("--version"))?;
    let [pure, native] = under.sites.each_ref().map(|site| site.as_os_str().as_encoded_bytes());
    let identity = under.identity.as_bytes();
    let key = digest("python-env-v3", [&*lock, &*project, &*version, identity, pure, native]);
    let cache = crate::paths::cache()?.join("python");
    let target = cache.join(&key);
    let executable = target.join("bin/python");
    if usable(&target)? {
        return Ok(executable);
    }
    private_dir(&cache)?;
    let guard = lock_file(&cache.join(format!("{key}.lock")))?;
    guard.lock().map_err(runtime)?;
    if usable(&target)? {
        return Ok(executable);
    }
    sweep(&cache, KEEP)?;
    let scratch = tempfile::tempdir_in(&cache).map_err(runtime)?;
    let (source, env) = (scratch.path().join("project"), scratch.path().join("env"));
    fs::create_dir(&source).map_err(runtime)?;
    fs::write(source.join(LOCK), lock).map_err(runtime)?;
    fs::write(source.join(PROJECT), project).map_err(runtime)?;
    // Scripts have to work after the rename.
    run(uv()
        .current_dir(&source)
        .args(["venv", "--quiet", "--relocatable", "--python"])
        .arg(&python)
        .arg(&env))?;
    let inner = env.join("bin/python");
    let sync = ["sync", "--quiet", "--frozen", "--no-install-project", "--python"];
    run(uv().current_dir(&source).args(sync).arg(&inner).env("UV_PROJECT_ENVIRONMENT", &env))?;
    put_layer(&env, &query(&inner)?.sites[0], &under.sites)?;
    // One that lost its interpreter would be in the way.
    match fs::remove_dir_all(&target) {
        Err(error) if error.kind() != ErrorKind::NotFound => return Err(runtime(error)),
        _ => {}
    }
    fs::rename(&env, &target).map_err(runtime)?;
    Ok(executable)
}

/// Whether the cache has this environment and its interpreter still exists, which is a link to another one.
fn usable(env: &Path) -> Result<bool> {
    Ok(hit(env)? && env.join("bin/python").is_file())
}

/// Write the layer into `own`, the packages of `env`. They come from outside, so a link among them could lead
/// elsewhere: the directory has to be inside, and the file replaces whatever has its name.
fn put_layer(env: &Path, own: &Path, below: &[PathBuf; 2]) -> Result<()> {
    let real = |path: &Path| path.canonicalize().map_err(runtime);
    let own = real(own)?;
    if !own.starts_with(real(env)?) {
        return Err(invalid(format!("the packages of {LOCK} are outside of their environment")));
    }
    let staged = tempfile::Builder::new().permissions(Permissions::from_mode(0o644)).tempfile_in(&own);
    let mut staged = staged.map_err(runtime)?;
    staged.write_all(layer(below)?.as_bytes()).map_err(runtime)?;
    staged.persist(own.join(LAYER)).map(drop).map_err(runtime)
}

/// Puts the packages in `sites` behind those of an environment. A bare path would leave out the `.pth` files in
/// them, which is where editable packages are, such as the SDK in its source tree.
fn layer([pure, native]: &[PathBuf; 2]) -> Result<String> {
    let line = |site: &PathBuf| {
        let site = site.to_str().ok_or_else(|| invalid(format!("{} is no UTF-8", site.display())))?;
        // A JSON string is a Python literal as well.
        let site = serde_json::to_string(site).map_err(runtime)?;
        Ok(format!("import site; site.addsitedir({site})\n"))
    };
    std::iter::once(pure).chain(Some(native).filter(|native| *native != pure)).map(line).collect()
}

fn uv() -> Command {
    let mut command = Command::new("uv");
    command.env_clear();
    command.envs(UV_ENV.iter().filter_map(|name| Some((name, std::env::var_os(name)?))));
    command
}

fn run(command: &mut Command) -> Result<Vec<u8>> {
    let output = command
        .output()
        .map_err(|error| runtime(format!("{LOCK} needs uv to install its packages: {error}")))?;
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(runtime(format!("uv cannot install the packages of {LOCK}: {}", error.trim())));
    }
    Ok(output.stdout)
}

fn inspect(python: &Path) -> Result<Interpreter> {
    let mut known = KNOWN.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = known.get(python) {
        return Ok(found.clone());
    }
    let found = query(python)?;
    known.insert(python.to_owned(), found.clone());
    Ok(found)
}

fn query(python: &Path) -> Result<Interpreter> {
    let failed = |error: &dyn std::fmt::Display| runtime(format!("{error}: {}", python.display()));
    let output = Command::new(python).args(["-IBS", "-c", QUERY]).env_clear().output();
    let output = output.map_err(|error| failed(&error))?;
    let text = String::from_utf8_lossy(&output.stdout);
    let mut lines = text.trim().splitn(3, '\n').filter(|_| output.status.success());
    let (Some(pure), Some(native), Some(identity)) = (lines.next(), lines.next(), lines.next()) else {
        return Err(failed(&String::from_utf8_lossy(&output.stderr)));
    };
    Ok(Interpreter { sites: [pure.into(), native.into()], identity: identity.to_owned() })
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn an_environment_finds_editable_packages_of_the_one_below() {
        let dir = tempfile::tempdir().unwrap();
        let [env, site, native, code] =
            ["env", "it's a \"site\"", "native", "code"].map(|name| dir.path().join(name));
        fs::create_dir(&site).unwrap();
        fs::create_dir(&native).unwrap();
        fs::write(native.join("native_probe.py"), "").unwrap();
        fs::create_dir(&code).unwrap();
        fs::write(code.join("editable_probe.py"), "").unwrap();
        fs::write(site.join("plain_probe.py"), "").unwrap();
        fs::write(site.join("editable.pth"), format!("{}\n", code.display())).unwrap();
        run(Command::new(base().unwrap()).args(["-m", "venv", "--without-pip"]).arg(&env)).unwrap();
        let python = env.join("bin/python");
        assert!(usable(&env).unwrap());
        let [own, _] = query(&python).unwrap().sites;
        let below = [site.clone(), native];
        // A package of the project itself comes before one below, also if only a file names its place.
        let first = dir.path().join("first");
        fs::create_dir(&first).unwrap();
        fs::write(first.join("plain_probe.py"), "own = True").unwrap();
        fs::write(own.join("project.pth"), format!("{}\n", first.display())).unwrap();
        // What a package left there is neither written to nor followed.
        let outside = dir.path().join("outside");
        fs::write(&outside, "kept").unwrap();
        symlink(&outside, own.join(LAYER)).unwrap();
        put_layer(&env, &own, &below).unwrap();
        assert_eq!(fs::read(&outside).unwrap(), b"kept");
        assert!(put_layer(&env, &site, &below).is_err(), "outside of the environment");
        symlink(&site, env.join("led_away")).unwrap();
        assert!(put_layer(&env, &env.join("led_away"), &below).is_err(), "a link that leads out");
        assert!(!site.join(LAYER).exists());
        assert_eq!(layer(&[site.clone(), site.clone()]).unwrap().lines().count(), 1);
        // The flags of `Launch::python`.
        run(Command::new(&python).args([
            "-IBu",
            "-c",
            "import plain_probe, editable_probe, native_probe; plain_probe.own",
        ]))
        .unwrap();
    }

    #[test]
    fn code_of_packages_does_not_disturb_the_query() {
        let dir = tempfile::tempdir().unwrap();
        let env = dir.path().join("env");
        run(Command::new(base().unwrap()).args(["-m", "venv", "--without-pip"]).arg(&env)).unwrap();
        let python = env.join("bin/python");
        let before = query(&python).unwrap();
        assert!(
            before.sites.iter().all(|site| site.starts_with(&env) && site.is_dir()),
            "{:?}",
            before.sites
        );
        fs::write(before.sites[0].join("loud.pth"), "import sys; print('/elsewhere')\n").unwrap();
        let after = query(&python).unwrap();
        assert_eq!((after.sites, after.identity), (before.sites, before.identity));
    }

    #[test]
    fn an_environment_without_its_interpreter_is_not_used() {
        let dir = tempfile::tempdir().unwrap();
        let (env, base) = (dir.path().join("env"), dir.path().join("base"));
        assert!(!usable(&env).unwrap());
        fs::create_dir_all(env.join("bin")).unwrap();
        assert!(!usable(&env).unwrap());
        fs::write(&base, "").unwrap();
        symlink(&base, env.join("bin/python")).unwrap();
        assert!(usable(&env).unwrap());
        fs::remove_file(&base).unwrap();
        assert!(!usable(&env).unwrap(), "the link leads nowhere");
    }
}
