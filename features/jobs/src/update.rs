//! `fg update`: the coordinator keeps the fieldgraph version the cluster runs
//! (`<FG_STATE_DIR>/version`). A coordinator or node runtime on another version installs it
//! into the Python of its `fg` script with uv and restarts itself on it; a node does so only
//! while it holds no work (docs/features/workers.md).

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;

use fg_core::{Error, Result};

/// The fieldgraph version this process runs.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Set on the process an update restarts: the version it was restarted for.
const RESTARTED_FOR: &str = "FG_UPDATED_TO";

/// The version `fg update` asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wanted {
    /// The newest one uv finds.
    Latest,
    Exact(String),
}

impl Wanted {
    pub fn parse(s: &str) -> Wanted {
        match s {
            "latest" => Wanted::Latest,
            v => Wanted::Exact(v.to_string()),
        }
    }
}

/// The Python whose fieldgraph package this process runs: the process is that package's
/// `fg` script, which sets `FG_PYTHON` to its interpreter. A `fg` binary built by Cargo
/// cannot update itself.
pub fn own_python() -> Result<PathBuf> {
    let exe = std::env::current_exe()?.canonicalize()?;
    let python = std::env::var_os("FG_PYTHON")
        .map(PathBuf::from)
        .filter(|p| p.canonicalize().is_ok_and(|p| p == exe))
        .ok_or_else(|| {
            Error::Definition(format!(
                "{} is not the `fg` script of an installed fieldgraph package: it cannot update itself",
                exe.display()
            ))
        })?;
    Ok(python)
}

/// Install `wanted` into `python`'s environment with uv (`pip` when there is no uv); the
/// version installed.
pub fn install(python: &Path, wanted: &Wanted) -> Result<String> {
    install_with(OsStr::new("uv"), python, wanted)
}

fn install_with(uv: &OsStr, python: &Path, wanted: &Wanted) -> Result<String> {
    let (uv_args, pip_args): (Vec<String>, Vec<String>) = match wanted {
        Wanted::Latest => (
            ["--upgrade-package", "fieldgraph", "fieldgraph"]
                .map(String::from)
                .into(),
            ["--upgrade", "fieldgraph"].map(String::from).into(),
        ),
        Wanted::Exact(v) => (
            vec![format!("fieldgraph=={v}")],
            vec![format!("fieldgraph=={v}")],
        ),
    };
    let out = match Command::new(uv)
        .args(["pip", "install", "--python"])
        .arg(python)
        .args(&uv_args)
        .env_remove("VIRTUAL_ENV")
        .output()
    {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Command::new(python)
            .args(["-m", "pip", "install"])
            .args(&pip_args)
            .output(),
        r => r,
    }
    .map_err(|e| Error::Worker(format!("installing fieldgraph: {e}")))?;
    if !out.status.success() {
        return Err(Error::Worker(format!(
            "installing fieldgraph into {}: {}",
            python.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    let installed = installed_version(python)?;
    match wanted {
        Wanted::Exact(v) if *v != installed => Err(Error::Worker(format!(
            "asked for fieldgraph {v}, {} has {installed}",
            python.display()
        ))),
        _ => Ok(installed),
    }
}

/// The version of the fieldgraph package `python` imports.
fn installed_version(python: &Path) -> Result<String> {
    let out = Command::new(python)
        .args([
            "-c",
            "import importlib.metadata as m; print(m.version('fieldgraph'))",
        ])
        .output()
        .map_err(|e| Error::Worker(format!("running {}: {e}", python.display())))?;
    if !out.status.success() {
        return Err(Error::Worker(format!(
            "{} has no fieldgraph: {}",
            python.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Install `version` into this process's Python and restart on it. Fails, without
/// installing, when this process cannot update itself or was restarted for `version`
/// already and still runs another.
pub fn update_to(version: &str) -> Result<std::convert::Infallible> {
    check_not_restarted_for(version, std::env::var(RESTARTED_FOR).ok().as_deref())?;
    let python = own_python()?;
    install(&python, &Wanted::Exact(version.to_string()))?;
    Err(restart(version))
}

fn check_not_restarted_for(version: &str, restarted_for: Option<&str>) -> Result<()> {
    if restarted_for == Some(version) {
        return Err(Error::Worker(format!(
            "fieldgraph {version} is installed, yet fg restarted on it runs {VERSION}"
        )));
    }
    Ok(())
}

/// Run this process's command line again (the `fg` script finds the installed package).
pub fn restart(version: &str) -> Error {
    use std::os::unix::process::CommandExt;
    let mut args = std::env::args_os();
    let exe = std::env::current_exe().unwrap_or_else(|_| "/proc/self/exe".into());
    let err = Command::new(exe)
        .arg0(args.next().unwrap_or_else(|| "fg".into()))
        .args(args)
        .env(RESTARTED_FOR, version)
        .exec();
    Error::Worker(format!("restarting fg on fieldgraph {version}: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stand-in for uv and Python: uv records its arguments; Python prints the version
    /// file uv "installed".
    fn fakes(dir: &Path, installs: &str) -> (PathBuf, PathBuf) {
        let uv = dir.join("uv");
        let python = dir.join("python");
        let log = dir.join("uv.log");
        let version = dir.join("version");
        std::fs::write(
            &uv,
            format!(
                "#!/bin/sh\necho \"$@\" >> {}\necho {installs} > {}\n",
                log.display(),
                version.display()
            ),
        )
        .unwrap();
        std::fs::write(&python, format!("#!/bin/sh\ncat {}\n", version.display())).unwrap();
        for f in [&uv, &python] {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        (uv, python)
    }

    #[test]
    fn installs_the_wanted_version_with_uv() {
        let dir = tempfile::tempdir().unwrap();
        let (uv, python) = fakes(dir.path(), "0.3.0");
        let v = install_with(uv.as_os_str(), &python, &Wanted::Exact("0.3.0".into())).unwrap();
        assert_eq!(v, "0.3.0");
        let latest = install_with(uv.as_os_str(), &python, &Wanted::Latest).unwrap();
        assert_eq!(latest, "0.3.0");
        let log = std::fs::read_to_string(dir.path().join("uv.log")).unwrap();
        let py = python.display();
        assert_eq!(
            log.lines().collect::<Vec<_>>(),
            [
                format!("pip install --python {py} fieldgraph==0.3.0"),
                format!("pip install --python {py} --upgrade-package fieldgraph fieldgraph"),
            ]
        );
    }

    #[test]
    fn another_installed_version_fails() {
        let dir = tempfile::tempdir().unwrap();
        let (uv, python) = fakes(dir.path(), "0.2.9");
        let e = install_with(uv.as_os_str(), &python, &Wanted::Exact("0.3.0".into())).unwrap_err();
        assert!(e.to_string().contains("asked for fieldgraph 0.3.0"), "{e}");
    }

    #[test]
    fn a_process_restarted_for_a_version_does_not_restart_for_it_again() {
        assert!(check_not_restarted_for("9.9.9", None).is_ok());
        assert!(check_not_restarted_for("9.9.9", Some("9.9.8")).is_ok());
        let e = check_not_restarted_for("9.9.9", Some("9.9.9")).unwrap_err();
        assert!(e.to_string().contains("restarted on it runs"), "{e}");
    }

    #[test]
    fn a_cargo_binary_cannot_update_itself() {
        // The test binary is not a Python interpreter, whatever FG_PYTHON says.
        let e = own_python().unwrap_err();
        assert!(e.to_string().contains("cannot update itself"), "{e}");
    }
}
