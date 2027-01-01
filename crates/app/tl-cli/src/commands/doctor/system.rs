//! What the machine has for every project. Code of the project in the working directory never runs here, since
//! somebody may look at a checkout before trusting it.
use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use tl_core::{Result, runtime};

use super::{Check, Level, check};

/// For each program of this machine.
const ANSWER: Duration = Duration::from_secs(20);

fn variable(name: &str) -> Option<PathBuf> {
    std::env::var_os(name).filter(|value| !value.is_empty()).map(PathBuf::from)
}

/// Standard output of a program that answers in time, or what is wrong with it. It starts outside the project, whose
/// files could choose another version, and gets no secrets of this process.
async fn ask(program: &Path, args: &[&str]) -> std::result::Result<String, String> {
    let name = program.display();
    let mut command = tokio::process::Command::new(program);
    command
        .args(args)
        .current_dir("/")
        .env_clear()
        .envs(["PATH", "HOME"].iter().filter_map(|name| Some((name, variable(name)?))))
        // Asking for a version must not install one.
        .env("RUSTUP_AUTO_INSTALL", "0")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let Ok(done) = tokio::time::timeout(ANSWER, command.output()).await else {
        return Err(format!("{name} does not answer"));
    };
    let done = done.map_err(|error| format!("{name}: {error}"))?;
    if done.status.success() {
        return Ok(String::from_utf8_lossy(&done.stdout).trim().to_owned());
    }
    let said = String::from_utf8_lossy(&done.stderr);
    Err(format!("{name} failed: {}", said.trim().lines().last().unwrap_or("it says nothing")))
}

/// Whether `tl ui` finds a first page in this directory. A `dist` in it hides everything else, even when empty.
fn has_page(ui: &Path) -> bool {
    let built = ui.join("dist");
    let root = if built.is_dir() { &built } else { ui };
    ["index.html", "workbench/index.html"].iter().any(|page| root.join(page).is_file())
}

/// The same places as `tl ui` looks at, as far as they are outside of the binary.
fn ui(exe: &Path) -> Check {
    if let Some(dir) = variable("TL_UI") {
        let (level, what) = match has_page(&dir) {
            true => (Level::Ok, "TL_UI names"),
            false => (Level::Fail, "TL_UI has to name a directory with the Workbench, or be unset:"),
        };
        return check("ui", level, format!("{what} {}", dir.display()));
    }
    let beside = || exe.ancestors().map(|dir| dir.join("ui")).find(|ui| has_page(ui));
    if let Some(ui) = cfg!(debug_assertions).then(beside).flatten() {
        return check("ui", Level::Ok, format!("the files in {}", ui.display()));
    }
    let detail = "tl ui uses the files inside this binary; if it has none, set TL_UI to the ui of a checkout";
    check("ui", Level::Untested, detail.into())
}

/// Interpreters that `tl` may use for Python operations, in its order, without the one that the project brings. The
/// last one is what `tl` installed itself.
fn interpreters(exe: &Path) -> Vec<PathBuf> {
    let beside = ["python3", "python"].map(|name| exe.with_file_name(name));
    let active = variable("VIRTUAL_ENV").map(|env| env.join("bin/python"));
    let checkout = exe.ancestors().map(|dir| dir.join("sdks/python/.venv/bin/python"));
    let checkout = checkout.into_iter().find(|python| python.is_file());
    let usual = || variable("HOME").map(|home| home.join(".cache"));
    let cache = variable("XDG_CACHE_HOME").filter(|dir| dir.is_absolute()).or_else(usual);
    let own =
        cache.map(|cache| cache.join("tensorlane/worker").join(env!("CARGO_PKG_VERSION")).join("bin/python"));
    let found = beside.into_iter().chain(active).chain(checkout).chain(own);
    found.filter(|python| python.is_file()).collect()
}

/// Whether Python operations can run: what they import has to be there.
async fn python(exe: &Path, root: &Path) -> Check {
    const HELP: &str = "set TL_WORKER_PYTHON to a Python with the package tensorlane[worker]";
    let named = variable("TL_WORKER_PYTHON");
    let mut level = if named.is_some() { Level::Fail } else { Level::Warn };
    let mut unknown = String::new();
    let candidates = match named {
        Some(named) => vec![named],
        None => {
            let (found, project) = (interpreters(exe), root.join(".venv/bin/python"));
            if project.is_file() && !found.contains(&project) {
                level = Level::Untested;
                unknown = format!("; {} is not trusted, so nobody tried it", project.display());
            }
            found
        }
    };
    let mut wrong = Vec::new();
    for python in candidates {
        // The program starts elsewhere. A bare name is looked up in the PATH.
        let python = match python.components().count() {
            0 | 1 => python,
            _ => std::path::absolute(&python).unwrap_or(python),
        };
        match ask(&python, &["-IBc", "import tensorlane.worker, tensorlane_native, pyarrow"]).await {
            Ok(_) => return check("python_worker", Level::Ok, format!("{}{unknown}", python.display())),
            Err(why) => wrong.push(why),
        }
    }
    let tried = if wrong.is_empty() { "none was found".into() } else { wrong.join("; ") };
    let detail = format!("{tried}{unknown}: {HELP}, or let tl install one with uv at the first use");
    check("python_worker", level, detail)
}

/// Rust operations are optional, so a machine that cannot build them is fine as well.
async fn rust(exe: &Path) -> Check {
    const LIBRARY: &str = "librs_worker.rlib";
    let released = exe.parent().map(|bin| bin.join("../lib/tensorlane").join(LIBRARY));
    let places = [Some(exe.with_file_name(LIBRARY)), released];
    let named = variable("TL_RS_WORKER_RLIB");
    if let Some(named) = named.as_ref().filter(|named| !named.is_file()) {
        let detail = format!("TL_RS_WORKER_RLIB has to name {LIBRARY}, or be unset: {}", named.display());
        return check("rust_worker", Level::Fail, detail);
    }
    let library = named.or_else(|| places.into_iter().flatten().find(|path| path.is_file()));
    let detail = match (ask(Path::new("rustc"), &["--version"]).await, library) {
        (Ok(version), Some(library)) => format!("{version} with {}", library.display()),
        (Ok(_), None) => {
            format!(
                "Rust builds need {LIBRARY} beside tl or in TL_RS_WORKER_RLIB; binaries from a store do not"
            )
        }
        (Err(_), _) => "Rust builds need rustc, see https://rustup.rs; binaries from a store do not".into(),
    };
    check("rust_worker", Level::Ok, detail)
}

/// What this machine has for every project. None of it opens a store.
pub(super) async fn checks(root: &Path) -> Result<Vec<Check>> {
    let exe = std::env::current_exe().map_err(runtime)?;
    let tool = |name, missing, help| async move {
        match ask(Path::new(name), &["--version"]).await {
            Ok(version) => check(name, Level::Ok, version),
            Err(why) => check(name, missing, format!("{why}: {help}")),
        }
    };
    let uv = "a uv.lock needs it, see https://docs.astral.sh/uv/getting-started/installation";
    let git = "every project needs it, see https://git-scm.com/downloads";
    let pixi_help = "only a pixi.toml or pixi.lock needs it, see https://pixi.sh";
    let configured_pixi = fs::read_to_string(root.join("tl.toml")).ok().is_some_and(|text| {
        toml::from_str::<toml::Table>(&text).ok().is_some_and(|t| t.contains_key("system"))
    });
    let uses_pixi =
        configured_pixi || ["pixi.toml", "pixi.lock"].iter().any(|name| root.join(name).is_file());
    let pixi_bin = variable("TL_PIXI").unwrap_or_else(|| PathBuf::from("pixi"));
    let pixi_check = async {
        match ask(&pixi_bin, &["--version"]).await {
            Ok(version) => check("pixi", Level::Ok, version),
            Err(why) => {
                check("pixi", if uses_pixi { Level::Warn } else { Level::Ok }, format!("{why}: {pixi_help}"))
            }
        }
    };
    let (python, uv, git, pixi, rust) = tokio::join!(
        python(&exe, root),
        tool("uv", Level::Warn, uv),
        tool("git", Level::Fail, git),
        pixi_check,
        rust(&exe)
    );
    let cli = check("cli", Level::Ok, format!("tl {} at {}", env!("CARGO_PKG_VERSION"), exe.display()));
    Ok(vec![cli, ui(&exe), python, uv, git, pixi, rust])
}

/// The directory of a cgroup v2 below `root`, from `/proc/self/cgroup`. A container may see only the root of its
/// own, where the limits are then.
fn cgroup_dir(root: &Path, membership: &str) -> PathBuf {
    let own = membership.lines().find_map(|line| line.strip_prefix("0::/"));
    own.map(|own| root.join(own)).filter(|dir| dir.join("memory.max").exists()).unwrap_or(root.to_owned())
}

/// Local work inherits the cgroup of this process. Other nodes report their limits as slots and throttling.
pub(super) fn cgroup() -> Check {
    let membership = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let dir = cgroup_dir(Path::new("/sys/fs/cgroup"), &membership);
    let read = |file: &str| fs::read_to_string(dir.join(file)).ok();
    match (read("cpu.max"), read("memory.max")) {
        (Some(cpu), Some(memory)) => {
            check("cgroup_limits", Level::Ok, format!("cpu.max {} memory.max {}", cpu.trim(), memory.trim()))
        }
        _ if !cfg!(target_os = "linux") => check("cgroup_limits", Level::Untested, "not Linux".into()),
        _ => check("cgroup_limits", Level::Warn, "cgroup v2 limits unavailable".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_come_from_the_cgroup_of_this_process() {
        let root = tempfile::tempdir().unwrap();
        let own = root.path().join("user.slice/tl.scope");
        fs::create_dir_all(&own).unwrap();
        let membership = "1:name=systemd:/other\n0::/user.slice/tl.scope\n";
        assert_eq!(cgroup_dir(root.path(), membership), root.path(), "it says nothing about limits");
        fs::write(own.join("memory.max"), "1024\n").unwrap();
        assert_eq!(cgroup_dir(root.path(), membership), own);
        assert_eq!(cgroup_dir(root.path(), ""), root.path());
    }

    #[test]
    fn a_build_of_the_workbench_hides_its_source() {
        let ui = tempfile::tempdir().unwrap();
        let page = |path: &str| {
            fs::create_dir_all(ui.path().join(path)).unwrap();
            fs::write(ui.path().join(path).join("index.html"), "").unwrap();
        };
        assert!(!has_page(ui.path()));
        page("workbench");
        assert!(has_page(ui.path()));
        fs::create_dir(ui.path().join("dist")).unwrap();
        assert!(!has_page(ui.path()), "the build is empty");
        page("dist/workbench");
        assert!(has_page(ui.path()));
    }
}
