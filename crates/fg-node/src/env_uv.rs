//! Building worker `uv` environments, launcher discovery, and staging helpers.

use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;

const STDERR_TAIL: usize = 2000;

type LauncherCache = BTreeMap<String, (String, Vec<PathBuf>)>;
static LAUNCHER: std::sync::OnceLock<Mutex<LauncherCache>> = std::sync::OnceLock::new();

fn fast_launcher(client: &str) -> Option<(String, Vec<PathBuf>)> {
    let dir = |p: &Path| std::fs::read_dir(p).into_iter().flatten().flatten();
    let norm = |s: &str| s.to_ascii_lowercase().replace(['_', '.'], "-");
    let site = dir(&Path::new(client).parent()?.parent()?.join("lib"))
        .map(|e| e.path().join("site-packages"))
        .find(|p| p.is_dir())?;
    let mut dists = BTreeMap::new();
    for e in dir(&site) {
        let name = e.file_name().to_string_lossy().into_owned();
        if let Some(pkg) = name.strip_suffix(".dist-info").and_then(|b| b.rsplit_once('-')) {
            dists.insert(norm(pkg.0), e.path());
        }
    }
    let (mut seen, mut todo, mut tops) = (BTreeSet::new(), vec!["fieldgraph".to_owned()], BTreeMap::new());
    while let Some(pkg) = todo.pop() {
        let Some(dist) = seen.insert(pkg.clone()).then(|| dists.get(&pkg)).flatten() else { continue };
        for l in std::fs::read_to_string(dist.join("RECORD")).unwrap_or_default().lines() {
            let t = l.split([',', '/']).next().unwrap_or_default();
            if !matches!(t, "" | ".." | "__pycache__")
                && !t.ends_with(".dist-info")
                && !t.ends_with(".pth")
                && site.join(t).exists()
            {
                tops.insert(t.to_owned(), site.join(t));
            }
        }
        for l in std::fs::read_to_string(dist.join("METADATA")).unwrap_or_default().lines() {
            let Some(r) = l.strip_prefix("Requires-Dist: ").filter(|r| !r.contains("extra ==")) else {
                continue;
            };
            let dep = r.split(|c: char| " ;<>=!~[".contains(c)).next().unwrap_or_default();
            if !dep.is_empty() {
                todo.push(norm(dep));
            }
        }
    }
    let mut roots: Vec<PathBuf> =
        std::env::split_paths(&std::env::var_os("PYTHONPATH").unwrap_or_default()).collect();
    roots.push(site.clone());
    for e in dir(&site).filter(|e| e.path().extension().is_some_and(|x| x == "pth")) {
        roots.extend(
            std::fs::read_to_string(e.path()).unwrap_or_default().lines().map(|l| PathBuf::from(l.trim())),
        );
    }
    tops.insert(
        "fieldgraph".into(),
        roots.into_iter().map(|d| d.join("fieldgraph")).find(|p| p.join("__init__.py").exists())?,
    );
    (tops.len() > 1).then(|| (client.to_owned(), tops.into_values().collect()))
}

fn launcher(client: &str) -> Result<(String, Vec<PathBuf>)> {
    let cache = LAUNCHER.get_or_init(Default::default);
    if let Some(hit) = cache.lock().unwrap().get(client).cloned() {
        return Ok(hit);
    }
    let res = match fast_launcher(client) {
        Some(fast) => fast,
        None => {
            let py = "import importlib.util as u, pathlib as P, sys; s = u.find_spec('fieldgraph'); print(sys.executable); print(P.Path(s.origin).parent if s and s.origin else '')";
            let out = run(Command::new(client).args(["-c", py]), "the launcher's fieldgraph")?;
            let mut ls = out.lines();
            (
                ls.next().unwrap_or_default().to_owned(),
                ls.filter(|l| !l.is_empty()).map(PathBuf::from).collect(),
            )
        }
    };
    cache.lock().unwrap().insert(client.to_owned(), res.clone());
    Ok(res)
}

pub(crate) fn build(project: &Path, client: &str, root: &Path, target: &Path) -> Result<PathBuf> {
    if target.join("bin/python").exists() {
        return Ok(target.to_owned());
    }
    let (tmp, what) = (staging(target)?, format!("env {}", project.display()));
    let built = (|| {
        let (exe, paths) = launcher(client)?;
        let pyproj = std::fs::read_to_string(project.join("pyproject.toml")).ok();
        let pin_py = !project.join(".python-version").exists()
            && !pyproj.as_deref().is_some_and(|s| {
                s.contains("requires-python")
                    && !s.contains(">=3.11")
                    && !s.contains(">=3.12")
                    && !s.contains(">=3.13")
            });
        let mut sync = Command::new("uv");
        sync.args(["sync", "--no-config", "--frozen", "--no-install-project", "--no-python-downloads"]);
        if pyproj
            .as_deref()
            .is_some_and(|s| s.contains("file://") && !s.contains("http://") && !s.contains("https://"))
        {
            sync.arg("--offline");
        }
        if pin_py {
            sync.args(["--python", &exe]);
        }
        sync.arg("--project");
        run(sync.arg(project).env("UV_PROJECT_ENVIRONMENT", &tmp), &what)?;
        let site = std::fs::read_dir(tmp.join("lib"))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path().join("site-packages"))
            .find(|p| p.is_dir())
            .ok_or_else(|| Error::Failed(format!("{what}: no site-packages")))?;
        let io = |e: std::io::Error| Error::Failed(format!("{what}: {e}"));
        let venv_py = site.parent().and_then(|p| p.file_name()).map(|n| n.to_os_string());
        let same_py = pin_py
            || paths.iter().any(|p| {
                p.ancestors()
                    .find(|a| a.file_name().is_some_and(|n| n == "site-packages"))
                    .and_then(|s| s.parent())
                    .and_then(|d| d.file_name())
                    .is_some_and(|n| venv_py.as_deref() == Some(n))
            });
        if !same_py {
            // Different Python minor version than launcher: only expose pure-Python `fieldgraph`,
            // and ensure worker C-extension deps (`blake3`, `pyarrow`) match the env's Python ABI.
            let fg_only = root.join("fglib-pure");
            std::fs::create_dir_all(&fg_only).map_err(io)?;
            if let Some(src) = paths.iter().find(|p| p.file_name().is_some_and(|n| n == "fieldgraph")) {
                let dst = fg_only.join("fieldgraph");
                if std::fs::read_link(&dst).ok().as_deref() != Some(src.as_path()) {
                    let staged = fg_only.join(format!(".fieldgraph.{}", std::process::id()));
                    let _ = std::fs::remove_file(&staged);
                    std::os::unix::fs::symlink(src, &staged)
                        .and_then(|()| std::fs::rename(&staged, &dst))
                        .map_err(io)?;
                }
            }
            let mut pip = Command::new("uv");
            pip.args(["pip", "install", "--quiet", "--python"]).arg(tmp.join("bin/python"));
            run(pip.args(["blake3", "pyarrow", "numpy"]), &format!("{what} worker deps"))?;
            std::fs::write(site.join("_fieldgraph.pth"), fg_only.as_os_str().as_encoded_bytes()).map_err(io)
        } else {
            let lib = root.join("fglib");
            std::fs::create_dir_all(&lib).map_err(io)?;
            for src in paths {
                let Some(name) = src.file_name() else { continue };
                let dst = lib.join(name);
                if std::fs::read_link(&dst).ok().as_deref() != Some(src.as_path()) {
                    let staged = lib.join(format!(".{}.{}", name.to_string_lossy(), std::process::id()));
                    let _ = std::fs::remove_file(&staged);
                    std::os::unix::fs::symlink(&src, &staged)
                        .and_then(|()| std::fs::rename(&staged, &dst))
                        .map_err(io)?;
                }
            }
            std::fs::write(site.join("_fieldgraph.pth"), lib.as_os_str().as_encoded_bytes()).map_err(io)
        }
    })();
    built.inspect_err(|_| drop(std::fs::remove_dir_all(&tmp)))?;
    match std::fs::rename(&tmp, target) {
        Err(_) if target.is_dir() => drop(std::fs::remove_dir_all(&tmp)),
        done => done.map_err(|e| Error::Failed(format!("{what}: {e}")))?,
    }
    Ok(target.to_owned())
}

pub(crate) fn staging(target: &Path) -> Result<PathBuf> {
    let parent = target.parent().expect("under the node directory");
    std::fs::create_dir_all(parent).map_err(|e| Error::Failed(format!("{}: {e}", parent.display())))?;
    let name = target.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let tmp = parent.join(format!(".{name}.{}", std::process::id()));
    drop(std::fs::remove_dir_all(&tmp));
    std::fs::create_dir(&tmp).map_err(|e| Error::Failed(format!("{}: {e}", tmp.display())))?;
    Ok(tmp)
}

fn run(cmd: &mut Command, what: &str) -> Result<String> {
    let out = cmd.output().map_err(|e| Error::Failed(format!("{what} failed: {e}")))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let tail = err[err.floor_char_boundary(err.len().saturating_sub(STDERR_TAIL))..].trim();
        return Err(Error::Failed(format!("{what} failed: {tail}")));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub(crate) fn check() -> Vec<String> {
    let ok = Command::new("uv").arg("--version").output().is_ok_and(|o| o.status.success());
    (!ok).then(|| "uv: not found on PATH; worker environments are built with uv".into()).into_iter().collect()
}
