//! Worker uv environments, bundles, and node `Guard` policy (core-model §5).

use fg_model::formats::blob_span;
use fg_model::ids::{Domain, Key};
use fg_model::lease::Base64;
use fg_model::rpc::WorkerDef;
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use tokio::sync::OnceCell;

const STDERR_TAIL: usize = 2000;

#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum EnvSpec {
    Client,
    Dir(PathBuf),
}

impl EnvSpec {
    pub(crate) fn parse(env: Option<&str>) -> Result<EnvSpec> {
        match env {
            None | Some("") => Ok(EnvSpec::Client),
            Some(d) if d.starts_with("docker://") => Err(Error::Invalid(format!(
                "env {d:?}: fg node runs workers as plain processes; run `fg node` inside the image instead"
            ))),
            Some(dir) => Ok(EnvSpec::Dir(PathBuf::from(dir))),
        }
    }
}

#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub(crate) struct Launch {
    pub op: Option<String>,
    pub python: Option<PathBuf>,
    pub vars: Vec<(String, String)>,
    pub hidden: Vec<String>,
    pub memory: u64,
    pub gpu: bool,
    pub name: Option<String>,
    pub bundle: Option<String>,
}

pub(crate) fn select<'a>(defs: &'a [WorkerDef], op: &str) -> Result<Option<&'a WorkerDef>> {
    let narrowness =
        |d: &WorkerDef| d.ops.iter().filter(|l| l.op == op).map(|l| l.graph.is_some() as u8).min();
    let mut fits: Vec<(u8, &WorkerDef)> = defs.iter().filter_map(|d| Some((narrowness(d)?, d))).collect();
    fits.sort_by(|a, b| (a.0, &a.1.name).cmp(&(b.0, &b.1.name)));
    match fits[..] {
        [(n, a), (m, b), ..] if n == m && a.env != b.env => Err(Error::Invalid(format!(
            "op {op}: workers {:?} and {:?} list it equally narrowly with different envs",
            a.name, b.name
        ))),
        _ => Ok(fits.first().map(|f| f.1)),
    }
}

pub(crate) fn bytes(memory: &str) -> Result<u64> {
    let text = memory.trim().to_ascii_uppercase();
    let (n, unit) = text.split_at(text.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(text.len()));
    let shift = match unit.trim().trim_end_matches("IB").trim_end_matches('B') {
        "" => 0,
        "K" => 10,
        "M" => 20,
        "G" => 30,
        "T" => 40,
        _ => return Err(Error::Invalid(format!("size {memory:?}: expected a size such as 4GB"))),
    };
    let n: f64 = n.parse().map_err(|_| Error::Invalid(format!("size {memory:?}: not a size")))?;
    Ok((n * (1u64 << shift) as f64) as u64)
}

type Built = Arc<OnceCell<std::result::Result<PathBuf, String>>>;

pub(crate) struct Envs {
    dir: PathBuf,
    builds: Mutex<BTreeMap<String, Built>>,
    used: Mutex<BTreeMap<PathBuf, usize>>,
}

impl Envs {
    pub(crate) fn new(dir: &Path) -> Envs {
        Envs { dir: dir.to_owned(), builds: Mutex::default(), used: Mutex::default() }
    }

    pub(crate) async fn python(&self, spec: &EnvSpec, client: &str) -> Result<PathBuf> {
        let EnvSpec::Dir(project) = spec else { return Ok(PathBuf::from(client)) };
        let lock = std::fs::read(project.join("uv.lock"))
            .map_err(|e| Error::Invalid(format!("env {}: no uv.lock: {e}", project.display())))?;
        let digest = Key::derive(Domain::Cell, &[b"uv.lock", &lock]).to_string();
        let (target, cell) = (
            self.dir.join("envs").join(&digest),
            self.builds.lock().unwrap().entry(digest).or_default().clone(),
        );
        let (project, client, root) = (project.clone(), client.to_owned(), self.dir.clone());
        let built = cell
            .get_or_init(|| async move {
                let build = move || build(&project, &client, &root, &target).map_err(|e| e.to_string());
                tokio::task::spawn_blocking(build).await.unwrap_or_else(|e| Err(e.to_string()))
            })
            .await;
        built.clone().map(|env| env.join("bin/python")).map_err(Error::Failed)
    }

    pub(crate) async fn bundle(
        &self,
        store: &Store,
        hash: &str,
        at: Option<[u8; 16]>,
        carried: Option<&Base64>,
    ) -> Result<PathBuf> {
        if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Invalid(format!("bundle hash {hash:?}")));
        }
        let target = self.dir.join("bundles").join(format!("{hash}.tar.zst"));
        let cell = self.builds.lock().unwrap().entry(format!("bundle:{hash}")).or_default().clone();
        let fetch = async {
            if target.exists() {
                return Ok(target.clone());
            }
            let bytes = match (carried, at) {
                (Some(b), _) => b.0.clone().into(),
                (None, Some(at)) => crate::storage::read_blob(store, blob_span(&at), 0..u64::MAX)
                    .await
                    .map_err(|e| e.to_string())?,
                (None, None) => return Err(format!("the lease names bundle {hash} but not where it is")),
            };
            if fg_store::store::blob_hash(&bytes) != hash {
                return Err(format!("bundle {hash}: the stored bytes have another hash"));
            }
            let tmp = staging(&target).map_err(|e| e.to_string())?.join("b");
            std::fs::write(&tmp, &bytes)
                .and_then(|()| std::fs::rename(&tmp, &target))
                .map_err(|e| e.to_string())?;
            drop(std::fs::remove_dir(tmp.parent().expect("a staging dir")));
            Ok(target.clone())
        };
        let got = cell.get_or_init(|| fetch).await.clone().map_err(Error::Failed);
        if got.is_err() {
            self.builds.lock().unwrap().remove(&format!("bundle:{hash}"));
        }
        got
    }

    /// Extracts a `.tar.zst` bundle once to `<dir>/bundles/<hash>.d/` and resolves `rel` inside it.
    pub(crate) async fn bundle_env(&self, bundle_tar: &Path, rel: &Path) -> Result<PathBuf> {
        let stem = bundle_tar
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(|s| s.strip_suffix(".tar.zst"))
            .ok_or_else(|| {
            Error::Invalid(format!("unexpected bundle filename: {}", bundle_tar.display()))
        })?;
        let target = self.dir.join("bundles").join(format!("{stem}.d"));
        let cell = self.builds.lock().unwrap().entry(format!("unpack:{stem}")).or_default().clone();
        let (tar_path, dst) = (bundle_tar.to_path_buf(), target.clone());
        let unpacked = cell
            .get_or_init(|| async move {
                tokio::task::spawn_blocking(move || {
                    if dst.is_dir() {
                        return Ok(dst);
                    }
                    let tmp = staging(&dst).map_err(|e| e.to_string())?;
                    let out = Command::new("tar")
                        .args(["-I", "zstd", "-xf"])
                        .arg(&tar_path)
                        .arg("-C")
                        .arg(&tmp)
                        .output()
                        .map_err(|e| format!("tar extract bundle: {e}"))?;
                    if !out.status.success() {
                        let _ = std::fs::remove_dir_all(&tmp);
                        return Err(format!(
                            "tar extract bundle failed: {}",
                            String::from_utf8_lossy(&out.stderr)
                        ));
                    }
                    match std::fs::rename(&tmp, &dst) {
                        Ok(()) => Ok(dst),
                        Err(_) if dst.is_dir() => {
                            let _ = std::fs::remove_dir_all(&tmp);
                            Ok(dst)
                        }
                        Err(e) => {
                            let _ = std::fs::remove_dir_all(&tmp);
                            Err(format!("commit unpacked bundle: {e}"))
                        }
                    }
                })
                .await
                .unwrap_or_else(|e| Err(e.to_string()))
            })
            .await;
        unpacked.clone().map(|d| d.join(rel)).map_err(Error::Failed)
    }

    pub(crate) fn hold(self: &Arc<Self>, dir: PathBuf) -> Held {
        *self.used.lock().unwrap().entry(dir.clone()).or_default() += 1;
        Held(self.clone(), dir)
    }

    pub(crate) fn gc(&self) -> Vec<PathBuf> {
        let stem = |p: &Path| p.to_string_lossy().trim_end_matches(".tar.zst").to_owned();
        let used: BTreeSet<String> = self.used.lock().unwrap().keys().map(|p| stem(p)).collect();
        let mut gone = vec![];
        for kind in ["envs", "bundles"] {
            let entries = std::fs::read_dir(self.dir.join(kind)).into_iter().flatten().flatten();
            for path in entries.map(|e| e.path()).filter(|p| !staged(p)) {
                if !used.iter().any(|u| Path::new(u).starts_with(stem(&path))) {
                    let ok = if path.is_dir() {
                        std::fs::remove_dir_all(&path)
                    } else {
                        std::fs::remove_file(&path)
                    };
                    gone.extend(ok.ok().map(|()| path));
                }
            }
        }
        self.builds.lock().unwrap().retain(|_, cell| cell.get().is_none());
        gone
    }
}

fn staged(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let pid = name.rsplit('.').next().and_then(|p| p.parse::<u32>().ok());
    name.starts_with('.') && pid.is_some_and(|p| Path::new(&format!("/proc/{p}")).exists())
}

pub(crate) struct Held(Arc<Envs>, PathBuf);

impl Drop for Held {
    fn drop(&mut self) {
        let mut used = self.0.used.lock().unwrap();
        if let Some(n) = used.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                used.remove(&self.1);
            }
        }
    }
}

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

fn build(project: &Path, client: &str, root: &Path, target: &Path) -> Result<PathBuf> {
    if target.join("bin/python").exists() {
        return Ok(target.to_owned());
    }
    let (tmp, what) = (staging(target)?, format!("env {}", project.display()));
    let built = (|| {
        let (exe, paths) = launcher(client)?;
        let pin_py = !project.join(".python-version").exists()
            && !std::fs::read_to_string(project.join("pyproject.toml"))
                .is_ok_and(|s| s.contains("requires-python"));
        let mut sync = Command::new("uv");
        sync.args(["sync", "--frozen", "--no-install-project"]);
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
        if !pin_py {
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

fn staging(target: &Path) -> Result<PathBuf> {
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

#[cfg(test)]
#[path = "tests/env.rs"]
mod tests;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Guard {
    #[default]
    Inherit,
    Node {
        ops: Option<Vec<String>>,
        env: Option<Vec<String>>,
    },
}

const CREDENTIALS: [&str; 6] = ["AWS_", "AZURE_", "GOOGLE_", "FG_STORE", "FG_TOKEN", "FG_SEAL_KEY"];
const BASE: &str = "PATH HOME USER LOGNAME SHELL LANG LC_ TERM TMPDIR TZ XDG_ UV_ PYTHON VIRTUAL_ENV CUDA_ LD_LIBRARY_PATH FG_";

impl Guard {
    pub fn node(policy: Option<&str>) -> Result<Guard> {
        let Some(text) = policy else { return Ok(Guard::Node { ops: None, env: None }) };
        let bad = || {
            Error::Invalid(format!(
                "node policy {text:?}: give {{\"ops\": [...], \"env\": [...]}} of strings"
            ))
        };
        let json: serde_json::Value = serde_json::from_str(text).map_err(|_| bad())?;
        let list =
            |k: &str| json.get(k).map(|v| serde_json::from_value(v.clone()).map_err(|_| bad())).transpose();
        Ok(Guard::Node { ops: list("ops")?, env: list("env")? })
    }

    pub(crate) fn admit(&self, name: &str, op_key: &Key) -> Result<()> {
        let Guard::Node { ops: Some(ops), .. } = self else { return Ok(()) };
        let v = format!("{name}@{op_key}");
        if ops.iter().any(|o| *o == name || *o == v) {
            return Ok(());
        }
        Err(Error::Failed(format!("op {name}: this host's node policy does not list it")))
    }

    pub(crate) fn hidden(&self) -> Vec<String> {
        let Guard::Node { env, .. } = self else { return vec![] };
        let hide = |k: &str| {
            let base = BASE.split(' ').any(|b| k.starts_with(b));
            CREDENTIALS.iter().any(|c| k.starts_with(c))
                || env.as_ref().is_some_and(|e| !base && !e.iter().any(|v| v == k))
        };
        std::env::vars_os().filter_map(|(k, _)| k.into_string().ok()).filter(|k| hide(k)).collect()
    }
}
