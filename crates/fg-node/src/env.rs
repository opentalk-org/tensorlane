//! Worker environments and bundles (core-model §5, workers.md). Workers are plain processes. A
//! worker's `env` is a project directory with a `uv.lock`; the node builds one uv environment per
//! lockfile digest under `<dir>/envs/<digest>`, once per machine: every node process on the machine
//! shares the directory and uv's package cache, a build goes to a temporary directory and is
//! renamed into place, and concurrent requests for one digest share one build. `env=None` runs the
//! launcher's own interpreter (the client lock). `docker://` envs are refused: Docker only packages
//! `fg node` itself. A job's bundle (contracts §6) is read from the store once per hash into
//! `<dir>/bundles/<hash>.tar.zst`, which each call names (`Call.bundle`); the worker unpacks it once into
//! `<dir>/bundles/<hash>/`. `gc` removes bundles and envs nothing holds, never a live process's
//! staging entry (`.<name>.<pid>`).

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

/// The tail of a failed command's stderr kept in its error.
const STDERR_TAIL: usize = 2000;

/// Where a worker's interpreter comes from.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum EnvSpec {
    /// The launcher's own interpreter.
    Client,
    /// A project directory with `pyproject.toml` and `uv.lock`.
    Dir(PathBuf),
}

impl EnvSpec {
    /// A `WorkerDef.env` value.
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

/// How one op's workers start: the interpreter (the launcher's when `None`), extra variables, the
/// node's variables they do not inherit (`Guard::hidden`), the `memory=` limit the monitor
/// enforces (0: none) and the worker definition's name.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub(crate) struct Launch {
    /// The op the process serves (`fg.workers.ops` of a worker with no definition: an actor,
    /// or an implicit `profile=` worker, which is named after it).
    pub op: Option<String>,
    pub python: Option<PathBuf>,
    pub vars: Vec<(String, String)>,
    pub hidden: Vec<String>,
    pub memory: u64,
    pub name: Option<String>,
}

/// The worker definition that runs `op`: an op listing beats a graph listing, and equal listings
/// go by worker name; equally narrow ones with different envs fail.
pub(crate) fn select<'a>(defs: &'a [WorkerDef], op: &str) -> Result<Option<&'a WorkerDef>> {
    let narrowness = |d: &WorkerDef| {
        let listed = d.ops.iter().filter(|l| l.op == op);
        listed.map(|l| l.graph.is_some() as u8).min()
    };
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

/// A `memory=` value such as "4GB" or "512MiB" in bytes (powers of 1024).
pub(crate) fn bytes(memory: &str) -> Result<u64> {
    let text = memory.trim().to_ascii_uppercase();
    let split = text.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(text.len());
    let (n, unit) = text.split_at(split);
    let shift = match unit.trim().trim_end_matches("IB").trim_end_matches('B') {
        "" => 0,
        "K" => 10,
        "M" => 20,
        "G" => 30,
        "T" => 40,
        _ => return Err(Error::Invalid(format!("memory {memory:?}: expected a size such as 4GB"))),
    };
    let n: f64 = n.parse().map_err(|_| Error::Invalid(format!("memory {memory:?}: not a size")))?;
    Ok((n * (1u64 << shift) as f64) as u64)
}

type Built = Arc<OnceCell<std::result::Result<PathBuf, String>>>;

/// The machine's environments and bundles under one directory.
pub(crate) struct Envs {
    dir: PathBuf,
    builds: Mutex<BTreeMap<String, Built>>,
    /// Env and bundle directories a running lease uses; `gc` keeps them.
    used: Mutex<BTreeMap<PathBuf, usize>>,
}

impl Envs {
    pub(crate) fn new(dir: &Path) -> Envs {
        Envs { dir: dir.to_owned(), builds: Mutex::default(), used: Mutex::default() }
    }

    /// The interpreter of `spec`, building its environment on first use; `client` is the
    /// launcher's interpreter.
    pub(crate) async fn python(&self, spec: &EnvSpec, client: &str) -> Result<PathBuf> {
        let EnvSpec::Dir(project) = spec else { return Ok(PathBuf::from(client)) };
        let lock = std::fs::read(project.join("uv.lock"))
            .map_err(|e| Error::Invalid(format!("env {}: no uv.lock: {e}", project.display())))?;
        let digest = Key::derive(Domain::Cell, &[b"uv.lock", &lock]).to_string();
        let target = self.dir.join("envs").join(&digest);
        let cell = self.builds.lock().unwrap().entry(digest).or_default().clone();
        let (project, at, client, root) =
            (project.clone(), target.clone(), client.to_owned(), self.dir.clone());
        let built = cell
            .get_or_init(|| async move {
                let build = move || build(&project, &client, &root, &at).map_err(|e| e.to_string());
                tokio::task::spawn_blocking(build).await.unwrap_or_else(|e| Err(e.to_string()))
            })
            .await;
        built.clone().map(|env| env.join("bin/python")).map_err(Error::Failed)
    }

    /// The bundle blob `hash` (stored at `at`, or the `carried` bytes) as a local file, read once
    /// per hash and checked.
    pub(crate) async fn bundle(
        &self,
        store: &Store,
        hash: &str,
        at: [u8; 16],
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
            let bytes = match carried {
                Some(b) => b.0.clone().into(),
                None => fg_store::blobs::read(store, blob_span(&at), 0..u64::MAX)
                    .await
                    .map_err(|e| e.to_string())?,
            };
            if fg_store::blobs::hash(&bytes) != hash {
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
            self.builds.lock().unwrap().remove(&format!("bundle:{hash}")); // the next lease retries
        }
        got
    }

    /// Holds `dir` against `gc` until the returned guard drops.
    pub(crate) fn hold(self: &Arc<Self>, dir: PathBuf) -> Held {
        *self.used.lock().unwrap().entry(dir.clone()).or_default() += 1;
        Held(self.clone(), dir)
    }

    /// Removes env and bundle directories no running lease holds, and failed builds' leftovers;
    /// returns the removed paths.
    pub(crate) fn gc(&self) -> Vec<PathBuf> {
        // A bundle's tar and its unpacked directory share the name before `.tar.zst`.
        let stem = |p: &Path| p.to_string_lossy().trim_end_matches(".tar.zst").to_owned();
        let used: BTreeSet<String> = self.used.lock().unwrap().keys().map(|p| stem(p)).collect();
        let mut gone = vec![];
        for kind in ["envs", "bundles"] {
            let entries = std::fs::read_dir(self.dir.join(kind)).into_iter().flatten().flatten();
            for path in entries.map(|e| e.path()).filter(|p| !staged(p)) {
                if used.iter().any(|u| Path::new(u).starts_with(stem(&path))) {
                    continue;
                }
                let removed = match path.is_dir() {
                    true => std::fs::remove_dir_all(&path),
                    false => std::fs::remove_file(&path),
                };
                gone.extend(removed.ok().map(|()| path));
            }
        }
        self.builds.lock().unwrap().retain(|_, cell| cell.get().is_none()); // builds still running
        gone
    }
}

/// The bundle a lease's workers load and where it is stored; a bundle with no location fails.
pub(crate) fn placed(env: &fg_model::wire::Env) -> Result<Option<(&str, [u8; 16])>> {
    match (&env.bundle, env.bundle_at) {
        (None, _) => Ok(None),
        (Some(hash), Some(at)) => Ok(Some((hash, at))),
        (Some(hash), None) => {
            Err(Error::Invalid(format!("the lease names bundle {hash} but not where it is")))
        }
    }
}

/// A staging entry `.<name>.<pid>` of a process still running.
fn staged(path: &Path) -> bool {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let pid = name.rsplit('.').next().and_then(|p| p.parse::<u32>().ok());
    name.starts_with('.') && pid.is_some_and(|p| Path::new(&format!("/proc/{p}")).exists())
}

/// An env or bundle directory in use.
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

/// Python that prints the launcher's interpreter path, where its `fieldgraph` package lives, then
/// its requirements. uv gets the path, not the launcher's name: given `python3`, uv's own lookup
/// may pick another interpreter (one whose wheels do not load) when HOME hides its managed ones.
const FIELDGRAPH: &str = "import importlib.metadata as m, os, sys, fieldgraph as f\n\
print(sys.executable)\n\
print(os.path.dirname(os.path.dirname(f.__file__)))\n\
print(*(r for r in m.requires('fieldgraph') or [] if 'extra ==' not in r), sep='\\n')";

/// Builds `project`'s locked env at `target` on the launcher's Python (`client`), unless another
/// process built it already. The worker runtime joins it: fieldgraph's requirements are installed
/// and a `.pth` names a directory holding only the `fieldgraph` package, so none of the
/// launcher's other packages leak in.
fn build(project: &Path, client: &str, root: &Path, target: &Path) -> Result<PathBuf> {
    if target.join("bin/python").exists() {
        return Ok(target.to_owned());
    }
    let tmp = staging(target)?;
    let what = format!("env {}", project.display());
    let python = tmp.join("bin/python");
    let built = (|| {
        let found = run(Command::new(client).args(["-c", FIELDGRAPH]), "the launcher's fieldgraph")?;
        let mut lines = found.lines();
        let (exe, home) = (lines.next().unwrap_or_default(), PathBuf::from(lines.next().unwrap_or_default()));
        let mut sync = Command::new("uv");
        sync.args(["sync", "--frozen", "--no-install-project", "--python", exe, "--project"]);
        run(sync.arg(project).env("UV_PROJECT_ENVIRONMENT", &tmp), &what)?;
        run(Command::new("uv").args(["pip", "install", "--python"]).arg(&python).args(lines), &what)?;
        let lib = root.join("fglib");
        let staged = lib.join(format!(".fieldgraph.{}", std::process::id()));
        let io = |e: std::io::Error| Error::Failed(format!("{what}: {e}"));
        std::fs::create_dir_all(&lib).map_err(io)?;
        drop(std::fs::remove_file(&staged));
        std::os::unix::fs::symlink(home.join("fieldgraph"), &staged).map_err(io)?;
        std::fs::rename(&staged, lib.join("fieldgraph")).map_err(io)?;
        let site = "import sysconfig; print(sysconfig.get_paths()['purelib'])";
        let site = run(Command::new(&python).args(["-c", site]), &what)?;
        std::fs::write(Path::new(site.trim()).join("_fieldgraph.pth"), lib.as_os_str().as_encoded_bytes())
            .map_err(io)
    })();
    if let Err(e) = built {
        drop(std::fs::remove_dir_all(&tmp));
        return Err(e);
    }
    match std::fs::rename(&tmp, target) {
        Err(_) if target.is_dir() => drop(std::fs::remove_dir_all(&tmp)),
        done => done.map_err(|e| Error::Failed(format!("{what}: {e}")))?,
    }
    Ok(target.to_owned())
}

/// A fresh staging directory beside `target`.
fn staging(target: &Path) -> Result<PathBuf> {
    let parent = target.parent().expect("under the node directory");
    std::fs::create_dir_all(parent).map_err(|e| Error::Failed(format!("{}: {e}", parent.display())))?;
    let name = target.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let tmp = parent.join(format!(".{name}.{}", std::process::id()));
    drop(std::fs::remove_dir_all(&tmp));
    std::fs::create_dir(&tmp).map_err(|e| Error::Failed(format!("{}: {e}", tmp.display())))?;
    Ok(tmp)
}

/// Runs `cmd`; its stdout, or an error naming `what` with the tail of its stderr.
fn run(cmd: &mut Command, what: &str) -> Result<String> {
    let out = cmd.output().map_err(|e| Error::Failed(format!("{what} failed: {e}")))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let tail = err[err.floor_char_boundary(err.len().saturating_sub(STDERR_TAIL))..].trim();
        return Err(Error::Failed(format!("{what} failed: {tail}")));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// The dependencies worker environments need.
pub(crate) fn check() -> Vec<String> {
    let found = |cmd: &str| Command::new(cmd).arg("--version").output().is_ok_and(|o| o.status.success());
    let mut missing = vec![];
    if !found("uv") {
        missing.push("uv: not found on PATH; worker environments are built with uv".into());
    }
    missing
}

#[cfg(test)]
#[path = "tests/env.rs"]
mod tests;

/// What a node's workers may run and see.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Guard {
    /// Workers inherit the node's environment: an embedded node runs in the user's own process.
    #[default]
    Inherit,
    /// A cluster node: workers never see its store credentials (`CREDENTIALS`); under a policy
    /// they run only its ops (`name` or `name@op_key`) and see only its variables beyond `BASE`.
    Node { ops: Option<Vec<String>>, env: Option<Vec<String>> },
}

/// Variable prefixes a cluster node's workers never inherit.
/// (`FG_CA` names a public certificate: workers that dial an actor trust it.)
const CREDENTIALS: [&str; 6] = ["AWS_", "AZURE_", "GOOGLE_", "FG_STORE", "FG_TOKEN", "FG_SEAL_KEY"];

/// Variable prefixes a policy always passes: what runs a process, its interpreter and devices.
const BASE: [&str; 17] = [
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "LANG",
    "LC_",
    "TERM",
    "TMPDIR",
    "TZ",
    "XDG_",
    "UV_",
    "PYTHON",
    "VIRTUAL_ENV",
    "CUDA_",
    "LD_LIBRARY_PATH",
    "FG_",
];

impl Guard {
    /// A cluster node's guard under `policy`, JSON `{"ops": [...], "env": [...]}` of strings.
    pub fn node(policy: Option<&str>) -> Result<Guard> {
        let Some(text) = policy else { return Ok(Guard::Node { ops: None, env: None }) };
        let bad = || {
            Error::Invalid(format!(
                "node policy {text:?}: give {{\"ops\": [...], \"env\": [...]}} of strings"
            ))
        };
        let json: serde_json::Value = serde_json::from_str(text).map_err(|_| bad())?;
        let list = |k: &str| match json.get(k) {
            None => Ok(None),
            Some(v) => serde_json::from_value::<Vec<String>>(v.clone()).map(Some).map_err(|_| bad()),
        };
        Ok(Guard::Node { ops: list("ops")?, env: list("env")? })
    }

    /// Fails an op the policy does not list.
    pub(crate) fn admit(&self, name: &str, op_key: &Key) -> Result<()> {
        let Guard::Node { ops: Some(ops), .. } = self else { return Ok(()) };
        let versioned = format!("{name}@{op_key}");
        match ops.iter().any(|o| *o == name || *o == versioned) {
            true => Ok(()),
            false => Err(Error::Failed(format!("op {name}: this host's node policy does not list it"))),
        }
    }

    /// The node's variables its workers must not inherit.
    pub(crate) fn hidden(&self) -> Vec<String> {
        let Guard::Node { env, .. } = self else { return vec![] };
        let hide = |k: &str| {
            let base = BASE.iter().any(|b| k.starts_with(b));
            CREDENTIALS.iter().any(|c| k.starts_with(c))
                || env.as_ref().is_some_and(|e| !base && !e.iter().any(|v| v == k))
        };
        std::env::vars_os().filter_map(|(k, _)| k.into_string().ok()).filter(|k| hide(k)).collect()
    }
}
