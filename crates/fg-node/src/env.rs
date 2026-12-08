//! Worker uv environments, bundles, and node `Guard` policy (core-model §5).

pub(crate) use crate::env_uv::check;
use crate::env_uv::{build, staging};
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
            let dir = self.dir.join("bundles").join(hash);
            if !dir.is_dir()
                && let Ok(st) = staging(&dir)
            {
                if extract_tar_zst(&bytes, &st).is_ok() {
                    if std::fs::rename(&st, &dir).is_err() {
                        let _ = std::fs::remove_dir_all(&st);
                    }
                } else {
                    let _ = std::fs::remove_dir_all(&st);
                }
            }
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
        let target = self.dir.join("bundles").join(stem);
        let cell = self.builds.lock().unwrap().entry(format!("unpack:{stem}")).or_default().clone();
        let (tar_path, dst) = (bundle_tar.to_path_buf(), target.clone());
        let unpacked = cell
            .get_or_init(|| async move {
                tokio::task::spawn_blocking(move || {
                    if dst.is_dir() {
                        return Ok(dst);
                    }
                    let tmp = staging(&dst).map_err(|e| e.to_string())?;
                    let fast = std::fs::read(&tar_path).ok().and_then(|b| extract_tar_zst(&b, &tmp).ok());
                    if fast.is_none() {
                        let _ = std::fs::remove_dir_all(&tmp);
                        let _ = std::fs::create_dir_all(&tmp);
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
const BASE: &str = "PATH HOME USER LOGNAME SHELL LANG LC_ TERM TMPDIR TZ XDG_ UV_ PYTHON VIRTUAL_ENV CUDA_ LD_LIBRARY_PATH NIX_LD NIX_LD_ FG_";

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

fn extract_tar_zst(zst: &[u8], dst: &Path) -> std::result::Result<(), String> {
    let raw = zstd::bulk::decompress(zst, 64 << 20).map_err(|e| e.to_string())?;
    let mut off = 0usize;
    while off + 512 <= raw.len() {
        let hdr = &raw[off..off + 512];
        if hdr.iter().all(|&b| b == 0) {
            break;
        }
        fn cstr(s: &[u8]) -> std::result::Result<&str, String> {
            let end = s.iter().position(|&b| b == 0).unwrap_or(s.len());
            std::str::from_utf8(&s[..end]).map_err(|e| e.to_string())
        }
        let (name, prefix) = (cstr(&hdr[..100])?, cstr(&hdr[345..500])?);
        let rel = if prefix.is_empty() { name.to_owned() } else { format!("{prefix}/{name}") };
        let rel = rel.trim_start_matches("./");
        let sz_s = cstr(&hdr[124..136])?.trim_matches(|c: char| c == ' ' || c == '\0');
        let size = usize::from_str_radix(sz_s, 8).map_err(|e| e.to_string())?;
        let kind = hdr[156];
        off += 512;
        if off + size > raw.len() || rel.starts_with('/') || rel.split('/').any(|p| p == "..") {
            return Err("invalid tar member".into());
        }
        if !rel.is_empty() {
            let out = dst.join(rel);
            match kind {
                b'5' => std::fs::create_dir_all(&out).map_err(|e| e.to_string())?,
                b'0' | 0 => {
                    if let Some(p) = out.parent() {
                        std::fs::create_dir_all(p).map_err(|e| e.to_string())?;
                    }
                    std::fs::write(&out, &raw[off..off + size]).map_err(|e| e.to_string())?;
                }
                _ => return Err("unsupported tar entry".into()),
            }
        }
        off += size.div_ceil(512) * 512;
    }
    Ok(())
}
