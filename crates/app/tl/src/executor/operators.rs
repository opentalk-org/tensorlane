//! Worker processes of the operations. An operator keeps its idle processes, so it is kept as well.
use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use tl_core::{Hash, Map, Result, digest, invalid};
use tl_engine::{ProjectStore, SecretGrants};
use tl_graph::{OpKind, OpNode, Runtime};
use tl_worker::{AdmissionBudget, FrameMode, Launch, ProcessConfig, Secret, SubprocessOp};

use super::capacity::{memory, scratch, timeout};
use crate::build::{self, system::SystemEnv};
use crate::source::{Catalog, Tree, blocking};

const OPERATORS: usize = 64;
/// Where the loader of this system looks for libraries first.
#[cfg(target_os = "macos")]
const LIBRARY_PATH: &str = "DYLD_LIBRARY_PATH";
#[cfg(not(target_os = "macos"))]
const LIBRARY_PATH: &str = "LD_LIBRARY_PATH";
/// What a process sees of this environment. The rest could have credentials.
const PASSED: [&str; 4] = [LIBRARY_PATH, "CUDA_VISIBLE_DEVICES", "NVIDIA_VISIBLE_DEVICES", "TZDIR"];

pub struct Operators {
    pub catalog: Arc<Catalog>,
    /// What this node has.
    pub total: AdmissionBudget,
    /// The latest last.
    known: Mutex<VecDeque<(Hash, Arc<SubprocessOp>)>>,
}

/// Everything that changes what a process does or may use.
fn key(op: &OpNode, tree: &Tree, secrets: &SecretGrants) -> Result<Hash> {
    let op = serde_json::to_vec(op).map_err(tl_core::runtime)?;
    let mut parts = vec![op, tree.dir.as_os_str().as_encoded_bytes().to_vec()];
    for (name, grant) in secrets {
        parts.push(name.clone().into_bytes());
        parts.push(grant.version.clone().into_bytes());
        // A value that was replaced and set back may have an old version again.
        parts.push(digest("tl-secret", [grant.value()]).into());
        parts.push(
            grant.checkpoint_key().map(|key| digest("tl-key", [key.bytes()])).unwrap_or_default().into(),
        );
    }
    Ok(digest("tl-operator", parts))
}

/// Programs of the project come before those of its system environment, and both before those of this machine.
/// Without an interpreter this is for an executable, which has to find the libraries that it was linked with.
fn environment(interpreter: Option<&Path>, system: Option<&SystemEnv>) -> Map<String, String> {
    let bins = [interpreter.and_then(Path::parent).map(Path::to_owned), system.map(SystemEnv::bin_dir)];
    let bins = bins.into_iter().flatten().map(|dir| dir.display().to_string());
    let path = bins.chain(["/usr/local/bin:/usr/bin:/bin".into()]).collect::<Vec<_>>().join(":");
    let passed = PASSED.iter().filter_map(|name| Some(((*name).to_owned(), std::env::var(name).ok()?)));
    let mut all: Map<_, _> = passed.chain([("PATH".to_owned(), path)]).collect();
    if let Some(system) = system.filter(|_| interpreter.is_none()) {
        let here = all.remove(LIBRARY_PATH).filter(|here| !here.is_empty());
        let libraries = [system.prefix.join("lib").display().to_string()].into_iter().chain(here);
        all.insert(LIBRARY_PATH.to_owned(), libraries.collect::<Vec<_>>().join(":"));
    }
    all
}

/// Build whatever the operation needs before its first process starts, or get it from `store`.
async fn launch(op: &OpNode, tree: &Arc<Tree>, store: &ProjectStore) -> Result<Launch> {
    let OpKind::Compute { runtime, call, .. } = &op.kind else {
        return Err(invalid("only a compute operation runs in a process"));
    };
    let (dir, python) = (tree.dir.clone(), matches!(runtime, Runtime::Python));
    let (system, interpreter) = blocking(move || {
        let interpreter = python.then(|| build::python::interpreter(&dir)).transpose()?;
        Ok((build::system::environment(&dir)?, interpreter))
    })
    .await?;
    let system = system.as_ref();
    let env = environment(interpreter.as_deref(), system);
    let launch = match interpreter {
        Some(interpreter) => Launch::python(interpreter, &tree.dir),
        None => {
            let binary = build::rust::resolve(tree, &call.file, &call.symbol, Some(store), system).await?;
            Launch::rust(binary, &tree.dir)
        }
    };
    Ok(Launch { env, ..launch })
}

/// Whether a node with this `TL_WORKER_LOGS` keeps what an operation prints. A value that means nothing is no
/// permission to keep it.
fn logged(setting: Option<&str>, secrets: bool) -> Result<bool> {
    match setting {
        None | Some("" | "1") => Ok(true),
        Some("0") => Ok(false),
        Some("nosecrets") => Ok(!secrets),
        Some(other) => Err(invalid(format!("TL_WORKER_LOGS is 1, 0 or nosecrets, not {other:?}"))),
    }
}

pub async fn create(
    op: Arc<OpNode>,
    tree: &Arc<Tree>,
    secrets: &SecretGrants,
    total: &AdmissionBudget,
    store: &ProjectStore,
) -> Result<SubprocessOp> {
    let secret = |(name, grant): (&String, &tl_engine::SecretGrant)| {
        let value = Secret::new(grant.value());
        let value = match grant.checkpoint_key() {
            Some(key) => value.with_checkpoint_key(*key.bytes()),
            None => value,
        };
        (name.clone(), value)
    };
    let setting = std::env::var_os("TL_WORKER_LOGS").map(|value| value.to_string_lossy().into_owned());
    SubprocessOp::new(ProcessConfig {
        launch: launch(&op, tree, store).await?,
        secrets: secrets.iter().map(secret).collect(),
        memory_bytes: memory(&op.hints)?,
        scratch_bytes: scratch(&op.hints, total)?,
        timeout: timeout(&op.hints)?,
        frames: FrameMode::default(),
        logs: logged(setting.as_deref(), !op.secret_names().is_empty())?,
        operation: op,
    })
}

impl Operators {
    pub fn new(catalog: Arc<Catalog>, total: AdmissionBudget) -> Self {
        Self { catalog, total, known: Mutex::default() }
    }

    pub async fn get(&self, run: &str, op: Arc<OpNode>, secrets: &SecretGrants) -> Result<Arc<SubprocessOp>> {
        let tree = self.catalog.operation(run, &op.op_hash).await?;
        let key = key(&op, &tree, secrets)?;
        if let Some(found) = self.find(&key) {
            return Ok(found);
        }
        let made = Arc::new(create(op, &tree, secrets, &self.total, self.catalog.store()).await?);
        // Another unit may have been faster. All of them share its processes then.
        if let Some(found) = self.find(&key) {
            return Ok(found);
        }
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        known.push_back((key, made.clone()));
        if known.len() > OPERATORS {
            known.pop_front();
        }
        Ok(made)
    }

    fn find(&self, key: &str) -> Option<Arc<SubprocessOp>> {
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let at = known.iter().position(|(known, _)| known == key)?;
        let found = known.remove(at)?;
        known.push_back(found.clone());
        Some(found.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tools_of_the_system_environment_come_before_those_of_this_machine() {
        let system = SystemEnv { key: "k".into(), prefix: "/sys".into() };
        let usual = "/usr/local/bin:/usr/bin:/bin";
        let path = |interpreter: Option<&str>, system| {
            let env = environment(interpreter.map(Path::new), system);
            // Cargo sets others for tests. They stand for what could be a secret.
            assert!(env.keys().all(|name| name == "PATH" || PASSED.contains(&name.as_str())), "{env:?}");
            (env["PATH"].clone(), env.get(LIBRARY_PATH).cloned())
        };
        let here = std::env::var(LIBRARY_PATH).ok();
        assert_eq!(path(None, None), (usual.into(), here.clone()));
        assert_eq!(path(Some("/venv/bin/python"), None), (format!("/venv/bin:{usual}"), here.clone()));
        let python = path(Some("/venv/bin/python"), Some(&system));
        assert_eq!(python, (format!("/venv/bin:/sys/bin:{usual}"), here));
        let (rust, libraries) = path(None, Some(&system));
        assert_eq!(rust, format!("/sys/bin:{usual}"));
        assert!(libraries.unwrap().split(':').next() == Some("/sys/lib"));
    }

    #[test]
    fn an_executable_finds_the_libraries_of_its_system_environment() {
        let system = SystemEnv { key: "k".into(), prefix: "/sys".into() };
        let name = if cfg!(target_os = "macos") { "DYLD_LIBRARY_PATH" } else { "LD_LIBRARY_PATH" };
        assert!(LIBRARY_PATH == name && PASSED.contains(&name));
        let expected = match std::env::var(name) {
            Ok(here) if !here.is_empty() => format!("/sys/lib:{here}"),
            _ => "/sys/lib".to_owned(),
        };
        assert_eq!(environment(None, Some(&system))[name], expected);
    }

    #[test]
    fn logs_are_on_unless_turned_off() {
        for secrets in [false, true] {
            for (setting, kept) in [(None, true), (Some("1"), true), (Some("0"), false)] {
                assert_eq!(logged(setting, secrets), Ok(kept), "{setting:?}");
            }
            assert_eq!(logged(Some("nosecrets"), secrets), Ok(!secrets));
            assert!(logged(Some("no-secrets"), secrets).is_err(), "a typo keeps nothing");
        }
    }
}
