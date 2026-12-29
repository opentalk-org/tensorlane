//! Worker processes of the operations. An operator keeps its idle processes, so it is kept as well.
use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use tl_core::{Hash, Map, Result, digest, invalid};
use tl_engine::SecretGrants;
use tl_graph::{OpKind, OpNode, Runtime};
use tl_worker::{AdmissionBudget, FrameMode, Launch, ProcessConfig, Secret, SubprocessOp};

use super::capacity::{memory, scratch, timeout};
use crate::build;
use crate::source::{Catalog, Tree, blocking};

const OPERATORS: usize = 64;
/// What a process sees of this environment. The rest could have credentials.
const PASSED: [&str; 4] = ["LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES", "NVIDIA_VISIBLE_DEVICES", "TZDIR"];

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

fn environment(interpreter: Option<&Path>) -> Map<String, String> {
    let bin = interpreter.and_then(Path::parent).map(|dir| dir.display().to_string());
    let path = bin.into_iter().chain(["/usr/local/bin:/usr/bin:/bin".into()]).collect::<Vec<_>>().join(":");
    let passed = PASSED.iter().filter_map(|name| Some(((*name).to_owned(), std::env::var(name).ok()?)));
    passed.chain([("PATH".to_owned(), path)]).collect()
}

/// Build whatever the operation needs before its first process starts.
fn launch(op: &OpNode, tree: &Tree) -> Result<Launch> {
    let OpKind::Compute { runtime, call, .. } = &op.kind else {
        return Err(invalid("only a compute operation runs in a process"));
    };
    let mut launch = match runtime {
        Runtime::Python => Launch::python(build::python::interpreter(&tree.dir)?, &tree.dir),
        Runtime::Rust => Launch::rust(build::binary(tree, &call.file, &call.symbol)?, &tree.dir),
    };
    let interpreter = matches!(runtime, Runtime::Python).then(|| launch.program.clone());
    launch.env = environment(interpreter.as_deref());
    Ok(launch)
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

pub fn create(
    op: Arc<OpNode>,
    tree: &Tree,
    secrets: &SecretGrants,
    total: &AdmissionBudget,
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
        launch: launch(&op, tree)?,
        secrets: secrets.iter().map(secret).collect(),
        memory_bytes: memory(&op.hints)?,
        scratch_bytes: scratch(&op.hints, total)?,
        timeout: timeout(&op.hints)?,
        frames: FrameMode::Memfd,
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
        let (secrets, total) = (secrets.clone(), self.total);
        let made = Arc::new(blocking(move || create(op, &tree, &secrets, &total)).await?);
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
    use super::logged;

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
