use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use fg_core::{Error, Result};
use fg_protocol::{GraphSpec, JobPlan, WorkerSpec};
use serde::{Deserialize, Serialize};

/// What a host accepts (`fg node --policy FILE`, `fg token create --node --policy FILE`):
///
/// ```json
/// {"ops": {"train": ["<op key>"], "decode": []}, "envs": [null, "envs/hf"], "variables": ["HF_TOKEN"]}
/// ```
///
/// `ops` maps op names to the op keys accepted for them; an empty list accepts any version
/// of that op. `envs` lists the `p.worker(env=...)` values accepted; `null` is `env=None`.
/// `variables` names the variables of the node's environment its workers get.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub ops: BTreeMap<String, BTreeSet<String>>,
    #[serde(default)]
    pub envs: BTreeSet<Option<String>>,
    #[serde(default)]
    pub variables: BTreeSet<String>,
}

impl Policy {
    pub fn load(path: &Path) -> Result<Policy> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| Error::Definition(format!("policy {}: {e}", path.display())))?;
        serde_json::from_str(&text)
            .map_err(|e| Error::Definition(format!("policy {}: {e}", path.display())))
    }

    /// Why this host rejects op `name` at version `op_key`, if it does.
    pub fn rejects_op(&self, name: &str, op_key: &str) -> Option<String> {
        match self.ops.get(name) {
            None => Some(format!("op {name:?} is not in the host policy")),
            Some(keys) if !keys.is_empty() && !keys.contains(op_key) => Some(format!(
                "op {name:?} at key {} is not a version the host policy accepts",
                &op_key[..op_key.len().min(12)]
            )),
            Some(_) => None,
        }
    }

    /// Why this host rejects a worker `env`, if it does.
    pub fn rejects_env(&self, env: Option<&str>) -> Option<String> {
        (!self.envs.contains(&env.map(str::to_string)))
            .then(|| format!("env {env:?} is not in the host policy"))
    }
}

/// Why a node's host policy rejects a worker of `plan`, if it does.
pub fn policy_rejects(
    policy: &Option<Policy>,
    spec: &WorkerSpec,
    plan: &JobPlan,
    // plan gap: `JobPlan` no longer holds the graph (the lease carries it by `graph_hash`),
    // so the op keys come from the job's `GraphSpec`, passed beside the plan.
    graph: &GraphSpec,
) -> Option<String> {
    let _ = plan;
    let p = policy.as_ref()?;
    if let Some(r) = p.rejects_env(spec.env.as_deref()) {
        return Some(r);
    }
    spec.ops.iter().find_map(|op| {
        let key = graph.op(op).map(|o| o.op_key.to_hex()).unwrap_or_default();
        p.rejects_op(op, &key)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ops_by_name_and_key_and_envs() {
        let p: Policy = serde_json::from_str(
            r#"{"ops": {"train": ["aaaa"], "decode": []}, "envs": [null, "envs/hf"]}"#,
        )
        .unwrap();
        assert!(p.rejects_op("train", "aaaa").is_none());
        assert!(p.rejects_op("train", "bbbb").unwrap().contains("version"));
        assert!(p.rejects_op("decode", "anything").is_none());
        assert!(p.rejects_op("other", "aaaa").is_some());
        assert!(p.rejects_env(None).is_none());
        assert!(p.rejects_env(Some("envs/hf")).is_none());
        assert!(p.rejects_env(Some("envs/x")).is_some());
    }

    #[test]
    fn unknown_fields_fail_loudly() {
        assert!(serde_json::from_str::<Policy>(r#"{"ops": {}, "op_names": []}"#).is_err());
    }
}
