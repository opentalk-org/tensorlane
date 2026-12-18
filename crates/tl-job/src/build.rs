//! Logical standalone build identity. The builder additionally keys the local
//! executable by its toolchain, target, SDK, platform and transport.
use serde::{Deserialize, Serialize};
use tl_core::{Digest, Hash, Map, Result, invalid, repo_path};
use tl_graph::{CallSpec, OpKind, Runtime};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RustSource {
    pub entry: String,
    pub wrapper: String,
    pub inputs: Map<String, Hash>,
}

impl RustSource {
    pub const ABI: &'static str = "rs-worker-arrow-v2";

    /// Standalone Rust modules needed by this assignment. A loop executes
    /// its immediate operations under the outer lease.
    pub fn calls(kind: &OpKind) -> impl Iterator<Item = &CallSpec> {
        let body = match kind {
            OpKind::Loop { body, .. } => Some(&body.nodes),
            _ => None,
        };
        std::iter::once(kind)
            .chain(body.into_iter().flat_map(|nodes| nodes.values().map(|op| &op.kind)))
            .filter_map(|kind| match kind {
                OpKind::Compute { runtime: Runtime::Rust, call, .. } => Some(call.as_ref()),
                _ => None,
            })
    }

    pub fn key(&self) -> Result<Hash> {
        if self.wrapper.is_empty() || !self.inputs.contains_key(&self.entry) || !self.entry.ends_with(".rs") {
            return Err(invalid("missing Rust operator or wrapper"));
        }
        let mut key = Digest::new(Self::ABI);
        key.add(self.entry.as_bytes());
        key.add(self.wrapper.as_bytes());
        for (path, hash) in &self.inputs {
            key.add(repo_path(path)?.as_bytes());
            key.add(hash.as_bytes());
        }
        Ok(key.finish())
    }
}

#[test]
fn build_identity_commits_to_source_and_adapter() {
    let mut source = RustSource {
        entry: "op.rs".into(),
        wrapper: "w".into(),
        inputs: Map::from([("op.rs".into(), "a".into()), ("Cargo.lock".into(), "b".into())]),
    };
    let first = source.key().unwrap();
    source.inputs.insert("Cargo.lock".into(), "c".into());
    let second = source.key().unwrap();
    assert_ne!(first, second, "ignored lock or input bytes");
    source.wrapper = "x".into();
    assert_ne!(second, source.key().unwrap(), "ignored generated Rust wrapper");
    source.inputs.insert("../secret".into(), "d".into());
    assert!(source.key().is_err(), "accepted nonproject build path");
}
