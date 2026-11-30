//! The node server: Hello, Beat, lease dispatch. Owner: package N-host.

use crate::{Launcher, Node};
use fg_link::{Link, Listener};
use fg_model::Result;
use fg_model::config::Backoff;
use fg_store::objstore::Store;
use std::path::PathBuf;
use std::sync::Arc;

/// A node's setup. `Node::new` takes it once N-host switches the node to `serve`.
pub struct NodeConfig {
    pub store: Store,
    pub launchers: Vec<Launcher>,
    pub id: String,
    pub labels: Vec<String>,
    pub memory: Option<u64>,
    /// Envs, bundles and per-call temporary directories.
    pub dir: PathBuf,
    /// The `profile=` budget policy.
    pub policy: Option<String>,
    pub backoff: Backoff,
}

impl Node {
    /// Serves the coordinator link: `node`, `lease/*`, `publish/*` and `notice`.
    pub async fn serve(self: Arc<Self>, _coordinator: Link) -> Result<()> {
        todo!("N-host")
    }

    /// Serves peers: `edge/`, `blob/`, `actor/` and `rpc/` SQL.
    pub async fn serve_data(self: Arc<Self>, _peers: Listener) -> Result<()> {
        todo!("N-host")
    }
}

/// `fg node --check`: the dependencies this machine lacks.
pub fn check() -> Vec<String> {
    todo!("N-host")
}
