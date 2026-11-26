//! The cluster's fieldgraph version (`fg update`), in `<state dir>/version`; work goes only to
//! nodes on it, and a node on another updates once it holds no lease.

use std::path::Path;

use fg_core::update::{self, VERSION, Wanted};
use fg_core::{Error, Result};
use fg_store::auth::registry::Access;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};

use crate::nodes::NodeEntry;
use crate::server::Server;

/// The cluster version from `<state dir>/version`.
pub(crate) fn load(state_dir: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(state_dir.join("version")) {
        Ok(v) => Ok(Some(v.trim().to_string()).filter(|v| !v.is_empty())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

#[derive(Deserialize)]
struct Asked {
    #[serde(default)]
    node: String,
    #[serde(default)]
    version: String,
}

impl Server {
    /// Whether `node` runs the cluster's version (any, before `fg update` set one).
    pub(crate) fn current(&self, node: &NodeEntry) -> bool {
        match &*self.version.lock().unwrap() {
            Some(v) => node.version.as_deref() == Some(v.as_str()),
            None => true,
        }
    }

    /// Whether `node` holds a running lease.
    fn holds_work(&self, node: &str) -> bool {
        !self.jobs.leases_of(node).is_empty()
    }

    /// Node `update`: the cluster's version, and whether the node may update to it now.
    pub(crate) fn node_update(&self, args: &RawValue) -> Result<Value> {
        let a: Asked = fg_protocol::parse_args(args)?;
        Ok(json!({"version": *self.version.lock().unwrap(), "now": !self.holds_work(&a.node)}))
    }

    /// `fg update VERSION|latest`: install, restart on it; nodes follow.
    pub(crate) async fn update(&self, access: &Access, args: &RawValue) -> Result<Value> {
        if !access.sees_cluster() {
            return Err(Error::PermissionDenied(
                "fg update needs the cluster owner's token (fg token create --owner)".into(),
            ));
        }
        let a: Asked = fg_protocol::parse_args(args)?;
        let wanted = Wanted::parse(&a.version);
        let installed =
            tokio::task::spawn_blocking(move || update::install(&update::own_python()?, &wanted))
                .await
                .map_err(|e| Error::Worker(e.to_string()))??;
        // changed: needs pub(crate) Server.opts.
        let path = self.opts.state_dir.join("version");
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, format!("{installed}\n"))?;
        std::fs::rename(&tmp, &path)?;
        *self.version.lock().unwrap() = Some(installed.clone());
        tracing::info!(version = %installed, "the cluster runs fieldgraph {installed}");
        if installed != VERSION {
            let v = installed.clone();
            // After the reply is out: a restart is a coordinator restart, which jobs survive.
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                tracing::error!("{}", update::restart(&v));
            });
        }
        Ok(json!({"version": installed, "coordinator": VERSION}))
    }

    /// A coordinator started on another version than the cluster's updates first.
    pub(crate) async fn follow_version(&self) {
        let Some(v) = self
            .version
            .lock()
            .unwrap()
            .clone()
            .filter(|v| v != VERSION)
        else {
            return;
        };
        tracing::info!("the cluster runs fieldgraph {v}, this coordinator {VERSION}: updating");
        let e = match tokio::task::spawn_blocking(move || update::update_to(&v)).await {
            Ok(Ok(never)) => match never {},
            Ok(Err(e)) => e,
            Err(e) => Error::Worker(e.to_string()),
        };
        tracing::error!("staying on fieldgraph {VERSION}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_version_file_is_read_trimmed_and_may_be_missing() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
        std::fs::write(dir.path().join("version"), "1.2.3\n").unwrap();
        assert_eq!(load(dir.path()).unwrap().as_deref(), Some("1.2.3"));
        std::fs::write(dir.path().join("version"), "  \n").unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
    }
}
