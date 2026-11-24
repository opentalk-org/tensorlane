//! The fieldgraph version the cluster runs (`fg update`, `crate::update`): kept in
//! `<state dir>/version`. Work goes only to node runtimes on it; a node on another one asks
//! here (`update`) whether to update, which it may once it holds no work.

use fg_core::{Error, Result};
use fg_store::auth::Access;
use serde_json::{Value, json};

use super::{NodeEntry, Server, arg_str};
use fg_core::update::{self, VERSION, Wanted};

pub(super) fn load(state_dir: &std::path::Path) -> Result<Option<String>> {
    match std::fs::read_to_string(state_dir.join("version")) {
        Ok(v) => Ok(Some(v.trim().to_string()).filter(|v| !v.is_empty())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

impl Server {
    /// Whether `node` runs the cluster's version (any, before `fg update` set one).
    pub(super) fn current(&self, node: &NodeEntry) -> bool {
        match &*self.version.lock().unwrap() {
            Some(v) => node.version.as_deref() == Some(v.as_str()),
            None => true,
        }
    }

    /// Whether a job runs on `node`: as its home, a partition lease or placed workers.
    fn holds_work(&self, node: &str) -> bool {
        self.jobs.lock().unwrap().values().any(|j| {
            j.home.as_deref() == Some(node)
                || j.placed.iter().any(|n| n == node)
                || j.chunks
                    .as_ref()
                    .is_some_and(|c| c.running.iter().any(|l| l.node == node))
        })
    }

    /// `update` from a node runtime: the cluster's version, and whether the node may
    /// update to it now.
    pub(super) fn node_update(&self, args: &Value) -> Result<Value> {
        let node = arg_str(args, "node")?;
        Ok(json!({
            "version": *self.version.lock().unwrap(),
            "now": !self.holds_work(node),
        }))
    }

    /// `fg update VERSION|latest`: the coordinator installs it and restarts on it; node
    /// runtimes follow.
    pub(super) async fn update(&self, access: &Access, args: &Value) -> Result<Value> {
        if !access.sees_cluster() {
            return Err(Error::PermissionDenied(
                "fg update needs the cluster owner's token (fg token create --owner)".into(),
            ));
        }
        let wanted = Wanted::parse(arg_str(args, "version")?);
        let installed =
            tokio::task::spawn_blocking(move || update::install(&update::own_python()?, &wanted))
                .await
                .map_err(|e| Error::Worker(e.to_string()))??;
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
    pub(super) async fn follow_version(&self) {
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
