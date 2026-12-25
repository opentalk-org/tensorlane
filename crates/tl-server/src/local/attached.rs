//! A store whose owner is another `tl` process. The Workbench attaches to
//! that owner as a client, through the same socket and checks `tl` commands
//! use, and forwards the project's browser routes to the owner's grant.
use std::{
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tl_core::{Result, invalid};
use tokio::task::AbortHandle;

/// Resolves once a grant ends: the owner stopped or the link broke.
pub type Ended = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Connect to the live owner of `store` as `tl` commands in `checkout` do,
/// never launching a host, and ask it for a loopback Workbench grant on
/// `branch` that lets the same visitors in. Returns the grant's URL and its end.
/// The launcher supplies the CLI's client so there is one connect path.
pub type Attach =
    fn(store: PathBuf, checkout: PathBuf, branch: String, visitors: tl_api::Visitors) -> AttachFuture;
pub type AttachFuture = Pin<Box<dyn Future<Output = Result<(String, Ended)>> + Send>>;

/// Ask the live owner of `store` to step down, through the CLI's client
/// and its build handshake (`Operation::StepDown`). It agrees only when
/// idle; otherwise the error names what keeps it busy.
pub type Release = fn(store: PathBuf, checkout: PathBuf) -> ReleaseFuture;
pub type ReleaseFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// A held grant on another process's owner. Dropping it releases the grant,
/// so a private host can exit once idle.
pub(crate) struct Attached {
    /// The owner's Workbench listener, `127.0.0.1:<port>`.
    pub(crate) host: String,
    live: Arc<AtomicBool>,
    held: AbortHandle,
}

impl Attached {
    /// Hold the grant until it ends. Must run inside the Workbench runtime.
    pub(super) fn hold(url: &str, ended: Ended) -> Result<Arc<Self>> {
        let host = url
            .strip_prefix("http://")
            .and_then(|rest| rest.strip_suffix('/'))
            .and_then(|host| host.parse::<std::net::SocketAddr>().ok())
            .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
            .ok_or_else(|| invalid("the store owner returned an unexpected Workbench address"))?;
        let live = Arc::new(AtomicBool::new(true));
        let flag = live.clone();
        let held = tokio::spawn(async move {
            ended.await;
            flag.store(false, Ordering::Release);
        })
        .abort_handle();
        Ok(Arc::new(Attached { host: host.to_string(), live, held }))
    }

    pub(crate) fn live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    /// The owner stopped answering: the next request re-resolves the owner.
    pub(crate) fn lost(&self) {
        self.live.store(false, Ordering::Release);
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.held.abort();
    }
}
