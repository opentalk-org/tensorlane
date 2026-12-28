use super::{Item, Operation, Reply, Responses, Result, Session, invalid, runtime};
use std::{
    io::{self, Write},
    path::Path,
};
use tl_api::Visitors;

pub type Ended = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

impl Session {
    /// Hold the authenticated lane for exactly the lifetime of the browser grant.
    pub async fn ui(
        &self,
        listen: std::net::SocketAddr,
        branch: String,
        view: Option<String>,
        visitors: Visitors,
        json: bool,
    ) -> Result<u8> {
        let (mut url, replies) = self.grant(listen, branch, visitors).await?;
        let bound = url.clone();
        if let Some(view) = view {
            let mut parsed = url::Url::parse(&url).map_err(runtime)?;
            parsed.query_pairs_mut().append_pair("view", &view);
            url = parsed.into();
        }
        let line = if json { serde_json::json!({"url":url}).to_string() } else { url };
        let _announced = crate::announce(&bound, None);
        writeln!(io::stdout().lock(), "{line}").map_err(runtime)?;
        replies.end("unexpected Workbench response").await?;
        Ok(0)
    }

    /// Ask the owner for a browser grant: its Workbench URL, valid while the
    /// returned response stream stays open.
    async fn grant(
        &self,
        listen: std::net::SocketAddr,
        branch: String,
        visitors: Visitors,
    ) -> Result<(String, Responses)> {
        let mut replies =
            self.request(Operation::Ui { listen: listen.to_string(), branch, visitors }).await?;
        let Some(Item::Control(Reply::Ui(url))) = replies.next().await? else {
            return Err(invalid("missing Workbench URL"));
        };
        Ok((url, replies))
    }
}

/// Attach to the live owner of `store` exactly as `tl` commands in
/// `checkout` do: the same socket, peer-credential and checkout checks, but
/// never launching a host. Fails while no owner serves the socket. An idle
/// owner of another build steps down, and the retryable error lets the
/// Workbench become the owner with its own build. Returns
/// the owner's loopback Workbench URL and a
/// future that resolves once the grant ends: the owner stopped or the link broke.
pub async fn attach_workbench(
    store: &Path,
    checkout: &Path,
    branch: String,
    visitors: Visitors,
) -> Result<(String, Ended)> {
    let build = tl_api::Build::new(tl_net::current_executable_id()?.into());
    let session = Session::connect_as(store, None, Some(checkout), Some(&build)).await?;
    let loopback = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
    let (url, replies) = session.grant(loopback, branch, visitors).await?;
    let ended: Ended = Box::pin(async move {
        // Errors and a clean end both mean the grant is gone.
        let _ = replies.end("unexpected Workbench response").await;
        drop(session);
    });
    Ok((url, ended))
}
