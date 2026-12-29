//! The services that run until somebody stops them.
mod authority;
mod cluster;
mod config;
pub mod hosted;
pub mod node;
pub mod owner;
pub mod workbench;

use std::sync::Arc;

use tl_core::{Result, runtime};
use tl_server::{Door, Server};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::extension::{HostOperations, committed};
use crate::keys::vault;
use crate::project::Project;

/// Ends with the first signal that asks this process to stop.
pub fn stopped() -> Result<impl Future<Output = ()> + Send + 'static> {
    let mut asked = signal(SignalKind::terminate()).map_err(runtime)?;
    let mut interrupted = signal(SignalKind::interrupt()).map_err(runtime)?;
    let mut hung_up = signal(SignalKind::hangup()).map_err(runtime)?;
    Ok(async move {
        tokio::select! {
            _ = asked.recv() => {}
            _ = interrupted.recv() => {}
            _ = hung_up.recv() => {}
        }
    })
}

/// Serve behind all doors until `stopped` ends, or one of them fails. Then the others close as well.
pub async fn serve_doors(
    server: &Arc<Server>,
    doors: Vec<Door>,
    stopped: impl Future<Output = ()> + Send,
) -> Result<()> {
    let (stop, _) = watch::channel(false);
    let mut open = JoinSet::new();
    for door in doors {
        let mut stop = stop.subscribe();
        open.spawn(server.clone().serve(door, async move {
            // It can only fail when the sender is gone, which also means the end.
            let _end = stop.wait_for(|stop| *stop).await;
        }));
    }
    let mut result = Ok(());
    tokio::select! {
        () = stopped => {}
        Some(ended) = open.join_next() => result = ended.map_err(runtime).flatten(),
    }
    stop.send_replace(true);
    while let Some(ended) = open.join_next().await {
        result = result.and(ended.map_err(runtime).flatten());
    }
    result
}

/// A project of whoever runs this process, as `tl-server` serves it.
pub async fn served(project: &Arc<Project>, name: String, branch: String) -> Result<tl_server::Project> {
    offer(project, name, branch, false)
}

/// The same for a project that may be `hosted` for others.
fn offer(project: &Arc<Project>, name: String, branch: String, hosted: bool) -> Result<tl_server::Project> {
    let extension = HostOperations { project: project.clone(), name: name.clone(), hosted };
    Ok(tl_server::Project {
        name,
        branch,
        store: project.store.id.clone(),
        engine: Arc::new(project.engine.clone()),
        sources: committed::sources(project, hosted),
        vault: vault(&project.store)?,
        retention: Arc::new(project.store.clone()),
        hosted,
        extension: Some(Arc::new(extension)),
        objects: Some(Arc::new(project.store.clone())),
    })
}
