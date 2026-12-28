//! The session loop of one local owner: it serves `tl` commands on the
//! store socket and decides alone when the owner gives up its store.
use super::{
    Binding, Credential,
    owner::{Releases, Tenure},
    session::{
        self,
        http::{Local, Window},
    },
};
use rustix::process::geteuid;
use std::{sync::Arc, time::Duration};
use tl_core::{Result, runtime};
use tl_run::Caller;
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until},
};

const MAX_CLIENTS: usize = 32;

/// Serve CLI sessions on the store socket until `shutdown`, until `idle`
/// passes with no client, no work and no continuous runner (a private host), or until a release
/// request finds the owner idle. Ownership ends only after the project is
/// dropped: the lock and socket go last, so no successor can open the
/// catalog while this process still has it open.
#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_sessions(
    binding: Binding,
    local: Arc<Local>,
    mut releases: Releases,
    scratch: bool,
    payload_profile: Option<String>,
    idle: Option<Duration>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    // Waiters learn the end even when serving fails.
    struct Ending(Arc<Tenure>);
    impl Drop for Ending {
        fn drop(&mut self) {
            self.0.end();
        }
    }
    let (registry, tenure) = (&local.registry, &local.tenure);
    let ending = Ending(tenure.clone());
    let uid = geteuid().as_raw();
    let caller = Caller::unlimited(registry.principal.clone(), registry.project.store().clone());
    let mut work = registry.project.health(&caller)?;
    // Clients identify the checkout this owner serves from the handshake;
    // one process can own the stores of several checkouts.
    let repository = registry.project.repository().canonicalize().map_err(runtime)?;
    let build = tl_api::Build::new(tl_net::current_executable_id()?.into());
    let mut sessions = JoinSet::new();
    let (stop, _) = watch::channel(());
    let rest = idle.unwrap_or_default();
    let api = Arc::new(Window {
        local: local.clone(),
        project: local.project.clone(),
        open: registry.account.clone(),
    });
    // An idle kept-alive connection is no reason to stay: only its requests
    // count, as a Workbench request does. The SDK reconnects to a successor.
    let mut connections = JoinSet::new();
    let mut used = tenure.uses();
    let mut deadline = Instant::now() + rest;
    let busy = |state: &tl_api::Health| state.active_queries != 0 || state.active_runs != 0;
    let project = registry.project.clone();
    let mut upkeep = Box::pin(async move { crate::upkeep::upkeep(&project, || true).await });
    tokio::pin!(shutdown);
    loop {
        let quiet = sessions.is_empty()
            && !busy(&work.borrow_and_update())
            && !registry.project.watching()
            && !tenure.in_use();
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            Some(done) = sessions.join_next(), if !sessions.is_empty() => {
                done.map_err(|_| runtime("session task failed"))?;
                deadline = Instant::now() + rest;
            }
            changed = work.changed() => {
                changed.map_err(|_| runtime("lost project owner"))?;
                deadline = Instant::now() + rest;
            }
            Some(release) = releases.recv() => {
                // Count only clients still connected.
                while let Some(done) = sessions.try_join_next() {
                    done.map_err(|_| runtime("session task failed"))?;
                }
                let decision = release.decide(&work.borrow_and_update(), sessions.len(), tenure);
                let stepping = decision.is_ok();
                let _ = release.reply.send(decision);
                if stepping {
                    break;
                }
            }
            _ = used.changed() => deadline = Instant::now() + rest,
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            socket = binding.api.accept(), if connections.len() < MAX_CLIENTS => {
                let (socket, _) = socket.map_err(runtime)?;
                if !socket.peer_cred().is_ok_and(|peer| peer.uid() == uid) {
                    continue;
                }
                connections.spawn(session::http::connection(socket, api.clone(), stop.subscribe()));
            }
            socket = binding.listener.accept(), if sessions.len() < MAX_CLIENTS => {
                let (socket, _) = socket.map_err(runtime)?;
                let Ok(lanes) = tl_net::unix(socket, uid, &session::windows(true)) else { continue };
                // Derive the principal only after checking SO_PEERCRED.
                let local = local.clone();
                let credential = Credential(format!("uid:{uid}"));
                let stopped = stop.subscribe();
                let greeting = session::Greeting {
                    store: registry.project.store().clone(),
                    payload_profile: payload_profile.clone(),
                    repository: Some(repository.clone()),
                    build: Some(build.clone()),
                    local: Some(local.clone()),
                };
                sessions.spawn(async move {
                    let registry = &local.registry;
                    session::serve(lanes, registry, &credential, &registry.keys, greeting, None, stopped).await;
                });
            }
            () = &mut upkeep, if !scratch => {}
            () = sleep_until(deadline), if quiet && idle.is_some() => break,
        }
    }
    // A cleanup it started stops at its next step and is due again later.
    drop(upkeep);
    // Stop taking requests. Allow finite reads to drain, but never let a
    // stalled peer or subscription hold the socket lock indefinitely.
    // Reject new connects while retaining ownership until the last read
    // releases the catalog. A new launcher can then retry the stale path.
    let Binding { listener, api: requests, _owner: ownership } = binding;
    drop((listener, requests));
    registry.project.crowd().close();
    // No request enters again: one sent now goes to the successor.
    tenure.refuse();
    drop(stop);
    let drain = async {
        while sessions.join_next().await.is_some() {}
        while connections.join_next().await.is_some() {}
    };
    if tokio::time::timeout(Duration::from_secs(2), drain).await.is_err() {
        sessions.shutdown().await;
        connections.shutdown().await;
    }
    // Workbench requests in flight finish first.
    tenure.close().await;
    while busy(&work.borrow_and_update()) {
        if scratch && work.borrow().active_runs > 0 {
            // A detached preview can outlive a disconnected wait client.
            // The one-use store has only this run. Admission might still be
            // writing its run ref when the editor closes the control pipe.
            if let Ok(info) = registry.project.observe(&caller, "scratch", None) {
                let id = info.borrow().progress.run.clone();
                registry.project.cancel(&caller, &id)?;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        work.changed().await.map_err(runtime)?;
    }
    // The Workbench holds only a weak handle and every session and request
    // has finished, so this drops the project before the lock is released.
    // An app's last connections end just after its session.
    let project = Arc::downgrade(&registry.project);
    drop((work, api, local));
    while project.strong_count() != 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(ownership);
    drop(ending);
    Ok(())
}
