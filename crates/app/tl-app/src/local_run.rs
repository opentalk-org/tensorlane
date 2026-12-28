//! The launcher of `tl app run`: it gets the app a token from the store's
//! owner, holds it there, and supervises the app process.
use crate::runner::{AppProcess, AppRunSpec};
use std::{net::IpAddr, path::PathBuf, time::Duration};
use tl_api::{Access, AppAccess, AppRequest, GatewayConfig};
use tl_core::{Result, invalid, runtime};
use tokio::time::{Instant, sleep};

/// How long the next owner may take to answer.
const REATTACH: Duration = Duration::from_secs(30);

pub struct LocalAppLaunch {
    pub name: String,
    pub root: PathBuf,
    pub branch: String,
    pub entry: Option<PathBuf>,
    pub access: Access,
    /// Where the app itself listens.
    pub host: IpAddr,
    pub port: Option<u16>,
    /// Stop once standard input closes, as it does when the Workbench that runs it ends.
    pub until_stdin_closes: bool,
    pub gateways: GatewayConfig,
    pub json: bool,
}

/// The port after the given one, or a free one, so the launcher can say where the page is.
fn page_port(host: IpAddr, port: Option<u16>) -> Result<u16> {
    match port.filter(|port| *port != 0) {
        Some(port) => port.checked_add(1).ok_or_else(|| invalid("--port leaves no next port for the app")),
        None => {
            let free = std::net::TcpListener::bind((host, 0)).map_err(runtime)?;
            Ok(free.local_addr().map_err(runtime)?.port())
        }
    }
}

/// Resolves when standard input ends. The thread never delays the exit.
async fn stdin_closed() {
    let (closed, wait) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        let _ = closed.send(());
    });
    let _ = wait.await;
}

async fn shutdown_signal(until_stdin_closes: bool) {
    if until_stdin_closes {
        tokio::select! {
            () = stdin_closed() => {}
            () = signalled() => {}
        }
    } else {
        signalled().await;
    }
}

async fn signalled() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut sig) = term {
                    sig.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Get a token through `attach`, which reaches the store's owner and answers
/// with it and a future that ends with that owner. Then run the declared
/// entry, if any, until it exits or a signal arrives.
pub async fn run_local_app<A, Fut, E>(launch: LocalAppLaunch, attach: A) -> Result<u8>
where
    A: Fn(AppRequest) -> Fut,
    Fut: Future<Output = Result<(AppAccess, E)>>,
    E: Future<Output = ()> + Unpin,
{
    if let Some(entry) = launch.entry.as_ref().filter(|entry| !entry.is_file()) {
        return Err(invalid(format!("app entrypoint does not exist: {}", entry.display())));
    }
    if launch.until_stdin_closes && launch.entry.is_none() {
        return Err(invalid(format!("app `{}` names no entry to run in tl.toml", launch.name)));
    }
    let mut request = AppRequest {
        name: launch.name.clone(),
        access: launch.access,
        branch: launch.branch.clone(),
        token: None,
        gateways: launch.gateways,
    };
    let (access, mut ended) = attach(request.clone()).await?;
    let port = page_port(launch.host, launch.port)?;
    let page = launch.entry.is_some().then(|| std::net::SocketAddr::new(launch.host, port).to_string());
    if launch.json {
        println!(
            "{}",
            serde_json::json!({
                "app": launch.name,
                "url": access.url,
                "project": access.project,
                "branch": launch.branch,
                "token": access.token,
                "page": page,
            })
        );
    } else {
        eprintln!("tl app `{}` uses {} (branch {})", launch.name, access.url, launch.branch);
    }
    // The app keeps its token when another owner takes over, for example
    // after the Workbench that owned the store closes.
    request.token = Some(access.token.clone());
    let keep = async {
        loop {
            (&mut ended).await;
            let deadline = Instant::now() + REATTACH;
            ended = loop {
                match attach(request.clone()).await {
                    Ok((_, next)) => break next,
                    Err(error) if Instant::now() >= deadline => return error,
                    Err(_) => sleep(Duration::from_millis(200)).await,
                }
            };
        }
    };
    let Some(entry) = launch.entry else {
        return tokio::select! {
            error = keep => Err(error),
            () = shutdown_signal(launch.until_stdin_closes) => Ok(0),
        };
    };
    let spec =
        AppRunSpec { entry, work_dir: launch.root, access, branch: launch.branch, host: launch.host, port };
    let mut child = AppProcess::spawn(&spec)?;
    let result = tokio::select! {
        status = child.wait() => return Ok(status?.code().and_then(|c| u8::try_from(c).ok()).unwrap_or(1)),
        error = keep => Err(error),
        () = shutdown_signal(launch.until_stdin_closes) => Ok(0),
    };
    let _ = child.shutdown(Duration::from_secs(5)).await;
    result
}
