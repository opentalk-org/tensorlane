//! `tl node`: a worker that joins the project of a server, and the commands that change a running one.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tl_cli::Endpoint;
use tl_core::{Error, Result, digest, invalid, runtime};
use tl_engine::{InputPlace, Place, ProjectStore};
use tl_mesh::RelayAddr;
use tl_repo::GitRepository;
use tl_run::StoreId;
use tl_server::check_peer;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::cluster::{Joined, Part, Welcome, address, join, renewal, shared_inputs};
use super::stopped;
use crate::paths::{cache, lock_file, private_dir, private_socket};
use crate::store::bucket_at;

/// For the answer of the server.
const PATIENCE: Duration = Duration::from_secs(30);
/// Most bytes of a command or its answer.
const LINE: u64 = 4096;
/// For each step of the end of a node that was told to stop. The other peers give up on it by themselves.
const GRACE: Duration = Duration::from_secs(5);

/// Ask the server to let this machine in, or to renew the certificate of `peer`.
async fn ask(join: &Endpoint, peer: Option<&str>) -> Result<Welcome> {
    let project = join.project.as_deref().ok_or_else(|| invalid("the credential names no project"))?;
    let token = join.token.as_deref().ok_or_else(|| invalid("the credential has no token"))?;
    let mut http = reqwest::Client::builder().timeout(PATIENCE).redirect(reqwest::redirect::Policy::none());
    if let Some(ca) = &join.ca {
        let certificate = reqwest::Certificate::from_pem(ca).or_else(|_| reqwest::Certificate::from_der(ca));
        http = http.tls_built_in_root_certs(false);
        http = http
            .add_root_certificate(certificate.map_err(|_| invalid("the credential has a bad certificate"))?);
    }
    let address = format!("{}/v1/{project}/join", join.url);
    let body = peer.map(|peer| serde_json::json!({ "peer": peer }).to_string()).unwrap_or_default();
    let asked = http.build().map_err(runtime)?.post(address).bearer_auth(token).body(body).send();
    let said = asked.await.map_err(|error| runtime(format!("no answer from {}: {error}", join.url)))?;
    let (status, body) = (said.status(), said.bytes().await.map_err(runtime)?);
    if !status.is_success() {
        let why = String::from_utf8_lossy(&body);
        return Err(Error::PermissionDenied(format!("the server does not let this node in: {}", why.trim())));
    }
    serde_json::from_slice(&body)
        .map_err(|_| runtime("the server gave an answer that this version cannot read"))
}

/// Get another certificate in time, for as long as the server still wants this node.
async fn renew(join_as: Endpoint, node: Arc<Joined>, peer: String, lifetime: Duration) {
    let mut wait = renewal(lifetime);
    loop {
        tokio::time::sleep(wait).await;
        let renewed = async { node.mesh.renew(&ask(&join_as, Some(&peer)).await?.identity.into()) };
        wait = match renewed.await {
            Ok(()) => renewal(lifetime),
            Err(error) => {
                eprintln!("cannot renew the certificate of this node: {error}");
                renewal(lifetime) / 10
            }
        };
    }
}

/// Input files that this node can read: those of the project in buckets, and what its own environment names.
fn inputs(welcome: &Welcome) -> Result<Vec<InputPlace>> {
    let mut found = crate::store::inputs()?;
    let own = shared_inputs(&found);
    for url in welcome.inputs.iter().filter(|url| !own.contains(url)) {
        found.push(InputPlace::Bucket(bucket_at(url)?));
    }
    Ok(found)
}

/// Where this node keeps what belongs to a store. The server chose its ID, which is no path.
fn place(id: &StoreId) -> Result<PathBuf> {
    Ok(cache()?.join("nodes").join(&digest("node-store-v1", [&id.0])[..32]))
}

async fn open(welcome: &Welcome) -> Result<(PathBuf, ProjectStore)> {
    let own = place(&welcome.store)?;
    private_dir(&own)?;
    let place = if welcome.location.contains("://") {
        Place::Bucket { bucket: bucket_at(&welcome.location)?, pointer: own.join("store") }
    } else {
        let dir = PathBuf::from(&welcome.location);
        if Place::Disk(dir.clone()).known()?.is_none() {
            return Err(invalid(format!(
                "the store of {} is a directory of the server that this machine does not have; use a bucket \
                 for nodes elsewhere: {}",
                welcome.project,
                dir.display()
            )));
        }
        Place::Disk(dir)
    };
    let store = crate::store::open(place).await?;
    if store.id != welcome.store {
        return Err(invalid("this is not the store that the server means"));
    }
    // Code arrives through the store.
    let source = own.join("source.git");
    if !source.exists() {
        GitRepository::init_sources(&source)?;
    }
    Ok((source, store))
}

#[cfg(target_os = "linux")]
fn hostname() -> std::io::Result<String> {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
}

/// Every Unix has this program.
#[cfg(not(target_os = "linux"))]
fn hostname() -> std::io::Result<String> {
    let said = std::process::Command::new("uname").arg("-n").output()?;
    if !said.status.success() {
        return Err(std::io::Error::other(format!("uname -n failed: {}", said.status)));
    }
    Ok(String::from_utf8_lossy(&said.stdout).into_owned())
}

/// Labels of the worker with the name of this machine, or of the only one that is declared.
fn labels(welcome: &Welcome) -> Vec<String> {
    let host = hostname().unwrap_or_default();
    let only = welcome.labels.values().next().filter(|_| welcome.labels.len() == 1);
    welcome.labels.get(host.trim()).or(only).cloned().unwrap_or_default()
}

fn folder() -> Result<PathBuf> {
    let dir = cache()?.join("node");
    private_dir(&dir)?;
    Ok(dir)
}

/// Become a peer of the server.
async fn enter(join_as: &Endpoint) -> Result<(Arc<Joined>, Member)> {
    let welcome = ask(join_as, None).await?;
    let (source, store) = open(&welcome).await?;
    let hidden = std::env::var("TL_PEER_RELAY").is_ok_and(|value| value == "1");
    let relay = match (&welcome.relay, hidden) {
        (Some(relay), true) => Some(RelayAddr::parse(relay)?),
        (None, true) => return Err(invalid("TL_PEER_RELAY=1, but the server has no relay")),
        (_, false) => None,
    };
    let member = Member {
        peer: welcome.identity.peer.clone(),
        project: welcome.project.clone(),
        lifetime: Duration::from_secs(welcome.lifetime_s),
    };
    let part = Part {
        listen: address()?,
        relay,
        hidden,
        labels: labels(&welcome),
        inputs: inputs(&welcome)?,
        compute: true,
        identity: welcome.identity,
    };
    Ok((Arc::new(join(&source, store, part).await?), member))
}

/// What a node is to its server.
struct Member {
    peer: String,
    project: String,
    lifetime: Duration,
}

pub async fn serve(join_as: Endpoint, json: bool) -> Result<()> {
    let mut stopped = std::pin::pin!(stopped()?);
    let folder = folder()?;
    let lock = lock_file(&folder.join("lock"))?;
    lock.try_lock().map_err(|_| invalid("a node runs on this machine already"))?;
    let (node, Member { peer, project, lifetime }) = tokio::select! {
        // The server may take long to answer, or its store.
        () = &mut stopped => return Ok(()),
        entered = enter(&join_as) => entered?,
    };
    let (drained, mut done) = mpsc::channel(1);
    let mut tasks = JoinSet::new();
    tasks.spawn(control(folder.join("sock"), node.clone(), drained)?);
    tasks.spawn(renew(join_as, node.clone(), peer.clone(), lifetime));
    if json {
        println!("{}", serde_json::json!({ "peer": peer, "project": project }));
    } else {
        println!("{peer} works for {project}");
    }
    let mut asked = None;
    tokio::select! {
        // Also in the middle of a drain, which nobody waits for any more then.
        () = &mut stopped => {
            if timeout(GRACE, node.stop()).await.is_err() {
                eprintln!("stopping before the owners of the work know about it");
            }
        }
        asker = done.recv() => asked = asker,
    }
    let left = timeout(GRACE, node.leave()).await;
    left.map_err(|_| runtime("the store does not answer, so this node stays listed until it is missed"))??;
    if let Some(asker) = asked {
        // Whoever asked for it waits for the end.
        answer(asker, "ok\n").await;
    }
    tasks.shutdown().await;
    let _gone = std::fs::remove_file(folder.join("sock"));
    Ok(())
}

async fn answer(mut asker: UnixStream, text: &str) {
    // The asker may have left, which changes nothing here.
    let _left = asker.write_all(text.as_bytes()).await;
    let _left = asker.shutdown().await;
}

/// Carry out the commands of `tune`, one at a time.
fn control(
    path: PathBuf,
    node: Arc<Joined>,
    drained: mpsc::Sender<UnixStream>,
) -> Result<impl Future<Output = ()>> {
    // The lock says that nobody listens here any more.
    let listener = private_socket(&path)?;
    Ok(async move {
        loop {
            let Ok((mut asker, _)) = listener.accept().await else {
                // Out of file descriptors, or the asker left already.
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            if check_peer(&asker).is_err() {
                continue;
            }
            let mut line = String::new();
            let mut input = BufReader::new((&mut asker).take(LINE));
            let read = timeout(Duration::from_secs(5), input.read_line(&mut line)).await;
            if !matches!(read, Ok(Ok(_))) {
                continue;
            }
            match line.trim().split_once('=') {
                Some(("ops", count)) => match count.parse::<usize>() {
                    Ok(count) if count > 0 => {
                        node.project.executor.worker.scale(count);
                        answer(asker, "ok\n").await;
                    }
                    _ => answer(asker, "expected ops=<number>\n").await,
                },
                None if line.trim() == "drain" => {
                    node.drain().await;
                    let _ended = drained.send(asker).await;
                    return;
                }
                _ => answer(asker, "unknown command\n").await,
            }
        }
    })
}

pub async fn tune(scale: Option<String>, drain: bool, json: bool) -> Result<()> {
    let command = match (scale, drain) {
        (Some(scale), false) => {
            let count = scale.strip_prefix("ops=").and_then(|count| count.parse::<usize>().ok());
            count.filter(|count| *count > 0).ok_or_else(|| invalid("expected --scale ops=<number>"))?;
            scale
        }
        (None, true) => "drain".into(),
        _ => return Err(invalid("expected either --scale or --drain")),
    };
    tell(&folder()?.join("sock"), &command).await?;
    if json {
        println!("{}", serde_json::json!({ "applied": command }));
    } else {
        println!("Applied {command}");
    }
    Ok(())
}

async fn tell(socket: &Path, command: &str) -> Result<()> {
    let absent = |_| Error::NotFound("no node runs on this machine".into());
    let mut stream = tl_server::dial(socket).map_err(absent)?;
    stream.write_all(format!("{command}\n").as_bytes()).await.map_err(runtime)?;
    let mut said = String::new();
    stream.take(LINE).read_to_string(&mut said).await.map_err(runtime)?;
    match said.trim() {
        "ok" => Ok(()),
        "" => Err(runtime("the node stopped before it was done")),
        other => Err(invalid(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_server_cannot_choose_where_a_node_writes() {
        let nodes = cache().unwrap().join("nodes");
        for id in ["../../.ssh", "/etc", "s1"] {
            let place = place(&StoreId(id.into())).unwrap();
            assert_eq!(place.parent(), Some(nodes.as_path()), "{id}");
            assert!(!place.to_string_lossy().contains(".."), "{id}");
        }
    }
}
