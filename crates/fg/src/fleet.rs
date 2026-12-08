//! The fleet commands `fg server` answers for every project (`Fleet`): join URIs (`fg cluster
//! token`), forgetting a removed node (`fg cluster rm`) and `fg update`.
//!
//! `fg update VERSION` (cli.md "Mutating commands"): `uv tool install` puts `fieldgraph` VERSION
//! (`latest`, a version, or a wheel's path) into the uv tool directory through the shared uv
//! cache. The server answers with the installed and its own version, then stops cleanly and runs
//! the installed `fg` with its own arguments at its own addresses. Each node hears the update on
//! its `projects` stream; once its links to the server end (its held work fenced), it installs the
//! same and runs it when the server listens again.

use crate::projects::Projects;
use fg_embed::Config;
use fg_model::rpc::{Rpc, TokenKind};
use fg_model::wire::Reply;
use fg_model::{Error, Result};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

/// How long an install may take.
const INSTALL: Duration = Duration::from_secs(600);
/// How long a node waits for the updated server to listen.
const BACK: Duration = Duration::from_secs(120);

/// A cluster with tokens gets the new node a node token of its own; one without admits any.
pub(crate) async fn join(p: &Projects) -> Result<String> {
    let tokens = p.catalog.rows::<fg_model::fleet::Token>(Default::default()).await?;
    let mint = async || {
        let mint = Rpc::TokenCreate { kind: TokenKind::Node, org: None, hosts: vec![], policy: None };
        match p.cluster.control(mint, vec![]).await.map_err(|e| Error::Failed(e.to_string()))?.reply {
            Reply::Token { secret, .. } => Ok(secret),
            other => Err(Error::Failed(format!("a node token, not {other:?}"))),
        }
    };
    let token = if tokens.is_empty() { None } else { Some(mint().await?) };
    Ok(crate::tls::Join { token, addr: p.joins.clone(), pin: p.ca.pin()? }.to_uri())
}

/// Its certificate no longer admits the node, and the token it joined with is revoked unless
/// another listening node joined with it too.
pub(crate) async fn forget(p: &Projects, cert: &str) -> Result<()> {
    let token = {
        let mut issued = p.issued.lock().unwrap();
        let token = issued.remove(cert).flatten();
        token.filter(|t| !issued.values().any(|o| o.as_ref() == Some(t)))
    };
    let Some(id) = token else { return Ok(()) };
    let revoke = p.cluster.control(Rpc::TokenRevoke { id }, vec![]).await;
    revoke.map(drop).map_err(|e| Error::Failed(e.to_string()))
}

/// `fg update VERSION` on the server: `{"version": installed, "coordinator": running}`; a new
/// version goes to the nodes and restarts the server (`Projects::restart`).
pub(crate) async fn update(p: &Projects, version: &str) -> Result<String> {
    let requirement = match version {
        "latest" => "fieldgraph".into(),
        v if v.ends_with(".whl") || v.contains('/') => v.into(),
        v => format!("fieldgraph=={v}"),
    };
    let (bin, installed) = install(&requirement).await?;
    let running = env!("CARGO_PKG_VERSION");
    if installed != running {
        let _ = p.news.send(serde_json::json!({ "update": requirement }).to_string());
        let _ = p.restart.send(Some(bin));
    }
    Ok(serde_json::json!({"version": installed, "coordinator": running}).to_string())
}

/// The requirement of an update notice on the `projects` stream (a JSON object; a project's
/// key is never one).
pub(crate) fn notice(text: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    v["update"].as_str().map(str::to_owned)
}

/// A node's update: install `requirement`, wait until the server at `addr` listens, then run it.
pub(crate) async fn node(requirement: &str, addr: &str) -> Error {
    let bin = match install(requirement).await {
        Ok((bin, _)) => bin,
        Err(e) => return e,
    };
    let deadline = tokio::time::Instant::now() + BACK;
    while tokio::net::TcpStream::connect(addr).await.is_err() {
        if tokio::time::Instant::now() > deadline {
            return Error::Failed(format!("update: the server at {addr} did not come back"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    exec(&bin, &[])
}

/// Installs `requirement`: the installed `fg` and its version.
async fn install(requirement: &str) -> Result<(PathBuf, String)> {
    let uv = Path::new("uv");
    run(uv, &["tool", "install", "--force", requirement]).await?;
    let bin = PathBuf::from(run(uv, &["tool", "dir", "--bin"]).await?.trim()).join("fg");
    let version = run(&bin, &["--version"]).await?;
    let version = version.split_whitespace().nth(1);
    let version = version.ok_or_else(|| Error::Failed(format!("{}: no version", bin.display())))?;
    Ok((bin, version.to_owned()))
}

async fn run(bin: &Path, args: &[&str]) -> Result<String> {
    let failed =
        |e: &dyn std::fmt::Display| Error::Failed(format!("{} {}: {e}", bin.display(), args.join(" ")));
    let mut cmd = std::process::Command::new(bin);
    cmd.args(args).stdin(Stdio::null());
    let out = tokio::time::timeout(INSTALL, tokio::task::spawn_blocking(move || cmd.output())).await;
    let out = out.map_err(|e| failed(&e))?.map_err(|e| failed(&e))?.map_err(|e| failed(&e))?;
    match out.status.success() {
        true => Ok(String::from_utf8_lossy(&out.stdout).into_owned()),
        false => Err(failed(&String::from_utf8_lossy(&out.stderr).trim())),
    }
}

/// Replaces this process with `fg` at `bin`, with this process's arguments and `env` added.
pub(crate) fn exec(bin: &Path, env: &[(&str, &str)]) -> Error {
    use std::os::unix::process::CommandExt;
    let mut cmd = std::process::Command::new(bin);
    let e = cmd.args(std::env::args_os().skip(1)).envs(env.iter().copied()).exec();
    Error::Failed(format!("{}: {e}", bin.display()))
}

/// Project restores started with the server, by project key: `Projects::get` takes its own.
pub(crate) type Warm =
    std::sync::Mutex<std::collections::BTreeMap<String, tokio::task::JoinHandle<Result<Config>>>>;

/// Starts restoring each project under the cluster's store `root` (`dirs`: names that are no
/// store or catalog of the cluster's own), beside the cluster's own restore.
pub(crate) fn warm(root: &str, dirs: Vec<String>) -> Warm {
    let own = |d: &String| {
        d.starts_with(['_', '.']) || ["tables", "blobs", "blocks", "keymap"].contains(&d.as_str())
    };
    let start = |name: String| {
        let at = format!("{}/{name}", root.trim_end_matches('/'));
        let task = tokio::spawn({
            let name = name.clone();
            async move { restored(&at, &name).await }
        });
        (name, task)
    };
    std::sync::Mutex::new(dirs.into_iter().filter(|d| !own(d)).map(start).collect())
}

/// Project `name`'s config at `root`: its catalog restored when this host has none, and its
/// root claimed meanwhile (`lease::claim`, which `Rpc::Open` then finds held, or else claims and
/// reports itself).
pub(crate) async fn restored(root: &str, name: &str) -> Result<Config> {
    let config = Config::at(root).await?;
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64;
    let (_, replay) = tokio::join!(
        fg_store::lease::claim(&config.store, name),
        config.catalog.ve().takeover_and_replay(&config.store, name, now),
    );
    replay?;
    Ok(config)
}
