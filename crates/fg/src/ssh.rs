//! `fg cluster add ssh://[user@]host[:port]` (cli.md "Required control surface"): installs what the
//! host misses (uv by its installer; `fg` as a copy of this one), then keeps a node there joined
//! through an SSH tunnel. `ssh` runs with the user's own configuration (keys, known hosts).
//!
//! The node dials the cluster through a remote forward (`-R 127.0.0.1:0:<nodes address>`; the
//! port ssh allocates goes to the remote script on its stdin), so it needs no route to the server.
//! It is stateless: its data port is reachable only where the server's address is. The command
//! returns once the tools are in place; a detached copy of it (`FG_TUNNEL` holds the join URI)
//! keeps the tunnel, connecting again when it drops, until the node leaves (`fg cluster rm`).

use fg_model::{Error, Result};
use std::io::{BufRead, BufReader, Write};
use std::process::Stdio;
use std::time::Duration;

/// The remote shell's preamble: tools installed under `~/.local/bin` are found.
const PATH: &str = r#"export PATH="$HOME/.local/bin:$PATH"; "#;
/// Connection failures in a row after which the keeper gives up.
const TRIES: u32 = 30;

/// `fg cluster add TARGET` for the cluster at `cluster`.
pub(crate) async fn add(target: &str, cluster: &str, project: Option<&str>) -> Result<()> {
    let args = ssh_args(target)?;
    if let Ok(uri) = std::env::var("FG_TUNNEL") {
        return keep(&args, &uri).await;
    }
    let client = fg_embed::Client::new(fg_embed::dial_cluster(cluster, project).await?);
    let uri = match client.rpc(fg_model::rpc::Rpc::ClusterToken, vec![]).await?.0 {
        fg_model::wire::Reply::Json(uri) => uri,
        other => return Err(Error::Failed(format!("a join URI, not {other:?}"))),
    };
    let uv = "command -v uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | sh >&2; ";
    // `fg` is also a shell builtin: look for the executable on PATH.
    let fg = r#"IFS=:; for d in $PATH; do [ -x "$d/fg" ] && echo "$d/fg" && break; done; true"#;
    if ssh(&args, &format!("{PATH}{uv}{fg}"), None).await?.trim().is_empty() {
        let exe = std::env::current_exe().map_err(|e| Error::Failed(format!("this fg: {e}")))?;
        let to = r#"mkdir -p "$HOME/.local/bin" && cat > "$HOME/.local/bin/fg.part" && chmod +x "$HOME/.local/bin/fg.part" && mv "$HOME/.local/bin/fg.part" "$HOME/.local/bin/fg""#;
        ssh(
            &args,
            to,
            Some(std::fs::File::open(&exe).map_err(|e| Error::Failed(format!("{}: {e}", exe.display())))?),
        )
        .await?;
    }
    let exe = std::env::current_exe().map_err(|e| Error::Failed(format!("this fg: {e}")))?;
    let mut keeper = std::process::Command::new(exe);
    keeper.args(std::env::args_os().skip(1)).env("FG_TUNNEL", &uri);
    // What the keeper and the node say goes to `~/.fieldgraph/cluster-add.log`.
    let dir = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".fieldgraph");
    let log = std::fs::create_dir_all(&dir).and_then(|()| {
        std::fs::OpenOptions::new().create(true).append(true).open(dir.join("cluster-add.log"))
    });
    let log = log.map_err(|e| Error::Failed(format!("{}: {e}", dir.display())))?;
    keeper.stdin(Stdio::null()).stdout(Stdio::null()).stderr(log);
    std::os::unix::process::CommandExt::process_group(&mut keeper, 0);
    keeper.spawn().map_err(|e| Error::Failed(format!("the tunnel keeper: {e}")))?;
    Ok(())
}

/// `ssh` arguments that reach TARGET.
fn ssh_args(target: &str) -> Result<Vec<String>> {
    let bad = || Error::Invalid(format!("a target is ssh://[user@]host[:port], not {target:?}"));
    let rest = target.strip_prefix("ssh://").filter(|r| !r.is_empty()).ok_or_else(bad)?;
    let (who, port) = match rest.rsplit_once(':') {
        Some((who, port)) if port.parse::<u16>().is_ok() => (who, Some(port)),
        _ => (rest, None),
    };
    let mut args: Vec<String> =
        ["-o", "BatchMode=yes", "-o", "ServerAliveInterval=5", "-o", "ExitOnForwardFailure=yes"]
            .map(String::from)
            .into();
    args.extend(port.into_iter().flat_map(|p| ["-p".to_owned(), p.to_owned()]));
    args.push(who.to_owned());
    Ok(args)
}

/// Runs `script` on the host, with `stdin`; its stdout.
async fn ssh(args: &[String], script: &str, stdin: Option<std::fs::File>) -> Result<String> {
    let mut cmd = std::process::Command::new("ssh");
    cmd.args(args).arg(script).stdin(stdin.map_or_else(Stdio::null, Stdio::from));
    let out = tokio::task::spawn_blocking(move || cmd.output()).await;
    let out = out
        .map_err(|e| Error::Failed(format!("ssh: {e}")))?
        .map_err(|e| Error::Failed(format!("ssh: {e}")))?;
    match out.status.success() {
        true => Ok(String::from_utf8_lossy(&out.stdout).into_owned()),
        false => Err(Error::Failed(format!(
            "ssh {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ))),
    }
}

/// The keeper: a node joined through the tunnel, again after each dropped connection, until it
/// leaves (exits 0) or the host stays unreachable.
async fn keep(args: &[String], uri: &str) -> Result<()> {
    let join = crate::tls::Join::parse(uri)?;
    let (mut failed, mut backoff) = (0, Duration::from_secs(1));
    while failed < TRIES {
        let started = tokio::time::Instant::now();
        if tunnel(args, &join).await? {
            return Ok(());
        }
        if started.elapsed() > Duration::from_secs(60) {
            (failed, backoff) = (0, Duration::from_secs(1));
        }
        failed += 1;
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
    Err(Error::Failed(format!("{} unreachable {TRIES} times", args.last().map_or("", |a| a))))
}

/// One connection: the remote forward, then `fg node join` through it; whether the node left.
async fn tunnel(args: &[String], join: &crate::tls::Join) -> Result<bool> {
    let forward = format!("127.0.0.1:0:{}", join.addr);
    let (token, pin) = (join.token.as_deref().unwrap_or(""), &join.pin);
    let script = format!("{PATH}read port; exec fg node join \"fg-join:{token}@127.0.0.1:$port/{pin}\"");
    let mut cmd = std::process::Command::new("ssh");
    cmd.args(["-R", &forward]).args(args).arg(script);
    cmd.stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::piped());
    let run = move || -> std::io::Result<bool> {
        let mut child = cmd.spawn()?;
        let (mut stdin, stderr) = (child.stdin.take().expect("piped"), child.stderr.take().expect("piped"));
        let mut lines = BufReader::new(stderr).lines();
        for line in lines.by_ref() {
            let line = line?;
            if let Some(port) = line.strip_prefix("Allocated port ").and_then(|r| r.split_whitespace().next())
            {
                writeln!(stdin, "{port}")?;
                break;
            }
        }
        lines.map_while(std::result::Result::ok).for_each(|l| eprintln!("{l}")); // until ssh ends
        Ok(child.wait()?.success())
    };
    let left = tokio::task::spawn_blocking(run).await.map_err(|e| Error::Failed(format!("ssh: {e}")))?;
    left.map_err(|e| Error::Failed(format!("ssh: {e}")))
}
