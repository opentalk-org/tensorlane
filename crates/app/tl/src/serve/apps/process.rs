//! One app of a Workbench as processes, and the way to its page.
use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process_group};
use tl_cli::LocalProject;
use tl_core::{Error, Result, invalid, runtime};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};

/// How long an app may take until its page answers, and to stop.
const START: Duration = Duration::from_secs(30);
const STOP: Duration = Duration::from_secs(8);
const POLL: Duration = Duration::from_millis(50);
/// The end of what an app prints, which says why it failed.
const LINES: usize = 40;
const LINE_CHARS: usize = 500;
/// Longer lines count as several, so that no output fills the memory.
const LINE_BYTES: u64 = 64 << 10;
/// Connections to the page of one app at once.
const LINKS: usize = 256;

type Output = Arc<Mutex<VecDeque<String>>>;

pub(super) struct Running {
    /// The port at the address of the Workbench that leads to the page of the app.
    pub port: u16,
    pub stop: watch::Sender<bool>,
    pub task: JoinHandle<()>,
}

/// Why an app did not start, and the end of what it printed.
pub(super) struct Failed {
    pub error: Error,
    pub output: Vec<String>,
}

impl From<Error> for Failed {
    fn from(error: Error) -> Self {
        Self { error, output: Vec::new() }
    }
}

/// The binary that runs here. On Linux this link leads to it also after somebody replaced its file, when
/// `current_exe` would name a path that is gone.
fn this_binary() -> Result<PathBuf> {
    if cfg!(target_os = "linux") {
        Ok("/proc/self/exe".into())
    } else {
        std::env::current_exe().map_err(runtime)
    }
}

/// Run an app until its page accepts connections, or `refused` says why it may no longer.
pub(super) async fn launch(
    project: &LocalProject,
    (_, name, branch): &super::Key,
    ip: IpAddr,
    refused: impl Future<Output = Error>,
) -> std::result::Result<Running, Failed> {
    let mut command = Command::new(this_binary()?);
    command.args(["--json", "app", "run", "--until-stdin-closes"]).arg(format!("--branch={branch}"));
    let store = match &project.bucket {
        Some(bucket) => format!("bucket:{bucket}").into(),
        None => std::path::absolute(&project.store).map_err(runtime)?,
    };
    command.arg("--store").arg(store).args(["--", name]);
    command.current_dir(&project.root).kill_on_drop(true);
    command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
    // Ctrl+C in the terminal is for the window, which then stops its apps in order.
    let mut child = command.process_group(0).spawn().map_err(runtime)?;
    // Whatever way this ends, no process that the app started outlives it.
    let group = Group::of(&child);
    // `Child::wait` closes the input that it finds, which would stop the app.
    let input = child.stdin.take();
    let missing = || runtime("the app has no output");
    let (stdout, stderr) =
        (child.stdout.take().ok_or_else(missing)?, child.stderr.take().ok_or_else(missing)?);
    let (output, (found, mut address)) = (Output::default(), watch::channel(None));
    let mut readers = JoinSet::new();
    readers.spawn(read(stdout, output.clone(), Some(found)));
    readers.spawn(read(stderr, output.clone(), None));

    let ready = async {
        loop {
            let page = *address.borrow_and_update();
            match page {
                Some(page) if TcpStream::connect(page).await.is_ok() => return page,
                Some(_) => sleep(POLL).await,
                None if address.changed().await.is_err() => std::future::pending().await,
                None => {}
            }
        }
    };
    let page = tokio::select! {
        page = ready => page,
        _ = child.wait() => {
            // Its last words may still be on their way. What it left behind would hold the pipes open.
            drop(group);
            let _all_read = timeout(Duration::from_secs(1), async {
                while readers.join_next().await.is_some() {}
            }).await;
            return Err(said(&output, "the app stopped while it started"));
        }
        () = sleep(START) => {
            end(child, input).await;
            return Err(said(&output, "the app does not listen on the address in HOST and PORT"));
        }
        why = refused => {
            end(child, input).await;
            return Err(why.into());
        }
    };
    let listener = TcpListener::bind(SocketAddr::new(ip, 0)).await.map_err(runtime)?;
    let port = listener.local_addr().map_err(runtime)?.port();
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(async move {
        supervise(&mut child, &listener, page, stopped).await;
        drop(listener);
        end(child, input).await;
        drop(group);
        drop(readers);
    });
    Ok(Running { port, stop, task })
}

/// The address in the line that says where the page is. That line also has the token of the app.
fn page(line: &str) -> Option<SocketAddr> {
    let ready: serde_json::Value = serde_json::from_str(line).ok()?;
    ready["page"].as_str()?.parse().ok()
}

/// Keep the end of what an app prints, without the line with its token.
async fn read(
    pipe: impl AsyncRead + Unpin,
    output: Output,
    found: Option<watch::Sender<Option<SocketAddr>>>,
) {
    let mut pipe = BufReader::new(pipe);
    let mut line = Vec::new();
    loop {
        line.clear();
        match (&mut pipe).take(LINE_BYTES).read_until(b'\n', &mut line).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let text = String::from_utf8_lossy(&line);
        let text = text.trim_end();
        if let Some(found) = &found
            && found.borrow().is_none()
            && let Some(page) = page(text)
        {
            found.send_replace(Some(page));
            continue;
        }
        let mut output = output.lock().unwrap_or_else(PoisonError::into_inner);
        if output.len() == LINES {
            output.pop_front();
        }
        output.push_back(text.chars().take(LINE_CHARS).collect());
    }
}

fn said(output: &Output, problem: &str) -> Failed {
    let output = output.lock().unwrap_or_else(PoisonError::into_inner);
    Failed { error: invalid(problem), output: output.iter().cloned().collect() }
}

/// The processes of one app: `tl app run`, and whatever stays in its group.
struct Group(Option<Pid>);

impl Group {
    fn of(leader: &Child) -> Self {
        Self(leader.id().and_then(|pid| Pid::from_raw(i32::try_from(pid).ok()?)))
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        // It fails once nobody is left in it.
        let _gone = self.0.map(|group| kill_process_group(group, Signal::KILL));
    }
}

/// `tl app run` stops its app and ends once its input closes.
async fn end(mut child: Child, input: Option<ChildStdin>) {
    drop(input);
    if timeout(STOP, child.wait()).await.is_err()
        && let Err(error) = child.kill().await
    {
        eprintln!("cannot stop an app: {error}");
    }
}

/// Lead connections to the page until the app ends or somebody stops it. Their bytes pass as they are, so streams
/// and WebSockets work as they do without a Workbench.
async fn supervise(
    child: &mut Child,
    listener: &TcpListener,
    page: SocketAddr,
    mut stopped: watch::Receiver<bool>,
) {
    let mut links = JoinSet::new();
    loop {
        tokio::select! {
            _ = child.wait() => return,
            // The sender is gone as well once nobody can stop it any more.
            _ = stopped.changed() => return,
            Some(_) = links.join_next() => {}
            socket = listener.accept(), if links.len() < LINKS => {
                let Ok((mut socket, _)) = socket else { sleep(POLL).await; continue };
                links.spawn(async move {
                    if let Ok(mut app) = TcpStream::connect(page).await {
                        // Either side may leave whenever it wants.
                        let _left = copy_bidirectional(&mut socket, &mut app).await;
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn output_ends_with_what_was_said_last_and_has_no_token() {
        let mut text = String::from("{\"token\":\"secret\",\"page\":\"127.0.0.1:7\"}\n");
        for line in 0..LINES + 5 {
            text += &format!("{line} {}\n", "x".repeat(LINE_CHARS));
        }
        let (output, (found, address)) = (Output::default(), watch::channel(None));
        read(text.as_bytes(), output.clone(), Some(found)).await;
        assert_eq!(*address.borrow(), Some("127.0.0.1:7".parse().unwrap()));
        let kept = output.lock().unwrap();
        assert_eq!((kept.len(), kept[0].starts_with("5 ")), (LINES, true));
        assert!(kept.iter().all(|line| line.chars().count() == LINE_CHARS && !line.contains("secret")));
    }
}
