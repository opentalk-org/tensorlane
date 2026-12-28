//! Apps the scanning Workbench runs beside itself: each is a `tl app run`
//! child in its project's folder. A page of an app is code the Workbench does
//! not trust, so it gets a port and with it a browser origin of its own.
use serde_json::Value;
use std::{
    collections::VecDeque,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tl_api::{Program, ProgramChange, ProgramState};
use tl_core::{Map, Result, invalid, runtime};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, BufReader, copy_bidirectional},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdin, Command},
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};

/// How long an app may take to accept its first connection, and to stop.
const START: Duration = Duration::from_secs(30);
const STOP: Duration = Duration::from_secs(8);
/// The end of an app's output, which says why it failed.
const LINES: usize = 40;
const LINE_CHARS: usize = 500;

type Output = Arc<Mutex<VecDeque<String>>>;
/// Why an app did not start: the problem and the end of the app's output.
struct Failed {
    error: tl_core::Error,
    output: Vec<String>,
}

impl From<tl_core::Error> for Failed {
    fn from(error: tl_core::Error) -> Self {
        Failed { error, output: Vec::new() }
    }
}

/// Project, app and branch.
type Key = (String, String, String);

struct Running {
    /// The port of the Workbench's address that leads to the app's page.
    port: u16,
    stop: watch::Sender<()>,
    task: JoinHandle<()>,
}

/// One project's checkout as the scan resolved it.
pub(crate) struct Place<'a> {
    pub project: &'a str,
    pub root: &'a Path,
    pub store: &'a Path,
}

#[derive(Default)]
pub(crate) struct Apps {
    /// Where the window listens: an app is reachable exactly where it is.
    ip: OnceLock<IpAddr>,
    running: Mutex<Map<Key, Running>>,
    /// Serializes starting, so one app never starts twice.
    starting: tokio::sync::Mutex<()>,
}

impl Apps {
    pub(super) fn listen_on(&self, ip: IpAddr) {
        let _ = self.ip.set(ip);
    }

    fn port(&self, key: &Key) -> Option<u16> {
        let mut running = self.running.lock().unwrap_or_else(|e| e.into_inner());
        running.retain(|_, app| !app.task.is_finished());
        running.get(key).map(|app| app.port)
    }

    pub(super) async fn run(&self, place: Place<'_>, program: Program) -> Result<ProgramState> {
        let key = (place.project.to_owned(), program.name, program.branch);
        match program.change {
            ProgramChange::Status => {}
            ProgramChange::Start => match self.start(&place, &key).await {
                Err(Failed { error, output }) if !output.is_empty() => {
                    return Ok(ProgramState { port: None, error: Some(error.to_string()), output });
                }
                started => started.map_err(|failed| failed.error)?,
            },
            ProgramChange::Stop => {
                let app = self.running.lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
                if let Some(app) = app {
                    let _ = app.stop.send(());
                    let _ = app.task.await;
                }
            }
        }
        Ok(ProgramState { port: self.port(&key), ..Default::default() })
    }

    async fn start(&self, place: &Place<'_>, key: &Key) -> std::result::Result<(), Failed> {
        let _starting = self.starting.lock().await;
        if self.port(key).is_some() {
            return Ok(());
        }
        let ip = self.ip.get().copied().unwrap_or(Ipv4Addr::LOCALHOST.into());
        let app = launch(place, &key.1, &key.2, ip).await?;
        self.running.lock().unwrap_or_else(|e| e.into_inner()).insert(key.clone(), app);
        Ok(())
    }

    /// Stop every app. Call this before the owners stop: a running app would
    /// look for its next owner and start a private host.
    pub(crate) async fn close(&self) {
        let running = std::mem::take(&mut *self.running.lock().unwrap_or_else(|e| e.into_inner()));
        for app in running.values() {
            let _ = app.stop.send(());
        }
        for app in running.into_values() {
            let _ = app.task.await;
        }
    }
}

/// Run `tl app run` until its page accepts connections.
async fn launch(
    place: &Place<'_>,
    name: &str,
    branch: &str,
    ip: IpAddr,
) -> std::result::Result<Running, Failed> {
    // The running image, even after the file on disk was replaced.
    let mut child = Command::new("/proc/self/exe")
        .args(["--json", "app", "run", "--until-stdin-closes", "--branch", branch, "--store"])
        .arg(place.store)
        .args(["--", name])
        .current_dir(place.root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(runtime)?;
    // `Child::wait` closes the input it finds, and that would stop the app.
    let input = child.stdin.take();
    let output = Output::default();
    let (found, mut address) = watch::channel(None);
    let missing = || runtime("the app has no output pipe");
    let stdout = child.stdout.take().ok_or_else(missing)?;
    let stderr = child.stderr.take().ok_or_else(missing)?;
    tokio::spawn(read(stdout, output.clone(), Some(found)));
    tokio::spawn(read(stderr, output.clone(), None));

    let ready = async {
        loop {
            let page = *address.borrow_and_update();
            match page {
                Some(page) if TcpStream::connect(page).await.is_ok() => return page,
                Some(_) => sleep(Duration::from_millis(50)).await,
                None if address.changed().await.is_err() => std::future::pending().await,
                None => {}
            }
        }
    };
    let page = tokio::select! {
        page = ready => page,
        _ = child.wait() => {
            // Its last words may still be in the pipe.
            sleep(Duration::from_millis(100)).await;
            return Err(said(&output, "the app stopped while starting"));
        }
        () = sleep(START) => {
            end(child, input).await;
            return Err(said(&output, "the app did not listen on the address in HOST and PORT"));
        }
    };
    let listener = TcpListener::bind(SocketAddr::new(ip, 0)).await.map_err(runtime)?;
    let port = listener.local_addr().map_err(runtime)?.port();
    let (stop, stopped) = watch::channel(());
    let task = tokio::spawn(supervise(child, input, listener, page, stopped));
    Ok(Running { port, stop, task })
}

/// Find the page's address in the line that also carries the app's token,
/// which `output` never holds; keep the end of the rest.
async fn read(
    pipe: impl AsyncRead + Unpin,
    output: Output,
    mut found: Option<watch::Sender<Option<SocketAddr>>>,
) {
    let mut lines = BufReader::new(pipe).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Some(found) = &found
            && found.borrow().is_none()
            && let Ok(ready) = serde_json::from_str::<Value>(&line)
            && let Some(page) = ready["page"].as_str().and_then(|page| page.parse().ok())
        {
            found.send_replace(Some(page));
            continue;
        }
        let mut output = output.lock().unwrap_or_else(|e| e.into_inner());
        if output.len() == LINES {
            output.pop_front();
        }
        output.push_back(line.chars().take(LINE_CHARS).collect());
    }
    // Closed output is no reason to forget the address.
    if let Some(found) = found.take() {
        found.closed().await;
    }
}

fn said(output: &Output, problem: &str) -> Failed {
    let output = output.lock().unwrap_or_else(|e| e.into_inner());
    Failed { error: invalid(problem), output: output.iter().cloned().collect() }
}

/// Closing its input asks `tl app run` to stop the app and leave.
async fn end(mut child: Child, input: Option<ChildStdin>) {
    drop(input);
    if timeout(STOP, child.wait()).await.is_err() {
        let _ = child.kill().await;
    }
}

/// Lead the window's port to the app's page until either side ends. Bytes pass
/// unread, so streams and WebSockets work as they do without the Workbench.
async fn supervise(
    mut child: Child,
    input: Option<ChildStdin>,
    listener: TcpListener,
    page: SocketAddr,
    mut stopped: watch::Receiver<()>,
) {
    let mut links = JoinSet::new();
    loop {
        tokio::select! {
            _ = child.wait() => return,
            _ = stopped.changed() => break,
            Some(_) = links.join_next() => {}
            socket = listener.accept() => {
                let Ok((mut socket, _)) = socket else { sleep(Duration::from_millis(50)).await; continue };
                links.spawn(async move {
                    if let Ok(mut app) = TcpStream::connect(page).await {
                        let _ = copy_bidirectional(&mut socket, &mut app).await;
                    }
                });
            }
        }
    }
    drop((links, listener));
    end(child, input).await;
}
