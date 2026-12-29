//! The background server of a local store, for SDKs and apps. It starts when somebody needs it, answers only this
//! user on a Unix socket, and ends when nobody has used it for a while.
use std::fs::{File, TryLockError};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tl_api::{AppAccess, AppRequest, Reply};
use tl_cli::{Endpoint, LocalProject};
use tl_core::{Error, Result, digest, invalid, runtime};
use tl_engine::Engine;
use tl_run::{Caller, StoreId};
use tl_server::{Door, Owner, Server, ServerConfig, random_token};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};

use super::{served, stopped};
use crate::keys::{kek, registry};
use crate::paths::{cache, lock_file, private_dir, private_log, private_socket, read_private, write_private};
use crate::project::{Project, Setup};
use crate::store::{local, open};

/// Tells this binary to be an owner. The value describes the project.
const ASKED: &str = "TL_OWNER";
const IDLE: Duration = Duration::from_secs(30 * 60);
const START: Duration = Duration::from_secs(30);
const STOP: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(25);
/// Most bytes before the first line of an answer ends.
const LINE: usize = 1 << 20;

#[derive(Serialize, Deserialize)]
struct Asked {
    name: String,
    root: PathBuf,
    store: PathBuf,
    branch: String,
}

/// What an owner says about itself, in a file that only this user may read.
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    pid: i32,
    /// The names of its files are only a part of a hash.
    store: StoreId,
    /// Another build may not know the requests of this one.
    build: String,
    /// `tl ui`, which its user stops.
    window: bool,
    root: PathBuf,
    project: String,
    token: String,
}

/// Files of the owner of one store.
struct Files {
    store: StoreId,
    place: PathBuf,
}

impl Files {
    fn of(id: &StoreId) -> Result<Self> {
        let dir = cache()?.join("owners");
        private_dir(&dir)?;
        // The address of a socket has room for about a hundred bytes, and other programs have to connect to it too.
        Ok(Self { store: id.clone(), place: dir.join(&digest("owner-v1", [&id.0])[..12]) })
    }

    fn with(&self, kind: &str) -> PathBuf {
        self.place.with_extension(kind)
    }

    /// The owner holds this lock for as long as it lives.
    fn lock(&self) -> Result<Option<File>> {
        let file = lock_file(&self.with("lock"))?;
        match file.try_lock() {
            Ok(()) => Ok(Some(file)),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(error)) => Err(runtime(error)),
        }
    }

    /// The living owner. One that is still starting has no record yet.
    fn owner(&self) -> Result<Option<Record>> {
        if self.lock()?.is_some() {
            return Ok(None);
        }
        let Some(record) = read_private(&self.with("json"))? else { return Ok(None) };
        let owner: Record = serde_json::from_slice(&record).map_err(runtime)?;
        if owner.store != self.store {
            return Err(runtime(format!("the server of another store holds {}", self.place.display())));
        }
        Ok(Some(owner))
    }
}

fn build() -> Result<String> {
    let path = std::env::current_exe().map_err(runtime)?;
    let meta = path.metadata().map_err(runtime)?;
    let time = meta.modified().map_err(runtime)?.duration_since(UNIX_EPOCH).map_err(runtime)?;
    Ok(format!("{}:{}:{}:{}", path.display(), meta.ino(), meta.len(), time.as_nanos()))
}

pub fn live(id: &StoreId) -> Result<bool> {
    Ok(Files::of(id)?.lock()?.is_none())
}

/// Stop the background owner of a store, and keep others from becoming one.
pub async fn evict(id: &StoreId) -> Result<Seat> {
    stop(id).await?;
    Seat::take(id)?.ok_or_else(|| runtime("somebody uses this store again, try that later"))
}

async fn stop(id: &StoreId) -> Result<()> {
    let files = Files::of(id)?;
    let deadline = Instant::now() + STOP;
    let mut told = None;
    while files.lock()?.is_none() {
        if let Some(owner) = files.owner()?.filter(|owner| told != Some(owner.pid)) {
            if owner.window {
                return Err(invalid("tl ui serves this store, stop it first"));
            }
            let pid =
                rustix::process::Pid::from_raw(owner.pid).ok_or_else(|| runtime("invalid owner record"))?;
            // It may have ended just now.
            let _gone = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
            told = Some(owner.pid);
        }
        if Instant::now() > deadline {
            return Err(runtime("the background server of this store does not stop"));
        }
        sleep(POLL).await;
    }
    Ok(())
}

/// The owner of the store, started if there is none.
async fn ensure(local: &LocalProject, id: &StoreId) -> Result<(Record, PathBuf)> {
    if crate::store::local(&local.store, &local.name)?.known()?.as_ref() != Some(id) {
        return Err(Error::NotFound(format!("the store of {} is gone", local.name)));
    }
    let (files, build) = (Files::of(id)?, build()?);
    let root = local.root.canonicalize().map_err(runtime)?;
    let deadline = Instant::now() + START;
    let mut child = None;
    loop {
        if let Some(owner) = files.owner()? {
            if owner.root != root {
                let path = owner.root.display();
                return Err(invalid(format!("this store is served already with the code of {path}")));
            }
            let socket = files.with("sock");
            if owner.build != build && !owner.window {
                stop(id).await?;
                child = None;
            } else if tl_server::dial(&socket).is_ok() {
                return Ok((owner, socket));
            }
        }
        match &mut child {
            None => child = Some(spawn(local, &root, &files)?),
            Some(running) => {
                // Success means that another owner was faster.
                if let Some(status) = running.try_wait().map_err(runtime)?.filter(|status| !status.success())
                {
                    let log = std::fs::read_to_string(files.with("log")).unwrap_or_default();
                    return Err(runtime(format!("the background server failed ({status}): {}", log.trim())));
                }
            }
        }
        if Instant::now() > deadline {
            return Err(runtime(format!(
                "the background server does not start, see {}",
                files.with("log").display()
            )));
        }
        sleep(POLL).await;
    }
}

/// The runtime waits for the process once it has ended, also when nobody else does.
fn spawn(local: &LocalProject, root: &Path, files: &Files) -> Result<Child> {
    let asked = Asked {
        name: local.name.clone(),
        root: root.to_owned(),
        store: std::path::absolute(&local.store).map_err(runtime)?,
        branch: local.branch.clone(),
    };
    let log = private_log(&files.with("log"))?;
    let mut command = Command::new(std::env::current_exe().map_err(runtime)?);
    command.env(ASKED, serde_json::to_string(&asked).map_err(runtime)?);
    command.current_dir(root).stdin(Stdio::null()).stdout(Stdio::null()).stderr(log);
    // Signals for the terminal of the command that started it are not for the owner.
    command.process_group(0).spawn().map_err(runtime)
}

pub async fn endpoint(local: &LocalProject, id: &StoreId) -> Result<Endpoint> {
    let (owner, socket) = ensure(local, id).await?;
    Ok(Endpoint {
        url: format!("unix:{}", socket.display()),
        token: Some(owner.token),
        ca: None,
        project: Some(owner.project),
    })
}

/// Where another server of this user finds the project.
pub async fn neighbour(local: &LocalProject, id: &StoreId) -> Result<Owner> {
    let (Record { token, project, .. }, socket) = ensure(local, id).await?;
    Ok(Owner { socket, token, project })
}

/// Ask the owner for the token of an app. It is valid while the returned future runs.
pub async fn attach(
    local: &LocalProject,
    id: &StoreId,
    request: AppRequest,
) -> Result<(AppAccess, BoxFuture<'static, ()>)> {
    let (owner, socket) = ensure(local, id).await?;
    let mut address = url::Url::parse("http://localhost/v1").map_err(runtime)?;
    address.path_segments_mut().map_err(|()| runtime("no path"))?.extend([&*owner.project, "App"]);
    // The client connects by a name, which stays short enough as long as this directory is open.
    let (reach, _open) = tl_server::short_address(&socket).map_err(runtime)?;
    let http = reqwest::Client::builder().unix_socket(reach).build().map_err(runtime)?;
    let body = serde_json::to_vec(&request).map_err(runtime)?;
    let asked = http.post(address).bearer_auth(&owner.token).header("content-type", "application/json");
    let mut answer = asked.body(body).send().await.map_err(runtime)?;
    let mut said = Vec::new();
    while !said.contains(&b'\n') && said.len() < LINE {
        let Some(part) = answer.chunk().await.map_err(runtime)? else { break };
        said.extend_from_slice(&part);
    }
    let line = said.split(|byte| *byte == b'\n').next().unwrap_or_default();
    let access = granted(answer.status().as_u16(), line)?;
    let access = AppAccess { url: format!("unix:{}", socket.display()), ..access };
    let held = async move {
        // The lease ends with the connection.
        while let Ok(Some(_)) = answer.chunk().await {}
    };
    Ok((access, Box::pin(held)))
}

/// The answer to an app, which only counts with a good status.
fn granted(status: u16, line: &[u8]) -> Result<AppAccess> {
    let refused =
        || runtime(format!("the background server refused ({status}): {}", String::from_utf8_lossy(line)));
    if status == 200 {
        return match serde_json::from_slice(line) {
            Ok(Reply::App(access)) => Ok(*access),
            Ok(Reply::Failed(error)) => Err(error),
            _ => Err(refused()),
        };
    }
    Err(serde_json::from_slice::<Error>(line).unwrap_or_else(|_| refused()))
}

/// The address of a store on this machine, for as long as it exists.
pub struct Seat {
    files: Files,
    _lock: File,
}

impl Seat {
    /// `None` if the store has an owner already.
    pub fn take(id: &StoreId) -> Result<Option<Self>> {
        let files = Files::of(id)?;
        let Some(lock) = files.lock()? else { return Ok(None) };
        for old in ["json", "sock"] {
            let _none = std::fs::remove_file(files.with(old));
        }
        Ok(Some(Self { files, _lock: lock }))
    }

    /// Listen, and then say so.
    pub fn open(&self, root: &Path, project: &str, token: &str, window: bool) -> Result<Door> {
        let listener = private_socket(&self.files.with("sock"))?;
        let record = Record {
            pid: i32::try_from(std::process::id()).map_err(runtime)?,
            store: self.files.store.clone(),
            build: build()?,
            window,
            root: root.canonicalize().map_err(runtime)?,
            project: project.into(),
            token: token.into(),
        };
        write_private(&self.files.with("json"), &serde_json::to_vec(&record).map_err(runtime)?)?;
        Ok(Door::Unix(listener))
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        for file in ["json", "sock"] {
            let _none = std::fs::remove_file(self.files.with(file));
        }
    }
}

/// The project that this process should own, if it was started for that.
pub fn requested() -> Option<String> {
    std::env::var(ASKED).ok()
}

/// Be the owner until nobody needs it.
pub fn run(asked: &str) -> ExitCode {
    let started = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(runtime);
    match started.and_then(|runtime| runtime.block_on(own(asked))) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn own(asked: &str) -> Result<()> {
    let Asked { name, root, store, branch } = serde_json::from_str(asked).map_err(runtime)?;
    let stopped = stopped()?;
    let store = open(local(&store, &name)?).await?;
    let Some(seat) = Seat::take(&store.id)? else { return Ok(()) };
    let token = random_token()?;
    let (kek, registry) = (kek(&store.id)?, registry(&store, Some(&token))?);
    let project = Arc::new(Project::open(&root, store, Setup::local()?)?);
    let server = Server::new(ServerConfig {
        kek,
        registry,
        projects: vec![served(&project, name.clone(), branch).await?],
        listed: Vec::new(),
        admission: None,
        visitors: None,
        assets: None,
        url: None,
    })?;
    let door = seat.open(&root, &name, &token, false)?;
    let unused = async {
        loop {
            sleep(IDLE / 30).await;
            let caller = Caller::unlimited("owner", project.store.id.clone());
            // A run without a client still needs this process.
            let busy = project.engine.active_runs(&caller).await;
            if server.idle() >= IDLE && busy.is_ok_and(|runs| runs.is_empty()) {
                return;
            }
        }
    };
    let stop = async {
        tokio::select! { () = stopped => {}, () = unused => {} }
    };
    let ended = server.clone().serve(door, stop).await;
    project.executor.worker.stop().await;
    ended
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seat_belongs_to_one_process_part() {
        let id = StoreId(format!("test-{}", std::process::id()));
        let files = Files::of(&id).unwrap();
        let long = Files::of(&StoreId("s".repeat(200))).unwrap();
        assert_eq!(long.place.as_os_str().len(), files.place.as_os_str().len(), "a socket has a short name");
        let seat = Seat::take(&id).unwrap().unwrap();
        assert!(Seat::take(&id).unwrap().is_none(), "the seat is taken");
        assert!(files.owner().unwrap().is_none(), "it has not opened yet");
        let record = |store: &StoreId| Record {
            pid: 1,
            store: store.clone(),
            build: String::new(),
            window: false,
            root: PathBuf::new(),
            project: "demo".into(),
            token: "t".into(),
        };
        let say = |store| {
            write_private(&files.with("json"), &serde_json::to_vec(&record(store)).unwrap()).unwrap();
            files.owner()
        };
        assert_eq!(say(&id).unwrap().unwrap().project, "demo");
        assert!(say(&StoreId("other".into())).err().unwrap().to_string().contains("another store"));
        drop(seat);
        assert!(Seat::take(&id).unwrap().is_some());
        std::fs::remove_file(files.with("lock")).unwrap();
    }

    #[test]
    fn an_app_gets_nothing_from_an_answer_with_an_error() {
        let error = serde_json::to_vec(&Error::PermissionDenied("no".into())).unwrap();
        assert_eq!(granted(403, &error), Err(Error::PermissionDenied("no".into())));
        assert!(granted(502, b"{\"App\":{}}").unwrap_err().to_string().contains("502"));
        assert!(granted(200, b"").is_err());
    }
}
