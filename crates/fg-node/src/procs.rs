//! The process table (core-model §5): worker slots as plain OS processes, launched by language tag.
//!
//! A launcher row maps a language tag to the argv that starts a worker; Python is one row. Each
//! spawn binds a fresh unix socket (memfd carrier) and passes its path in `fg_link::WORKER_ENV`;
//! the worker dials it and serves calls on the streams the node opens. Workers lead their own
//! session (`setsid`), die with the spawning thread (`PDEATHSIG`), are the first OOM victims
//! (`oom_score_adj=1000`), and the node is their subreaper. Idle slots are reused across leases
//! and exit after `idle`; a slot whose call stream failed is killed. A `Caller` pipelines up to
//! `IN_FLIGHT` calls on one worker stream and matches replies by order; a lost worker answers
//! every waiting call with a transient error, which the Cell driver records per row.

use fg_link::{Carrier, Link, Listener, Stream};
use fg_model::wire::{Call, Msg};
use fg_model::{Error, Result};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::io::unix::AsyncFd;
use tokio::sync::{mpsc, oneshot};

/// Unanswered calls per worker stream.
const IN_FLIGHT: usize = 4;
/// Time a stopped worker gets between SIGTERM and SIGKILL.
const GRACE: Duration = Duration::from_secs(2);

/// One row of the launcher table.
#[derive(Clone, Debug)]
pub struct Launcher {
    pub lang: String,
    pub argv: Vec<String>,
}

impl Launcher {
    /// The Python row: `interpreter` from the worker's uv environment.
    pub fn python(interpreter: &str) -> Launcher {
        let argv = [interpreter, "-m", "fieldgraph.worker"].map(str::to_owned).to_vec();
        Launcher { lang: "python".into(), argv }
    }
}

/// A running worker process and its link; its pidfd turns readable when it exits.
pub struct Worker {
    lang: String,
    child: Child,
    exited: AsyncFd<OwnedFd>,
    link: Link,
}

pub struct Procs {
    launchers: Vec<Launcher>,
    idle: Duration,
    dir: tempfile::TempDir,
    spawned: AtomicU64,
    pool: Mutex<Vec<(Instant, Worker)>>,
}

impl Procs {
    /// Makes this process the subreaper of the workers it spawns.
    pub fn new(launchers: Vec<Launcher>, idle: Duration) -> Result<Procs> {
        if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1) } != 0 {
            return Err(Error::Failed(format!("subreaper: {}", std::io::Error::last_os_error())));
        }
        let dir = tempfile::tempdir().map_err(|e| Error::Failed(format!("worker sockets: {e}")))?;
        let (spawned, pool) = Default::default();
        Ok(Procs { launchers, idle, dir, spawned, pool })
    }

    /// An idle worker of `lang`, or a new one.
    pub async fn take(&self, lang: &str) -> Result<Worker> {
        let reused = {
            let mut pool = self.pool.lock().unwrap();
            pool.iter().position(|(_, w)| w.lang == lang).map(|i| pool.swap_remove(i).1)
        };
        match reused {
            Some(w) => Ok(w),
            None => self.spawn(lang).await,
        }
    }

    /// Returns a healthy worker to the pool.
    pub fn give(&self, w: Worker) {
        self.pool.lock().unwrap().push((Instant::now(), w));
    }

    /// Stops the workers idle for `idle` or longer.
    pub async fn reap(&self) {
        let expired: Vec<Worker> = {
            let mut pool = self.pool.lock().unwrap();
            let (old, kept) =
                std::mem::take(&mut *pool).into_iter().partition(|(at, _)| at.elapsed() >= self.idle);
            *pool = kept;
            old.into_iter().map(|(_, w)| w).collect()
        };
        futures::future::join_all(expired.into_iter().map(Worker::kill)).await;
    }

    async fn spawn(&self, lang: &str) -> Result<Worker> {
        let launcher = self.launchers.iter().find(|l| l.lang == lang);
        let launcher = launcher.ok_or_else(|| Error::Invalid(format!("no worker launcher for {lang:?}")))?;
        let socket = self.dir.path().join(format!("w{}.sock", self.spawned.fetch_add(1, Relaxed)));
        let listener = Listener::bind(&socket, Carrier::Memfd).await?;
        let mut cmd = Command::new(&launcher.argv[0]);
        cmd.args(&launcher.argv[1..]).env(fg_link::WORKER_ENV, &socket);
        unsafe { cmd.pre_exec(isolate) };
        let failed = |e: &dyn std::fmt::Display| Error::Failed(format!("worker {lang}: {e}"));
        let child = cmd.spawn().map_err(|e| failed(&e))?;
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, child.id(), 0) };
        let fd = match fd >= 0 {
            true => unsafe { OwnedFd::from_raw_fd(fd as i32) },
            false => return Err(failed(&std::io::Error::last_os_error())),
        };
        let exited = unsafe { AsyncFd::register(fd) }.map_err(|e| failed(&e))?;
        let link = tokio::select! {
            link = listener.accept() => link,
            _ = exited.readable() => Err(failed(&"exited before dialing")),
        };
        drop(std::fs::remove_file(&socket));
        Ok(Worker { lang: lang.to_owned(), child, exited, link: link? })
    }
}

/// Runs in the child between fork and exec, so it only makes async-signal-safe calls.
fn isolate() -> std::io::Result<()> {
    let err = std::io::Error::last_os_error;
    unsafe {
        if libc::setsid() < 0 || libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
            return Err(err());
        }
        let fd = libc::open(c"/proc/self/oom_score_adj".as_ptr(), libc::O_WRONLY);
        if fd < 0 || libc::write(fd, b"1000".as_ptr().cast(), 4) != 4 {
            return Err(err());
        }
        libc::close(fd);
    }
    Ok(())
}

impl Worker {
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn link(&self) -> &Link {
        &self.link
    }

    /// SIGTERM to the worker's process group, then SIGKILL after the grace time; reaps it.
    pub async fn kill(mut self) {
        let group = -(self.pid() as i32);
        unsafe { libc::kill(group, libc::SIGTERM) };
        if tokio::time::timeout(GRACE, self.exited.readable()).await.is_err() {
            unsafe { libc::kill(group, libc::SIGKILL) };
            drop(self.exited.readable().await);
        }
        drop(self.child.wait());
    }
}

type Reply = oneshot::Sender<Result<Msg>>;

/// One worker call stream: calls go out in order and replies come back in the same order. `up`
/// turns false once the stream fails.
pub(crate) struct Caller {
    calls: mpsc::Sender<(Call, Reply)>,
    up: Arc<AtomicBool>,
}

impl Caller {
    pub(crate) fn up(&self) -> bool {
        self.up.load(Relaxed)
    }

    pub(crate) fn open(stream: Stream) -> Caller {
        let (calls, mut queued) = mpsc::channel::<(Call, Reply)>(IN_FLIGHT);
        let (sent, mut waiting) = mpsc::channel::<Reply>(IN_FLIGHT);
        let (stream, up) = (Arc::new(stream), Arc::new(AtomicBool::new(true)));
        let (replies, sending, reading) = (stream.clone(), up.clone(), up.clone());
        tokio::spawn(async move {
            while let Some((call, reply)) = queued.recv().await {
                match stream.send(Msg::Call(call)).await {
                    Ok(()) => sent.send(reply).await.expect("the reply reader outlives the sender"),
                    Err(e) => {
                        sending.store(false, Relaxed);
                        drop(reply.send(Err(e)));
                    }
                }
            }
            stream.close().await;
        });
        tokio::spawn(async move {
            while let Some(reply) = waiting.recv().await {
                let gone = || Error::Transient("the worker closed its call stream".into());
                let got = replies.recv().await.and_then(|m| m.ok_or_else(gone));
                reading.fetch_and(got.is_ok(), Relaxed);
                drop(reply.send(got));
            }
        });
        Caller { calls, up }
    }

    pub(crate) async fn call(&self, call: Call) -> Result<Msg> {
        let (reply, rx) = oneshot::channel();
        self.calls.send((call, reply)).await.expect("the sender task runs while the caller lives");
        rx.await.expect("every queued call is answered")
    }
}

#[cfg(test)]
#[path = "tests/procs.rs"]
mod tests;
