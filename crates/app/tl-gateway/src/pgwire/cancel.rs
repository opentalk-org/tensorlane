//! Queries that another connection may cancel. A client learns a process and a key when it connects, and whoever
//! names both cancels what that connection runs.
use std::{
    fs::File,
    io::Read,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tl_core::{Map, Result, runtime};
use tokio::sync::oneshot;

/// What names a connection. The process is no real one, and the key is secret.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BackendKey {
    pub process: u32,
    pub secret: u32,
}

struct Entry {
    secret: u32,
    /// Ends the query that runs now.
    running: Option<oneshot::Sender<()>>,
}

/// The connections of one server by their process.
#[derive(Default)]
pub(super) struct Cancels(Mutex<Map<u32, Entry>>);

/// A connection that others can cancel for as long as this exists.
pub(super) struct Cancellable {
    all: Arc<Cancels>,
    pub key: BackendKey,
}

fn random() -> Result<[u8; 8]> {
    let mut bytes = [0; 8];
    let filled = File::open("/dev/urandom").and_then(|mut system| system.read_exact(&mut bytes));
    filled.map_err(|error| runtime(format!("the system has no random numbers: {error}")))?;
    Ok(bytes)
}

impl Cancels {
    fn entries(&self) -> MutexGuard<'_, Map<u32, Entry>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn register(self: &Arc<Self>) -> Result<Cancellable> {
        loop {
            let [a, b, c, d, secret @ ..] = random()?;
            // Clients read both as signed numbers, and some take zero for none.
            let process = u32::from_be_bytes([a, b, c, d]) >> 1;
            let key = BackendKey { process, secret: u32::from_be_bytes(secret) };
            let mut entries = self.entries();
            if key.process != 0 && key.secret != 0 && !entries.contains_key(&key.process) {
                entries.insert(key.process, Entry { secret: key.secret, running: None });
                return Ok(Cancellable { all: self.clone(), key });
            }
        }
    }

    /// Cancel what a connection runs. A wrong key and an idle connection change nothing, and nobody is told.
    pub fn cancel(&self, key: BackendKey) {
        let mut entries = self.entries();
        let entry = entries.get_mut(&key.process).filter(|entry| entry.secret == key.secret);
        if let Some(running) = entry.and_then(|entry| entry.running.take()) {
            // The query may have ended just now.
            let _ = running.send(());
        }
    }
}

impl Cancellable {
    /// Run a query until it ends, or return `None` once somebody cancels it.
    pub async fn run<T>(&self, query: impl Future<Output = T>) -> Option<T> {
        let (running, cancelled) = oneshot::channel();
        if let Some(entry) = self.all.entries().get_mut(&self.key.process) {
            entry.running = Some(running);
        }
        // A request that comes later finds no receiver, so it never hits the next query.
        tokio::select! {
            Ok(()) = cancelled => None,
            result = query => Some(result),
        }
    }
}

impl Drop for Cancellable {
    fn drop(&mut self) {
        self.all.entries().remove(&self.key.process);
    }
}

#[tokio::test]
async fn a_key_cancels_only_what_its_connection_runs_now() {
    let all = Arc::new(Cancels::default());
    let (one, two) = (all.register().unwrap(), all.register().unwrap());
    assert_ne!(one.key.process, two.key.process);
    let forever = std::future::pending::<()>;
    // Nothing runs yet, so this is too early for the query below.
    all.cancel(one.key);
    let wrong = BackendKey { secret: one.key.secret ^ 1, ..one.key };
    let mut first = std::pin::pin!(one.run(forever()));
    let mut second = std::pin::pin!(two.run(forever()));
    assert!(futures_util::poll!(&mut first).is_pending() && futures_util::poll!(&mut second).is_pending());
    all.cancel(wrong);
    assert!(futures_util::poll!(&mut first).is_pending());
    all.cancel(one.key);
    assert_eq!(first.await, None);
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(one.run(async { 7 }).await, Some(7));
    all.cancel(one.key);
    assert_eq!(one.run(async { 8 }).await, Some(8));
}

#[test]
fn a_closed_connection_leaves_nothing_behind() {
    let all = Arc::new(Cancels::default());
    let (one, _two) = (all.register().unwrap(), all.register().unwrap());
    drop(one);
    assert_eq!(all.entries().len(), 1);
}
