//! The in-memory carrier: messages pass by value between two links of one process, and
//! `Faults` hold, cut or delay its streams by name for tests.

use crate::stream::{Event, Inlet};
use crate::{Link, Out, QUEUE};
use fg_model::wire::Msg;
use fg_model::{Error, Result};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

/// A fault on in-memory streams.
#[derive(Clone, PartialEq, Debug)]
pub enum Fault {
    /// Sends wait until the fault is cleared.
    Hold,
    /// Sends fail, and so does the peer's reader.
    Cut,
    /// Each send waits this long first.
    Delay(Duration),
}

/// The faults of in-memory links, by stream-name prefix; clones share them.
#[derive(Clone, Default, Debug)]
pub struct Faults(Arc<(Mutex<Rules>, Notify)>);

#[derive(Default, Debug)]
struct Rules {
    faults: Vec<(String, Fault)>,
    /// The streams of sends now held, once per send.
    held: Vec<String>,
    /// Messages sent, by variant name (the kinds `count` names; the rest are `Other`).
    sent: std::collections::BTreeMap<String, u64>,
}

impl Faults {
    pub fn inject(&self, prefix: &str, fault: Fault) {
        self.rules().faults.push((prefix.to_owned(), fault));
    }

    pub fn clear(&self, prefix: &str) {
        self.rules().faults.retain(|(p, _)| p != prefix);
        self.0.1.notify_waiters();
    }

    /// Sends now held on streams named with `prefix`.
    pub fn held(&self, prefix: &str) -> usize {
        self.held_on(prefix).len()
    }

    /// The streams named with `prefix` whose sends are held now, once per held send.
    pub fn held_on(&self, prefix: &str) -> Vec<String> {
        let rules = self.rules();
        rules.held.iter().filter(|n| n.starts_with(prefix)).cloned().collect()
    }

    /// Messages of variant `kind` (as `"Lease"`) sent on links with these faults so far.
    pub fn sent(&self, kind: &str) -> u64 {
        self.rules().sent.get(kind).copied().unwrap_or(0)
    }

    pub(crate) fn count(&self, msg: &Msg) {
        let kind = match msg {
            Msg::Lease(_) => "Lease",
            Msg::Part(_) => "Part",
            Msg::Ids(_) => "Ids",
            Msg::Ack { .. } => "Ack",
            Msg::Notice(_) => "Notice",
            Msg::Fence(_) => "Fence",
            Msg::Ended(_) => "Ended",
            Msg::Rows { .. } => "Rows",
            Msg::Rpc(_) => "Rpc",
            Msg::Reply(_) => "Reply",
            Msg::Batch(_) => "Batch",
            _ => "Other",
        };
        *self.rules().sent.entry(kind.to_owned()).or_default() += 1;
    }

    fn rules(&self) -> MutexGuard<'_, Rules> {
        self.0.0.lock().unwrap()
    }

    /// Applies the first fault whose prefix names this stream.
    pub(crate) async fn gate(&self, name: &str) -> Result<()> {
        loop {
            let cleared = self.0.1.notified();
            let fault = {
                let mut rules = self.rules();
                let fault = rules.faults.iter().find(|(p, _)| name.starts_with(p));
                let fault = fault.map(|(_, f)| f.clone());
                if fault == Some(Fault::Hold) {
                    rules.held.push(name.to_owned());
                }
                fault
            };
            match fault {
                None => break,
                Some(Fault::Delay(d)) => break tokio::time::sleep(d).await,
                Some(Fault::Cut) => return Err(Error::Transient(format!("stream {name} cut"))),
                Some(Fault::Hold) => {
                    let _held = Held(self, name);
                    cleared.await;
                }
            }
        }
        Ok(())
    }
}

/// A held send, counted until it resumes or is dropped.
struct Held<'a>(&'a Faults, &'a str);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let mut rules = self.0.rules();
        let at = rules.held.iter().position(|n| n == self.1).expect("held");
        rules.held.swap_remove(at);
    }
}

/// Two links joined in memory.
pub(crate) fn pair(faults: Faults) -> (Link, Link) {
    let (to_b, from_a) = mpsc::channel(QUEUE);
    let (to_a, from_b) = mpsc::channel(QUEUE);
    let (a, a_in) = Link::new(Out::Mem(to_b), 0, faults.clone());
    let (b, b_in) = Link::new(Out::Mem(to_a), 1, faults);
    tokio::spawn(mem_reader(from_b, a_in));
    tokio::spawn(mem_reader(from_a, b_in));
    (a, b)
}

async fn mem_reader(mut rx: mpsc::Receiver<Event>, inlet: Inlet) {
    while let Some(event) = rx.recv().await {
        inlet.deliver(event).await;
    }
    inlet.lost("link closed");
}
