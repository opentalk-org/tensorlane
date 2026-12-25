//! A handler that waits for its caller: an actor session between two calls,
//! or a hosted edit. A hosted edit's rows go from the
//! caller straight to storage, so the handler pauses for each upload. HTTP
//! cannot pause inside one request: the answer ends with `{"Continue":id}`
//! and a `Continue` request resumes the same handler.
use super::exchange::{Running, Turn};
use std::{collections::BTreeMap, sync::Mutex};
use tl_core::{Error, Result, runtime};
use tokio::sync::mpsc;

/// Requests waiting at once in one process.
const WAITING: usize = 256;

/// Who may resume it: the same caller in the same project.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Holder {
    pub project: String,
    pub principal: String,
}

pub(super) struct Waiting {
    pub holder: Holder,
    pub running: Running,
    pub turns: mpsc::Sender<Turn>,
}

pub(super) fn missing() -> Error {
    Error::NotFound("this request is no longer waiting; start it again".into())
}

#[derive(Default)]
pub(crate) struct Parked {
    waiting: Mutex<BTreeMap<String, Waiting>>,
    /// Inputs of the actor calls running now.
    pub(super) feeds: super::feed::Feeds,
}

impl Parked {
    pub(super) fn park(&self, id: String, waiting: Waiting) -> Result<()> {
        let mut parked = self.waiting.lock().map_err(|_| runtime("poisoned waiting requests"))?;
        // A handler whose caller never came back ended by itself.
        parked.retain(|_, waiting| !waiting.running.finished());
        if parked.len() >= WAITING {
            return Err(runtime("too many requests are waiting; retry shortly"));
        }
        parked.insert(id, waiting);
        Ok(())
    }

    pub(super) fn resume(&self, id: &str, holder: &Holder) -> Result<Waiting> {
        let mut parked = self.waiting.lock().map_err(|_| runtime("poisoned waiting requests"))?;
        // Another caller's request looks the same as none.
        if parked.get(id).is_none_or(|waiting| waiting.holder != *holder || waiting.running.finished()) {
            return Err(missing());
        }
        parked.remove(id).ok_or_else(missing)
    }
}
