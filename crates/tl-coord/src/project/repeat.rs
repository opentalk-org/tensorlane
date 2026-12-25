//! A change a client sends again is answered with its first result.
use super::Project;
use std::sync::{Arc, Mutex, PoisonError};
use tl_core::{Hash, Result, Set, runtime};
use tl_run::{Answer, Caller, Once};
use tl_store::Store;
use tokio::sync::watch;

/// The keyed changes running now.
#[derive(Clone)]
pub(super) struct Repeats {
    running: Arc<Mutex<Set<Hash>>>,
    ended: watch::Sender<()>,
}

impl Default for Repeats {
    fn default() -> Self {
        Repeats { running: Default::default(), ended: watch::channel(()).0 }
    }
}

/// Whether a keyed change runs, or was already made.
pub enum Turn {
    First(Running),
    Repeat(Answer, Running),
}

/// Holds the key while its change runs. A repeat waits for the end of it.
pub struct Running {
    repeats: Repeats,
    id: Hash,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.repeats.running.lock().unwrap_or_else(PoisonError::into_inner).remove(&self.id);
        self.repeats.ended.send_replace(());
    }
}

impl<S> Project<S>
where
    Store<S>: Clone + Send + 'static,
{
    pub async fn turn(&self, once: &Once) -> Result<Turn> {
        let mut ended = self.repeats.ended.subscribe();
        loop {
            let free = self
                .repeats
                .running
                .lock()
                .map_err(|_| runtime("poisoned request keys"))?
                .insert(once.id.clone());
            if free {
                break;
            }
            ended.changed().await.map_err(runtime)?;
        }
        let running = Running { repeats: self.repeats.clone(), id: once.id.clone() };
        Ok(match self.store.answered(once)? {
            Some(answer) => Turn::Repeat(answer, running),
            None => Turn::First(running),
        })
    }

    /// Let a change run again whose first result is of no use.
    pub fn unanswer(&self, once: &Once) -> Result<()> {
        self.store.unanswer(once)
    }

    /// Keep the answer of a change that no commit or run records.
    pub fn answer(&self, caller: &Caller, answer: Answer) -> Result<()> {
        match &caller.once {
            Some(once) => self.store.record_answer(once, answer),
            None => Ok(()),
        }
    }
}
