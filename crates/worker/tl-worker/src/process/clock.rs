//! The time limit of one attempt. A single deadline covers everything that the worker takes part in.
use std::time::Duration;

use tl_core::{Error, Result};
use tokio::time::{Instant, timeout_at};

/// Why an exchange with a worker ended early.
pub(super) enum Broken {
    /// An error of the host itself, such as a failed sink or input, which no retry of the worker can mend.
    Host(Error),
    Worker(Error),
    TimedOut,
}

pub(super) struct Clock(Option<Instant>);

impl Clock {
    pub fn start(limit: Option<Duration>) -> Self {
        // A limit past the end of time is none.
        Self(limit.and_then(|limit| Instant::now().checked_add(limit)))
    }

    /// Wait for the worker, but not past the deadline.
    pub async fn worker<T>(&self, work: impl Future<Output = Result<T>>) -> std::result::Result<T, Broken> {
        match self.0 {
            None => work.await,
            Some(deadline) => timeout_at(deadline, work).await.map_err(|_| Broken::TimedOut)?,
        }
        .map_err(Broken::Worker)
    }

    /// Work of the host while the worker waits, such as a slow input or consumer. It does not use up the
    /// time of the worker.
    pub async fn host<T>(&mut self, work: impl Future<Output = Result<T>>) -> std::result::Result<T, Broken> {
        let started = Instant::now();
        let result = work.await;
        if let Some(deadline) = &mut self.0 {
            *deadline += started.elapsed();
        }
        result.map_err(Broken::Host)
    }
}
