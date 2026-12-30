//! Ctrl-C for all of one command, from its first press on.
use std::time::Duration;

use tl_core::{Result, runtime};
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::time::timeout;

pub(super) struct Stop {
    signal: Signal,
    pressed: bool,
}

impl Stop {
    /// From here on Ctrl-C ends what uses this instead of the process.
    pub fn new() -> Result<Self> {
        Ok(Self { signal: signal(SignalKind::interrupt()).map_err(runtime)?, pressed: false })
    }

    /// Wait for Ctrl-C. One that was pressed before counts for good.
    async fn pressed(&mut self) {
        if !self.pressed {
            self.signal.recv().await;
            self.pressed = true;
        }
    }

    /// Wait, and say whether Ctrl-C was pressed.
    pub async fn within(&mut self, wait: Duration) -> bool {
        timeout(wait, self.pressed()).await.is_ok()
    }

    /// Work that can be given up at any point, or `None` once Ctrl-C is pressed.
    pub async fn unless<T>(&mut self, work: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.pressed() => None,
            done = work => Some(done),
        }
    }
}
