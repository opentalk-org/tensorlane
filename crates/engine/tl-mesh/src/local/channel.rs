//! Delivery inside one process: payloads change hands without being encoded or copied.
use std::sync::Arc;

use tl_core::{Result, runtime};
use tokio::sync::mpsc;

use crate::credit::{Credit, CreditLease, SharedWindow};
use crate::{StreamFrame, TransportTier};

/// A bounded channel for `StreamFrame`s. The sender waits while `window` is in flight.
pub fn in_process(window: Credit) -> Result<(InProcessSender, InProcessReceiver)> {
    let slots = usize::try_from(window.frames).map_err(runtime)?.min(tokio::sync::Semaphore::MAX_PERMITS);
    let window = Arc::new(SharedWindow::new(window)?);
    let (queue, frames) = mpsc::channel(slots);
    let sender = InProcessSender { queue, window: window.clone() };
    Ok((sender, InProcessReceiver { frames, held: None }))
}

#[derive(Clone)]
pub struct InProcessSender {
    queue: mpsc::Sender<(StreamFrame, CreditLease)>,
    window: Arc<SharedWindow>,
}

impl InProcessSender {
    /// Fails once the receiver is gone.
    pub async fn send(&self, mut frame: StreamFrame) -> Result<()> {
        frame.tier = TransportTier::InProcess;
        let gone = || runtime("the receiver stopped reading");
        let lease = tokio::select! {
            lease = self.window.take(frame.payload.size()) => lease,
            () = self.queue.closed() => return Err(gone()),
        };
        self.queue.send((frame, lease)).await.map_err(|_| gone())
    }
}

pub struct InProcessReceiver {
    frames: mpsc::Receiver<(StreamFrame, CreditLease)>,
    held: Option<CreditLease>,
}

impl InProcessReceiver {
    /// The next frame, or `None` once all senders are gone. Asking for it releases the previous one.
    pub async fn recv(&mut self) -> Result<Option<StreamFrame>> {
        self.held = None;
        let Some((frame, lease)) = self.frames.recv().await else { return Ok(None) };
        self.held = Some(lease);
        Ok(Some(frame))
    }
}
