//! One bounded fragment between a synchronous writer and session credits.
use super::{FRAME_BYTES, Lane};
use std::io::{self, Write};
use tl_core::{Result, runtime};
use tl_net::{Payload, PeerStream};
use tokio::sync::mpsc;

pub(super) async fn plan(lane: &Lane, summary: tl_api::PlanSummary) -> Result<()> {
    encode(lane, tl_api::PLAN_FRAGMENT, move |mut writer| {
        serde_json::to_writer(&mut writer, &summary).map_err(runtime)?;
        writer.flush().map_err(runtime)
    })
    .await
}

pub(super) async fn encode(
    lane: &Lane,
    tag: u8,
    write: impl FnOnce(Fragments) -> Result<()> + Send + 'static,
) -> Result<()> {
    let (sender, mut frames) = mpsc::channel(1);
    let mut remaining = if tag == tl_api::PLAN_FRAGMENT { tl_api::PLAN_BYTES } else { usize::MAX };
    let encoder = tokio::task::spawn_blocking(move || write(Fragments { sender, frame: vec![tag] }));
    while let Some(frame) = frames.recv().await {
        if let Payload::Bytes(data) = &frame {
            remaining = remaining
                .checked_sub(data.len() - 1)
                .ok_or_else(|| tl_core::invalid("plan summary exceeds response budget"))?;
        }
        lane.send(frame).await?;
    }
    encoder.await.map_err(|_| runtime("response encoding task failed"))?
}

pub(super) struct Fragments {
    pub(super) sender: mpsc::Sender<Payload>,
    frame: Vec<u8>,
}

impl Write for Fragments {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = bytes.len().min(FRAME_BYTES - self.frame.len());
        self.frame.extend_from_slice(&bytes[..n]);
        if self.frame.len() == FRAME_BYTES {
            self.flush()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.frame.len() > 1 {
            let tag = self.frame[0];
            let data = std::mem::replace(&mut self.frame, vec![tag]);
            self.sender.blocking_send(Payload::Bytes(data.into())).map_err(|_| io::ErrorKind::BrokenPipe)?;
        }
        Ok(())
    }
}
