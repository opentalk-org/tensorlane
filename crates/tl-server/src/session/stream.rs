//! One bounded fragment between a synchronous writer and session credits.
//! Local Linux Unix streams promote large payloads to sealed `memfd` shared memory.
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
    #[cfg(target_os = "linux")]
    let shared = lane.carrier() == tl_net::Carrier::Unix;
    #[cfg(not(target_os = "linux"))]
    let shared = false;
    let limit = if shared { tl_api::LOCAL_FRAME_BYTES - tl_api::SHARED_HEADER } else { FRAME_BYTES - 1 };
    let mut remaining = if tag == tl_api::PLAN_FRAGMENT { tl_api::PLAN_BYTES } else { usize::MAX };
    let encoder = tokio::task::spawn_blocking(move || {
        write(Fragments { sender, tag, shared, limit, frame: Vec::new() })
    });
    while let Some(frame) = frames.recv().await {
        let len = match &frame {
            Payload::Bytes(data) => data.len().saturating_sub(1),
            #[cfg(target_os = "linux")]
            Payload::Shared(sealed) => (sealed.size() as usize).saturating_sub(tl_api::SHARED_HEADER),
        };
        remaining = remaining
            .checked_sub(len)
            .ok_or_else(|| tl_core::invalid("plan summary exceeds response budget"))?;
        lane.send(frame).await?;
    }
    encoder.await.map_err(|_| runtime("response encoding task failed"))?
}

pub(super) struct Fragments {
    pub(super) sender: mpsc::Sender<Payload>,
    tag: u8,
    shared: bool,
    limit: usize,
    frame: Vec<u8>,
}

impl Write for Fragments {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = bytes.len().min(self.limit - self.frame.len());
        self.frame.extend_from_slice(&bytes[..n]);
        if self.frame.len() == self.limit {
            self.flush()?;
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.frame.is_empty() {
            return Ok(());
        }
        let data = std::mem::take(&mut self.frame);
        #[cfg(target_os = "linux")]
        if self.shared && data.len() >= tl_api::SHARED_THRESHOLD {
            let tag = self.tag;
            let sealed = tl_net::Sealed::create(|mut file| {
                file.write_all(&tl_api::shared_header(tag)).map_err(runtime)?;
                file.write_all(&data).map_err(runtime)
            })
            .map_err(|e| io::Error::other(e.to_string()))?;
            self.sender.blocking_send(Payload::Shared(sealed)).map_err(|_| io::ErrorKind::BrokenPipe)?;
            return Ok(());
        }
        let mut frame = Vec::with_capacity(data.len() + 1);
        frame.push(self.tag);
        frame.extend_from_slice(&data);
        self.sender.blocking_send(Payload::Bytes(frame.into())).map_err(|_| io::ErrorKind::BrokenPipe)?;
        Ok(())
    }
}
