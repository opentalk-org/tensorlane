//! One provisional output frame: decoded under the turn's memory credit,
//! split back into the per-parent frames a worker joined, replay-checked and
//! emitted.
use super::*;

impl Turn<'_, '_> {
    pub(super) async fn frame(
        &mut self,
        file: Sealed,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let limit = self.limit.saturating_sub(self.replay.retained);
        // A map checkpoint can retain all earlier frames until
        // the terminal. Do not wait on credit held by this call.
        let limit = if sink.missing().is_some() || sink.consumed().is_some() {
            limit.min(self.credit.available_permits())
        } else {
            limit
        };
        let bytes = file.size() as usize;
        let batch = activity::transfer(ipc::decode(file, self.credit, limit)).await?;
        let frames = output::split(batch, bytes)?;
        let burst = frames.len() > 1;
        if burst {
            sink.burst(true).await?;
        }
        for (batch, bytes) in frames {
            let Some(batch) = self.replay.suffix(batch, bytes, self.limit)? else { continue };
            if let Some(blobs) = &mut self.blobs {
                blobs.output(&batch).await?;
            }
            sink.emit(output::emission(batch)?).await?;
        }
        if burst {
            sink.burst(false).await?;
        }
        Ok(())
    }
}
