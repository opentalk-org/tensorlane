//! A dense output's blocks leave the node in order. Blocks that follow
//! within `LINGER` share one upload: one grant, PUT and verification for
//! many small blocks, at the cost of a pause far below one round trip.
use super::*;
use futures::{Stream, TryStreamExt};

/// A shared upload closes at this many bytes or blocks, or when no block
/// follows within `LINGER`.
const SHARED_BYTES: usize = 4 << 20;
const SHARED_BLOCKS: usize = 256;
const LINGER: std::time::Duration = std::time::Duration::from_millis(20);

type Encoded = (BlockInfo, bytes::Bytes);

impl Remote<'_> {
    /// Sends every block and returns whether any was written.
    pub(super) async fn write_blocks(&self, blocks: impl Stream<Item = Result<Encoded>>) -> Result<bool> {
        futures::pin_mut!(blocks);
        let (mut batch, mut bytes, mut written) = (Vec::new(), 0, false);
        loop {
            let next = if batch.is_empty() {
                blocks.try_next().await?
            } else {
                match tokio::time::timeout(LINGER, blocks.try_next()).await {
                    Ok(next) => next?,
                    Err(_) => {
                        self.send_blocks(&mut batch).await?;
                        bytes = 0;
                        continue;
                    }
                }
            };
            let Some((info, data)) = next else { break };
            // A large block never joins a shared upload past its bound.
            if !batch.is_empty() && bytes + data.len() > SHARED_BYTES {
                self.send_blocks(&mut batch).await?;
                bytes = 0;
            }
            bytes += data.len();
            batch.push((info, data));
            written = true;
            if bytes >= SHARED_BYTES || batch.len() >= SHARED_BLOCKS {
                self.send_blocks(&mut batch).await?;
                bytes = 0;
            }
        }
        self.send_blocks(&mut batch).await?;
        Ok(written)
    }

    /// All block headers go out in one frame before the single grant comes
    /// back, so a batch costs one round trip to the owner.
    async fn send_blocks(&self, batch: &mut Vec<Encoded>) -> Result<()> {
        let Some(last) = batch.len().checked_sub(1) else { return Ok(()) };
        let temporary = self.auto.is_transient();
        let queued = (!temporary).then(tl_pack::queue_upload);
        {
            let _guard = self.lane.exchange.lock().await;
            // One frame for every header: the lane window admits few frames
            // per round trip.
            for (i, (info, _)) in batch.iter_mut().enumerate() {
                info.share(!temporary && i < last);
            }
            let infos: Vec<&BlockInfo> = batch.iter().map(|(info, _)| info).collect();
            send(self.lane, Ok(Some(infos))).await?;
            if !temporary {
                let grant = receive::<Option<WriteGrant>>(self.lane).await?;
                drop(queued);
                if let Some(grant) = grant {
                    let data = match batch.as_slice() {
                        [(_, data)] => data.clone(),
                        blocks => {
                            let mut all = bytes::BytesMut::new();
                            blocks.iter().for_each(|(_, data)| all.extend_from_slice(data));
                            all.freeze()
                        }
                    };
                    send(self.lane, Ok(self.upload(grant, data).await?)).await?;
                }
            }
        }
        for (info, data) in batch.drain(..) {
            let ranges = info.ranges().map(|(h, r)| (h, data.slice(r))).collect();
            self.cache.publish(self.run, ranges, self.inputs.deferred("")).await?;
        }
        Ok(())
    }
}
