//! Exact sizes of a payload stream and its pieces, in bounded memory.
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, stream};
use tl_core::{Result, runtime};

use crate::ByteStream;

/// Copies only when a piece spans several chunks.
pub(crate) struct Pieces {
    stream: ByteStream,
    carry: Bytes,
}

impl Pieces {
    pub fn new(stream: ByteStream) -> Self {
        Self { stream, carry: Bytes::new() }
    }

    /// The next `size` bytes, or an error if the stream ends before them.
    pub async fn take(&mut self, size: usize) -> Result<Bytes> {
        if self.carry.is_empty() && size > 0 {
            self.pull().await?;
        }
        if self.carry.len() >= size {
            return Ok(self.carry.split_to(size));
        }
        // Reserved only now, so an upload waiting for a slow source holds no part buffer.
        let mut piece = BytesMut::with_capacity(size);
        loop {
            let more = self.carry.len().min(size - piece.len());
            piece.extend_from_slice(&self.carry.split_to(more));
            if piece.len() == size {
                return Ok(piece.freeze());
            }
            self.pull().await?;
        }
    }

    /// Fail if anything follows the pieces taken so far.
    pub async fn finish(mut self) -> Result<()> {
        while self.carry.is_empty() {
            match self.stream.next().await {
                Some(chunk) => self.carry = chunk?,
                None => return Ok(()),
            }
        }
        Err(runtime("stream is longer than declared"))
    }

    /// Replace the used-up carry with the next chunk that has any bytes.
    async fn pull(&mut self) -> Result<()> {
        while self.carry.is_empty() {
            self.carry = self.stream.next().await.ok_or_else(|| runtime("stream ended early"))??;
        }
        Ok(())
    }
}

/// An upload that fails unless it has `len` bytes, so that a server never takes a part for the whole.
pub(crate) fn exactly(len: u64, parts: ByteStream) -> ByteStream {
    let next = |(mut parts, left): (ByteStream, u64)| async move {
        let Some(part) = parts.next().await.transpose()? else {
            return if left == 0 { Ok(None) } else { Err(runtime("stream ended early")) };
        };
        let left = left.checked_sub(part.len() as u64);
        let left = left.ok_or_else(|| runtime("stream is longer than declared"))?;
        Ok(Some((part, (parts, left))))
    };
    stream::try_unfold((parts, len), next).boxed()
}
