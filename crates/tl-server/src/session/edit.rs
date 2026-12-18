//! An incomplete or cancelled upload is a stream error, never a successful
//! end. The store polls only as quickly as it can validate and stage rows.
use super::Lane;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::{Stream, stream};
use tl_api::{EDIT_END, EDIT_FRAGMENT, FRAME_BYTES};
use tl_core::{Result, invalid, runtime};
use tl_net::{Payload, PeerStream};

mod decode;
#[cfg(test)]
mod tests;

const BATCH_ROWS: usize = 100_000;
const BATCH_BYTES: usize = 8 << 20;

#[derive(Default)]
struct Body {
    pending: Vec<u8>,
    total: u64,
    ended: bool,
    scanned: usize,
    row_start: usize,
    rows: usize,
}

impl Body {
    fn push(&mut self, data: &[u8]) -> Result<()> {
        if self.ended || data.len() > FRAME_BYTES {
            return Err(invalid("unexpected edit frame"));
        }
        match data {
            [EDIT_FRAGMENT, bytes @ ..] if !bytes.is_empty() => {
                self.total = self
                    .total
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| invalid("edit size overflow"))?;
                self.pending.extend_from_slice(bytes);
            }
            [EDIT_END, count @ ..] if count == self.total.to_le_bytes() => self.ended = true,
            _ => return Err(invalid("malformed or interrupted edit upload")),
        }
        Ok(())
    }

    // Retain at most one frame past the byte target and scan each byte
    // once, including when a UTF-8 code point straddles the frame boundary.
    fn ready(&mut self) -> Result<Option<Vec<u8>>> {
        while self.scanned < self.pending.len() {
            let byte = self.pending[self.scanned];
            self.scanned += 1;
            if byte == b'\n' {
                self.rows += 1;
                self.row_start = self.scanned;
            }
            if self.scanned - self.row_start > BATCH_BYTES {
                return Err(invalid("edit record exceeds 8 MiB"));
            }
            if self.rows == BATCH_ROWS || (self.scanned >= BATCH_BYTES && self.rows > 0) {
                break;
            }
        }
        let end = if self.rows == BATCH_ROWS || (self.scanned >= BATCH_BYTES && self.rows > 0) {
            self.row_start
        } else if self.ended {
            self.pending.len()
        } else {
            0
        };
        if end == 0 {
            return Ok(None);
        }
        let tail = self.pending.split_off(end);
        self.scanned -= end;
        self.row_start = 0;
        self.rows = 0;
        Ok(Some(std::mem::replace(&mut self.pending, tail)))
    }
}

pub(super) fn rows(lane: &Lane, schema: SchemaRef) -> impl Stream<Item = Result<RecordBatch>> + Send + '_ {
    let schema = decode::inline(schema);
    stream::try_unfold(Body::default(), move |mut body| {
        let schema = schema.clone();
        async move {
            loop {
                if let Some(chunk) = body.ready()? {
                    let batch = tokio::task::spawn_blocking(move || decode::batch(schema, &chunk))
                        .await
                        .map_err(|_| runtime("edit decoding task failed"))??;
                    return Ok(Some((batch, body)));
                }
                if body.ended {
                    return Ok(None);
                }
                let frame = lane.receive().await?.ok_or_else(|| runtime("edit upload interrupted"))?;
                let Payload::Bytes(data) = &*frame else {
                    return Err(invalid("unexpected edit descriptor"));
                };
                body.push(data)?;
            }
        }
    })
}
