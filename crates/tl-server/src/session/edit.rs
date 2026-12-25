//! An incomplete or cancelled upload is a stream error, never a successful
//! end. The store polls only as quickly as it can validate and stage rows.
use super::{Lane, Port};
use crate::identity::Keys;
use arrow_schema::SchemaRef;
use futures::{Stream, stream};
use tl_api::{EDIT_END, EDIT_FRAGMENT, FRAME_BYTES};
use tl_core::{Result, invalid, runtime};
use tl_net::{Payload, PeerStream};
use tl_store::EditBatch;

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
    files: tl_core::Map<String, std::fs::File>,
    attachment_bytes: u64,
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

    fn push_shared(&mut self, data: &[u8]) -> Result<()> {
        if self.ended || data.len() > tl_api::LOCAL_FRAME_BYTES || data.len() <= tl_api::SHARED_HEADER {
            return Err(invalid("unexpected edit frame"));
        }
        let header: [u8; tl_api::SHARED_HEADER] = data[..tl_api::SHARED_HEADER].try_into().unwrap();
        if tl_api::shared_tag(&header)? != EDIT_FRAGMENT {
            return Err(invalid("malformed or interrupted edit upload"));
        }
        let bytes = &data[tl_api::SHARED_HEADER..];
        self.total =
            self.total.checked_add(bytes.len() as u64).ok_or_else(|| invalid("edit size overflow"))?;
        self.pending.extend_from_slice(bytes);
        Ok(())
    }

    fn accept(&mut self, frame: &Payload) -> Result<()> {
        match frame {
            Payload::Bytes(data) => self.push(data),
            #[cfg(target_os = "linux")]
            Payload::Shared(sealed) => {
                if sealed.size() > tl_api::LOCAL_FRAME_BYTES as u64 {
                    return Err(invalid("unexpected edit frame"));
                }
                let mapped = sealed.map()?;
                self.push_shared(&mapped)
            }
        }
    }

    async fn receive(&mut self, port: Port<'_>) -> Result<()> {
        if self.ended {
            return Err(invalid("truncated edit attachment"));
        }
        let lane = match port {
            Port::Frames(lane) => lane,
            // HTTP frames the body itself and reports one that was cut off.
            Port::Http(exchange) | Port::Event(exchange, _) => {
                match exchange.upload().await? {
                    Some(bytes) => {
                        self.total += bytes.len() as u64;
                        self.pending.extend_from_slice(&bytes);
                    }
                    None => self.ended = true,
                }
                return Ok(());
            }
        };
        let frame = lane.receive().await?.ok_or_else(|| runtime("edit upload interrupted"))?;
        self.accept(&frame)
    }

    // Record separator cannot begin a JSON object. The SDK prefixes an
    // attached row with one size-delimited file per top-level blob field.
    async fn attachment(&mut self, port: Port<'_>, schema: &SchemaRef) -> Result<()> {
        use tl_api::EDIT_HEADER as HEADER;
        while self.pending.len() < HEADER {
            self.receive(port).await?;
        }
        let (name_len, mut len) = tl_api::attachment_header(&self.pending)?;
        self.attachment_bytes = self
            .attachment_bytes
            .checked_add(len)
            .filter(|&n| n <= 32 << 30)
            .ok_or_else(|| invalid("edit attachments exceed 32 GiB per row"))?;
        if len == 0 || self.files.len() >= 16 {
            return Err(invalid("invalid number or size of edit attachments"));
        }
        let start = HEADER + name_len;
        while self.pending.len() < start {
            self.receive(port).await?;
        }
        let bad = || invalid("expected distinct blob fields for attachments");
        let name = std::str::from_utf8(&self.pending[HEADER..start]).map_err(|_| bad())?.to_owned();
        if self.files.contains_key(&name)
            || !schema.fields.iter().any(|f| {
                f.name() == &name && f.metadata().get("tensorlane.type").is_some_and(|s| s == r#""Blob""#)
            })
        {
            return Err(bad());
        }
        let mut offset = start;
        let mut file = tempfile::tempfile().map_err(runtime)?;
        while len > 0 {
            if self.pending.len() == offset {
                self.pending.clear();
                offset = 0;
                self.receive(port).await?;
                continue;
            }
            let n = usize::try_from(len.min((self.pending.len() - offset) as u64)).map_err(runtime)?;
            let chunk = std::mem::take(&mut self.pending);
            (file, self.pending) = tokio::task::spawn_blocking(move || {
                use std::io::Write;
                file.write_all(&chunk[offset..offset + n]).map_err(runtime)?;
                Ok::<_, tl_core::Error>((file, chunk))
            })
            .await
            .map_err(runtime)??;
            offset += n;
            len -= n as u64;
        }
        self.pending.drain(..offset);
        self.files.insert(name, file);
        Ok(())
    }

    // Retain at most one frame past the byte target and scan each byte
    // once, including when a UTF-8 code point straddles the frame boundary.
    fn ready(&mut self) -> Result<Option<Vec<u8>>> {
        let mut split = false;
        while self.scanned < self.pending.len() {
            let byte = self.pending[self.scanned];
            if byte == 0x1e && self.scanned == self.row_start {
                split = true;
                break;
            }
            self.scanned += 1;
            if byte == b'\n' {
                self.rows += 1;
                self.row_start = self.scanned;
                if !self.files.is_empty() {
                    split = true;
                    break;
                }
            }
            if self.scanned - self.row_start > BATCH_BYTES {
                return Err(invalid("edit record exceeds 8 MiB"));
            }
            if self.rows == BATCH_ROWS || (self.scanned >= BATCH_BYTES && self.rows > 0) {
                break;
            }
        }
        let end = if split || self.rows == BATCH_ROWS || (self.scanned >= BATCH_BYTES && self.rows > 0) {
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

pub(super) fn rows<'a>(
    port: Port<'a>,
    schema: SchemaRef,
    caller: &'a tl_run::Caller,
    keys: &'a Keys,
    count: &'a mut u64,
) -> impl Stream<Item = Result<EditBatch>> + Send + 'a {
    let schema = tl_columns::inline_schema(schema);
    stream::try_unfold((Body::default(), 0, count), move |(mut body, counted, count)| {
        let schema = schema.clone();
        async move {
            loop {
                if body.pending.first() == Some(&0x1e) {
                    body.attachment(port, &schema).await?;
                    continue;
                }
                if let Some(chunk) = body.ready()? {
                    let (batch, stored) =
                        tokio::task::spawn_blocking(move || tl_columns::decode_json_batch(schema, &chunk))
                            .await
                            .map_err(|_| runtime("edit decoding task failed"))??;
                    keys.files.check(caller, &stored.iter().map(|file| file.hash()).collect::<Vec<_>>())?;
                    *count = count
                        .checked_add(batch.num_rows() as u64)
                        .ok_or_else(|| invalid("edit row count overflow"))?;
                    body.attachment_bytes = 0;
                    let page = EditBatch { rows: batch, files: std::mem::take(&mut body.files), stored };
                    keys.upload(caller, body.total - counted).await;
                    let counted = body.total;
                    return Ok(Some((page, (body, counted, count))));
                }
                if body.ended {
                    if !body.files.is_empty() {
                        return Err(invalid("missing edit row after attachment"));
                    }
                    return Ok(None);
                }
                body.receive(port).await?;
            }
        }
    })
}

pub(super) async fn source(lane: &Lane, file: &mut std::fs::File) -> Result<()> {
    use std::{io::Write, time::Duration};
    let mut body = Body::default();
    while !body.ended {
        let frame = tokio::time::timeout(Duration::from_secs(30), lane.receive())
            .await
            .map_err(runtime)??
            .ok_or_else(|| runtime("interrupted Git transfer"))?;
        body.accept(&frame)?;
        if body.total > 64 << 20 {
            return Err(invalid("Git pack exceeds the 64 MiB staging budget"));
        }
        file.write_all(&body.pending).map_err(runtime)?;
        body.pending.clear();
    }
    Ok(())
}

pub(super) async fn apply<S: tl_storage::ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &tl_coord::Project<S>,
    caller: &tl_run::Caller,
    request: tl_api::EditRequest,
    keys: &Keys,
    nodes: Option<&crate::hosted::Nodes>,
) -> Result<()> {
    let mut count = 0u64;
    let commit_id = if let Some(nodes) = nodes {
        let accepted = &mut count;
        owner
            .remote_edit(caller, request, |mut grant| async move {
                // A revoked token must not commit what it uploaded.
                let check = || keys.access(&caller.principal).map(drop);
                let upload = |parts| async move {
                    check()?;
                    port.grants(&parts).await?;
                    port.step().await
                };
                loop {
                    match port.step().await? {
                        tl_api::EditBody::File { row, field, len } => {
                            keys.upload(caller, len).await;
                            grant.file(row, &field, len, upload).await?
                        }
                        tl_api::EditBody::Rows(len) | tl_api::EditBody::Arrow(len) => {
                            keys.upload(caller, len).await;
                            let (input, writer) = grant.receive(len, upload).await?;
                            let (staged, rows) =
                                nodes.edit(input, writer, |stored| keys.files.check(caller, stored)).await?;
                            *accepted =
                                (*accepted).checked_add(rows).ok_or_else(|| invalid("too many edit rows"))?;
                            grant = staged;
                        }
                        tl_api::EditBody::End(rows) if rows == *accepted => {
                            check()?;
                            return grant.finish(rows);
                        }
                        tl_api::EditBody::End(_) => return Err(invalid("incomplete hosted edit")),
                    }
                }
            })
            .await?
    } else {
        owner.edit(caller, request, |schema| rows(port, schema, caller, keys, &mut count)).await?
    };
    port.send(tl_api::Reply::Edited { commit_id, rows: count }).await
}
