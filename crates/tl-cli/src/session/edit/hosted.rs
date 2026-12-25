//! Keep attachment bytes on the direct client-to-bucket path. The
//! coordinator receives only cell coordinates, sizes and PUT receipts.
use super::{Item, Payload, PeerStream, Read, Result, invalid, runtime};
use crate::session::Responses;
use std::io::{BufRead, BufReader};
use tl_api::{EDIT_FRAGMENT, EDIT_HEADER, EditBody};

async fn send(response: &Responses, value: &impl serde::Serialize) -> Result<()> {
    let mut packet = vec![EDIT_FRAGMENT];
    serde_json::to_writer(&mut packet, value).map_err(runtime)?;
    let lane = response.lane.as_ref().ok_or_else(|| invalid("missing edit lane"))?;
    lane.send(Payload::Bytes(packet.into())).await
}

async fn grant(response: &mut Responses) -> Result<(usize, Vec<u8>)> {
    let Some(Item::Source(frame)) = response.next().await? else {
        return Err(invalid("missing upload grant"));
    };
    let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid grant")) };
    #[derive(serde::Deserialize)]
    struct Part {
        len: usize,
    }
    let parts: Vec<Part> = serde_json::from_slice(&data[1..]).map_err(|_| invalid("invalid upload grant"))?;
    if parts.is_empty() || parts.len() > 8 || parts.iter().any(|g| !(1..=32 << 20).contains(&g.len)) {
        return Err(invalid("invalid upload part size"));
    }
    let size = parts.into_iter().map(|g| g.len).sum::<usize>();
    if size > 128 << 20 {
        return Err(invalid("oversized upload request"));
    }
    Ok((size, data[1..].to_vec()))
}

pub(super) async fn upload<U: Future<Output = Result<Vec<(String, String)>>>>(
    response: &mut Responses,
    input: impl Read,
    put: impl Fn(Vec<u8>, Vec<u8>) -> U,
) -> Result<()> {
    const LIMIT: usize = 8 << 20;
    let mut rows = Vec::new();
    let mut input = BufReader::new(input);
    let mut count = 0u64;
    let mut page = 0;
    let mut record = Vec::new();
    let mut attached = false;
    while let Some(&first) = input.fill_buf().map_err(runtime)?.first() {
        // A file offer belongs to the next row. Flush earlier records so
        // a large row can never push it across a page boundary.
        if page > 0 && (page == 8192 || first == 0x1e) {
            flush(response, std::mem::take(&mut rows), &put).await?;
            page = 0;
        }
        if first == 0x1e {
            attached = true;
            let mut prefix = [0; EDIT_HEADER];
            input.read_exact(&mut prefix).map_err(runtime)?;
            let (field_len, len) = tl_api::attachment_header(&prefix)?;
            let mut name = vec![0; field_len];
            input.read_exact(&mut name).map_err(runtime)?;
            let field = String::from_utf8(name).map_err(|_| invalid("invalid attachment field"))?;
            send(response, &EditBody::File { row: page, field, len }).await?;
            let mut remaining = len;
            while remaining != 0 {
                let (size, grant) = grant(response).await?;
                remaining =
                    remaining.checked_sub(size as u64).ok_or_else(|| invalid("unexpected upload size"))?;
                let mut part = vec![0; size];
                input.read_exact(&mut part).map_err(runtime)?;
                send(response, &put(grant, part).await?).await?;
            }
            continue;
        }
        record.clear();
        input.by_ref().take((LIMIT + 1) as u64).read_until(b'\n', &mut record).map_err(runtime)?;
        if record.len() > LIMIT {
            return Err(invalid("hosted edit record exceeds 8 MiB"));
        }
        if rows.len() + record.len() > LIMIT {
            flush(response, std::mem::take(&mut rows), &put).await?;
            page = 0;
        }
        rows.extend_from_slice(&record);
        count = count.checked_add(1).ok_or_else(|| invalid("too many edit rows"))?;
        page += 1;
        attached = false;
    }
    if rows.is_empty() || attached {
        return Err(invalid("expected at least one complete edit row"));
    }
    flush(response, rows, &put).await?;
    send(response, &EditBody::End(count)).await
}

async fn flush<U: Future<Output = Result<Vec<(String, String)>>>>(
    response: &mut Responses,
    rows: Vec<u8>,
    put: &impl Fn(Vec<u8>, Vec<u8>) -> U,
) -> Result<()> {
    send(response, &EditBody::Rows(rows.len() as u64)).await?;
    let (size, grant) = grant(response).await?;
    if size != rows.len() {
        return Err(invalid("invalid edit data grant"));
    }
    send(response, &put(grant, rows).await?).await
}
