//! Frames of the PostgreSQL wire protocol v3.
use bytes::{BufMut, BytesMut};
use tl_core::{Map, Result, invalid, runtime};
use tokio::io::{AsyncRead, AsyncReadExt};

const PROTOCOL_V3: u32 = 196_608;
const CANCEL_REQUEST: u32 = 80_877_102;
const SSL_REQUEST: u32 = 80_877_103;
const GSS_ENCRYPTION_REQUEST: u32 = 80_877_104;

const MAX_STARTUP_BYTES: usize = 64 << 10;
const MAX_MESSAGE_BYTES: usize = 1 << 20;

/// PostgreSQL type of text, and its length, which varies.
pub(super) const TEXT: (u32, i16) = (25, -1);

pub(super) enum StartupPacket {
    Ssl,
    GssEncryption,
    Cancel,
    Startup(Map<String, String>),
    Unsupported(u32),
}

pub(super) enum ClientMessage {
    Password(String),
    Query(String),
    Sync,
    Terminate,
    Other(u8),
}

/// The rest of a frame whose length, which counts itself, comes first.
async fn body(io: &mut (impl AsyncRead + Unpin), min: usize, max: usize) -> Result<Vec<u8>> {
    let length = io.read_u32().await.map_err(runtime)? as usize;
    if !(min..=max).contains(&length) {
        return Err(invalid("invalid PostgreSQL message length"));
    }
    let mut body = vec![0; length - 4];
    io.read_exact(&mut body).await.map_err(runtime)?;
    Ok(body)
}

/// Text that ends in the only zero byte of a message.
fn string(body: &[u8]) -> Result<String> {
    let string = body.strip_suffix(&[0]).ok_or_else(|| invalid("unterminated PostgreSQL message"))?;
    if string.contains(&0) {
        return Err(invalid("PostgreSQL message contains a zero byte"));
    }
    Ok(text(string)?.to_owned())
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| invalid("PostgreSQL message is not valid UTF-8"))
}

pub(super) async fn read_startup(io: &mut (impl AsyncRead + Unpin)) -> Result<StartupPacket> {
    let body = body(io, 8, MAX_STARTUP_BYTES).await?;
    let (code, rest) =
        body.split_first_chunk().ok_or_else(|| invalid("PostgreSQL startup without version"))?;
    Ok(match (u32::from_be_bytes(*code), rest.len()) {
        (SSL_REQUEST, 0) => StartupPacket::Ssl,
        (GSS_ENCRYPTION_REQUEST, 0) => StartupPacket::GssEncryption,
        // The process and the key of what to cancel.
        (CANCEL_REQUEST, 8) => StartupPacket::Cancel,
        (SSL_REQUEST | GSS_ENCRYPTION_REQUEST | CANCEL_REQUEST, _) => {
            return Err(invalid("invalid PostgreSQL request length"));
        }
        (PROTOCOL_V3, _) => StartupPacket::Startup(parameters(rest)?),
        (other, _) => StartupPacket::Unsupported(other),
    })
}

/// Pairs of a name and a value, each ending in a zero byte. An empty name ends the list and the packet.
fn parameters(bytes: &[u8]) -> Result<Map<String, String>> {
    let unterminated = || invalid("unterminated startup parameter");
    let mut fields = bytes.split_inclusive(|byte| *byte == 0).map(|field| field.strip_suffix(&[0]));
    let mut found = Map::new();
    loop {
        let name = fields.next().flatten().ok_or_else(unterminated)?;
        if name.is_empty() {
            break;
        }
        let value = fields.next().flatten().ok_or_else(unterminated)?;
        found.insert(text(name)?.to_owned(), text(value)?.to_owned());
    }
    if fields.next().is_some() {
        return Err(invalid("PostgreSQL startup goes on after its end"));
    }
    Ok(found)
}

pub(super) async fn read_message(io: &mut (impl AsyncRead + Unpin)) -> Result<ClientMessage> {
    let tag = io.read_u8().await.map_err(runtime)?;
    let body = body(io, 4, MAX_MESSAGE_BYTES).await?;
    Ok(match tag {
        b'p' => ClientMessage::Password(string(&body)?),
        b'Q' => ClientMessage::Query(string(&body)?),
        b'S' | b'X' if !body.is_empty() => return Err(invalid("invalid PostgreSQL message length")),
        b'S' => ClientMessage::Sync,
        b'X' => ClientMessage::Terminate,
        other => ClientMessage::Other(other),
    })
}

/// Append one frame, whose body `write` appends. After an error, nothing of it is left.
pub(super) fn frame(
    out: &mut BytesMut,
    tag: u8,
    write: impl FnOnce(&mut BytesMut) -> Result<()>,
) -> Result<()> {
    let start = out.len();
    out.put_u8(tag);
    out.put_u32(0);
    let written = write(out).and_then(|()| {
        u32::try_from(out.len() - start - 1).map_err(|_| runtime("message exceeds the size of a frame"))
    });
    match written {
        Ok(length) => out[start + 1..start + 5].copy_from_slice(&length.to_be_bytes()),
        Err(_) => out.truncate(start),
    }
    written.map(drop)
}

/// A zero byte inside would end the text early, and the rest would be read as something else.
fn put_string(out: &mut BytesMut, text: &str) -> Result<()> {
    if text.contains('\0') {
        return Err(invalid("text in a PostgreSQL message contains a zero byte"));
    }
    out.put_slice(text.as_bytes());
    out.put_u8(0);
    Ok(())
}

fn put_u32(value: u32) -> impl FnOnce(&mut BytesMut) -> Result<()> {
    move |out| {
        out.put_u32(value);
        Ok(())
    }
}

pub(super) fn ask_password(out: &mut BytesMut) -> Result<()> {
    frame(out, b'R', put_u32(3))
}

pub(super) fn authenticated(out: &mut BytesMut) -> Result<()> {
    frame(out, b'R', put_u32(0))
}

pub(super) fn parameter(out: &mut BytesMut, name: &str, value: &str) -> Result<()> {
    frame(out, b'S', |out| {
        put_string(out, name)?;
        put_string(out, value)
    })
}

/// What a client would need to cancel a query. Timeouts end queries here, so process and key are zero.
pub(super) fn backend_key(out: &mut BytesMut) -> Result<()> {
    frame(out, b'K', |out| {
        out.put_u64(0);
        Ok(())
    })
}

pub(super) fn ready(out: &mut BytesMut) -> Result<()> {
    frame(out, b'Z', |out| {
        out.put_u8(b'I');
        Ok(())
    })
}

pub(super) fn empty_query(out: &mut BytesMut) -> Result<()> {
    frame(out, b'I', |_| Ok(()))
}

/// One row with one column.
pub(super) fn text_row(out: &mut BytesMut, value: &str) -> Result<()> {
    frame(out, b'D', |out| {
        out.put_i16(1);
        cell(out, |out| {
            out.put_slice(value.as_bytes());
            Ok(())
        })
    })
}

/// Append one value of a row, which `write` appends, after its length.
pub(super) fn cell(out: &mut BytesMut, write: impl FnOnce(&mut BytesMut) -> Result<()>) -> Result<()> {
    let start = out.len();
    out.put_i32(0);
    write(out)?;
    let length = i32::try_from(out.len() - start - 4).map_err(|_| invalid("value exceeds wire size"))?;
    out[start..start + 4].copy_from_slice(&length.to_be_bytes());
    Ok(())
}

pub(super) fn selected(out: &mut BytesMut, rows: usize) -> Result<()> {
    frame(out, b'C', |out| put_string(out, &format!("SELECT {rows}")))
}

/// The message can quote anything, so a zero byte in it is replaced.
pub(super) fn error(out: &mut BytesMut, sqlstate: &str, message: &str) -> Result<()> {
    let message = message.replace('\0', "\u{fffd}");
    frame(out, b'E', |out| {
        for (field, value) in [(b'S', "ERROR"), (b'V', "ERROR"), (b'C', sqlstate), (b'M', &message)] {
            out.put_u8(field);
            put_string(out, value)?;
        }
        out.put_u8(0);
        Ok(())
    })
}

/// Names and types of columns, which all come as text.
pub(super) fn columns<'a>(
    out: &mut BytesMut,
    columns: impl ExactSizeIterator<Item = (&'a str, (u32, i16))>,
) -> Result<()> {
    let count = i16::try_from(columns.len()).map_err(|_| invalid("too many columns in result"))?;
    frame(out, b'T', |out| {
        out.put_i16(count);
        for (name, (oid, length)) in columns {
            put_string(out, name)?;
            out.put_i32(0); // No table
            out.put_i16(0); // and no column of one.
            out.put_u32(oid);
            out.put_i16(length);
            out.put_i32(-1); // No type modifier.
            out.put_i16(0); // Text.
        }
        Ok(())
    })
}
