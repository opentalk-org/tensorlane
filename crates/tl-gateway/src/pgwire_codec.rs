//! Binary PostgreSQL wire protocol v3 framing and Arrow result encoding.

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field};
use bytes::{BufMut, BytesMut};
use std::fmt::Write as _;
use tl_core::{Error, Map, Result, invalid, runtime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const PROTOCOL_V3: u32 = 196_608;
pub const SSL_REQUEST_CODE: u32 = 80_877_103;
pub const CANCEL_REQUEST_CODE: u32 = 80_877_102;

const MAX_STARTUP_BYTES: usize = 64 * 1024;
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub enum StartupPacket {
    SslRequest,
    CancelRequest,
    Startup { params: Map<String, String> },
    Unsupported(u32),
}

#[derive(Debug)]
pub enum ClientMessage {
    Password(String),
    Query(String),
    Sync,
    Terminate,
    Other(u8),
}

pub async fn read_startup<R: AsyncRead + Unpin>(io: &mut R) -> Result<Option<StartupPacket>> {
    let mut len_buf = [0u8; 4];
    match io.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(runtime(e)),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if !(8..=MAX_STARTUP_BYTES).contains(&len) {
        return Err(invalid("invalid PostgreSQL startup packet length"));
    }
    let mut body = vec![0u8; len - 4];
    io.read_exact(&mut body).await.map_err(runtime)?;
    let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    match code {
        SSL_REQUEST_CODE if len == 8 => Ok(Some(StartupPacket::SslRequest)),
        CANCEL_REQUEST_CODE if len == 16 => Ok(Some(StartupPacket::CancelRequest)),
        PROTOCOL_V3 => {
            let params = parse_startup_params(&body[4..])?;
            Ok(Some(StartupPacket::Startup { params }))
        }
        other => Ok(Some(StartupPacket::Unsupported(other))),
    }
}

fn parse_startup_params(mut slice: &[u8]) -> Result<Map<String, String>> {
    let mut params = Map::new();
    while !slice.is_empty() {
        if slice[0] == 0 {
            break;
        }
        let k_end = slice
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| invalid("unterminated startup parameter key"))?;
        let key = std::str::from_utf8(&slice[..k_end]).map_err(|_| invalid("invalid utf-8 key"))?;
        slice = &slice[k_end + 1..];
        let v_end = slice
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| invalid("unterminated startup parameter value"))?;
        let val = std::str::from_utf8(&slice[..v_end]).map_err(|_| invalid("invalid utf-8 value"))?;
        slice = &slice[v_end + 1..];
        params.insert(key.to_owned(), val.to_owned());
    }
    Ok(params)
}

pub async fn read_message<R: AsyncRead + Unpin>(io: &mut R) -> Result<Option<ClientMessage>> {
    let mut header = [0u8; 5];
    match io.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(runtime(e)),
    }
    let tag = header[0];
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if !(4..=MAX_MESSAGE_BYTES).contains(&len) {
        return Err(invalid("invalid PostgreSQL client message length"));
    }
    let mut body = vec![0u8; len - 4];
    if !body.is_empty() {
        io.read_exact(&mut body).await.map_err(runtime)?;
    }
    match tag {
        b'p' => Ok(Some(ClientMessage::Password(decode_cstring(&body)?))),
        b'Q' => Ok(Some(ClientMessage::Query(decode_cstring(&body)?))),
        b'S' => Ok(Some(ClientMessage::Sync)),
        b'X' => Ok(Some(ClientMessage::Terminate)),
        other => Ok(Some(ClientMessage::Other(other))),
    }
}

fn decode_cstring(body: &[u8]) -> Result<String> {
    let trimmed = body.strip_suffix(&[0]).unwrap_or(body);
    std::str::from_utf8(trimmed)
        .map(str::to_owned)
        .map_err(|_| invalid("PostgreSQL message payload is not valid UTF-8"))
}

pub fn put_frame(buf: &mut BytesMut, tag: u8, payload: &[u8]) {
    buf.put_u8(tag);
    buf.put_u32((payload.len() + 4) as u32);
    buf.put_slice(payload);
}

pub fn encode_auth_cleartext(buf: &mut BytesMut) {
    put_frame(buf, b'R', &3u32.to_be_bytes());
}

pub fn encode_auth_ok(buf: &mut BytesMut) {
    put_frame(buf, b'R', &0u32.to_be_bytes());
}

pub fn encode_param_status(buf: &mut BytesMut, key: &str, value: &str) {
    let mut payload = Vec::with_capacity(key.len() + value.len() + 2);
    payload.extend_from_slice(key.as_bytes());
    payload.push(0);
    payload.extend_from_slice(value.as_bytes());
    payload.push(0);
    put_frame(buf, b'S', &payload);
}

pub fn encode_backend_key(buf: &mut BytesMut, pid: i32, secret: i32) {
    let mut payload = [0u8; 8];
    payload[..4].copy_from_slice(&pid.to_be_bytes());
    payload[4..].copy_from_slice(&secret.to_be_bytes());
    put_frame(buf, b'K', &payload);
}

pub fn encode_ready_for_query(buf: &mut BytesMut) {
    put_frame(buf, b'Z', b"I");
}

pub fn encode_empty_query(buf: &mut BytesMut) {
    put_frame(buf, b'I', &[]);
}

pub fn encode_command_complete(buf: &mut BytesMut, tag: &str) {
    let mut payload = Vec::with_capacity(tag.len() + 1);
    payload.extend_from_slice(tag.as_bytes());
    payload.push(0);
    put_frame(buf, b'C', &payload);
}

pub fn encode_error_response(buf: &mut BytesMut, sqlstate: &str, message: &str) {
    let mut payload = Vec::with_capacity(message.len() + 32);
    for (code, val) in [(b'S', "ERROR"), (b'V', "ERROR"), (b'C', sqlstate), (b'M', message)] {
        payload.push(code);
        payload.extend_from_slice(val.as_bytes());
        payload.push(0);
    }
    payload.push(0);
    put_frame(buf, b'E', &payload);
}

pub fn encode_probe_result(buf: &mut BytesMut, column: &str, value: &str) {
    let mut desc = BytesMut::new();
    desc.put_i16(1);
    put_field_desc(&mut desc, column, 25, -1);
    put_frame(buf, b'T', &desc);

    let mut row = BytesMut::new();
    row.put_i16(1);
    row.put_i32(value.len() as i32);
    row.put_slice(value.as_bytes());
    put_frame(buf, b'D', &row);

    encode_command_complete(buf, "SELECT 1");
}

pub fn encode_row_description(buf: &mut BytesMut, fields: &[ArcField]) -> Result<()> {
    let count = i16::try_from(fields.len()).map_err(|_| invalid("too many columns in result"))?;
    let mut desc = BytesMut::new();
    desc.put_i16(count);
    for field in fields {
        let (oid, typlen) = arrow_to_pg_type(field.data_type());
        put_field_desc(&mut desc, field.name(), oid, typlen);
    }
    put_frame(buf, b'T', &desc);
    Ok(())
}

type ArcField = std::sync::Arc<Field>;

fn put_field_desc(desc: &mut BytesMut, name: &str, oid: u32, typlen: i16) {
    desc.put_slice(name.as_bytes());
    desc.put_u8(0);
    desc.put_i32(0); // table OID
    desc.put_i16(0); // attribute number
    desc.put_u32(oid);
    desc.put_i16(typlen);
    desc.put_i32(-1); // type modifier
    desc.put_i16(0); // text format code
}

pub fn arrow_to_pg_type(dt: &DataType) -> (u32, i16) {
    match dt {
        DataType::Boolean => (16, 1),
        DataType::Int8 | DataType::Int16 => (21, 2),
        DataType::Int32 | DataType::UInt16 => (23, 4),
        DataType::Int64 | DataType::UInt32 => (20, 8),
        DataType::Float16 | DataType::Float32 => (700, 4),
        DataType::Float64 => (701, 8),
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) | DataType::BinaryView => {
            (17, -1)
        }
        DataType::Date32 | DataType::Date64 => (1082, 4),
        DataType::Time32(_) | DataType::Time64(_) => (1083, 8),
        DataType::Timestamp(_, None) => (1114, 8),
        DataType::Timestamp(_, Some(_)) => (1184, 8),
        _ => (25, -1),
    }
}

pub fn encode_batch_rows(buf: &mut BytesMut, batch: &RecordBatch) -> Result<()> {
    let ncols = i16::try_from(batch.num_columns()).map_err(|_| invalid("too many columns"))?;
    let opts = FormatOptions::default();
    let formatters: Vec<ArrayFormatter<'_>> = batch
        .columns()
        .iter()
        .map(|col| ArrayFormatter::try_new(col.as_ref(), &opts).map_err(runtime))
        .collect::<Result<_>>()?;

    let mut cell = String::new();
    let mut row_buf = BytesMut::new();
    for row in 0..batch.num_rows() {
        row_buf.clear();
        row_buf.put_i16(ncols);
        for (col_idx, col) in batch.columns().iter().enumerate() {
            if col.is_null(row) {
                row_buf.put_i32(-1);
                continue;
            }
            cell.clear();
            format_cell(col.as_ref(), &formatters[col_idx], row, &mut cell)?;
            let len = i32::try_from(cell.len()).map_err(|_| invalid("cell exceeds wire size"))?;
            row_buf.put_i32(len);
            row_buf.put_slice(cell.as_bytes());
        }
        put_frame(buf, b'D', &row_buf);
    }
    Ok(())
}

fn format_cell(
    col: &dyn arrow_array::Array,
    fmt: &ArrayFormatter<'_>,
    row: usize,
    out: &mut String,
) -> Result<()> {
    use arrow_array::{BinaryArray, BinaryViewArray, FixedSizeBinaryArray, LargeBinaryArray};
    let bytes = match col.data_type() {
        DataType::Binary => col.as_any().downcast_ref::<BinaryArray>().map(|a| a.value(row)),
        DataType::LargeBinary => col.as_any().downcast_ref::<LargeBinaryArray>().map(|a| a.value(row)),
        DataType::FixedSizeBinary(_) => {
            col.as_any().downcast_ref::<FixedSizeBinaryArray>().map(|a| a.value(row))
        }
        DataType::BinaryView => col.as_any().downcast_ref::<BinaryViewArray>().map(|a| a.value(row)),
        _ => None,
    };
    if let Some(raw) = bytes {
        out.push_str("\\x");
        for b in raw {
            let _ = write!(out, "{b:02x}");
        }
        return Ok(());
    }
    write!(out, "{}", fmt.value(row)).map_err(runtime)
}

pub fn error_sqlstate(err: &Error) -> &'static str {
    match err {
        Error::PermissionDenied(_) => "42501",
        Error::NotFound(_) | Error::VersionGone(_) => "42P01",
        Error::Definition(_) | Error::Schema(_) | Error::Planning(_) => "42601",
        Error::RateLimited(_) => "53400",
        Error::Runtime(msg) if msg.contains("timed out") => "57014",
        Error::Runtime(msg) if msg.contains("budget exceeded") => "54000",
        Error::Runtime(_) | Error::Call(_) | Error::PlanStale => "XX000",
    }
}

pub async fn flush_buf<W: AsyncWrite + Unpin>(io: &mut W, buf: &mut BytesMut) -> Result<()> {
    if !buf.is_empty() {
        io.write_all(buf).await.map_err(runtime)?;
        buf.clear();
    }
    io.flush().await.map_err(runtime)
}
