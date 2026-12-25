//! Session framing limits and shared-memory header layout.
use tl_core::{Result, invalid};

/// Session layout. Each stream has one operation in flight. Reserve the
/// first for short requests even when every data stream is out of credit.
pub const SESSION_STREAMS: usize = 4;
pub const FRAME_BYTES: usize = 1 << 20;
pub const WINDOW_FRAMES: u32 = 4;
pub const PROTOCOL_VERSION: u32 = 8;
pub const PLAN_FRAGMENT: u8 = 1;
pub const PLAN_BYTES: usize = 16 * FRAME_BYTES;

/// Local Linux Unix sessions switch payloads at or above `SHARED_THRESHOLD` to
/// sealed `memfd` shared memory. Each shared frame starts with an 8-byte header
/// `[tag, 0, 0, 0, 0, 0, 0, 0]` so Arrow IPC begins 8-byte aligned at offset 8.
pub const SHARED_THRESHOLD: usize = 64 << 10;
pub const SHARED_HEADER: usize = 8;
pub const LOCAL_FRAME_BYTES: usize = 4 << 20;
pub const LOCAL_WINDOW_BYTES: u64 = 16 << 20;

pub const fn session_window_bytes(local: bool, stream: usize) -> u64 {
    if local && stream != 0 { LOCAL_WINDOW_BYTES } else { FRAME_BYTES as u64 }
}

pub const fn shared_header(tag: u8) -> [u8; SHARED_HEADER] {
    [tag, 0, 0, 0, 0, 0, 0, 0]
}

pub fn shared_tag(header: &[u8; SHARED_HEADER]) -> Result<u8> {
    if header[1..] != [0; SHARED_HEADER - 1] {
        return Err(invalid("malformed shared frame header"));
    }
    Ok(header[0])
}

/// SDK edit frames carry raw NDJSON fragments and one little-endian u64 byte count.
pub const EDIT_FRAGMENT: u8 = 2;
pub const EDIT_END: u8 = 3;

/// SDK attachments precede the corresponding NDJSON row. Clients transfer
/// their contents directly to object storage when the owner is remote.
pub const EDIT_HEADER: usize = 11;
pub fn attachment_header(header: &[u8]) -> Result<(usize, u64)> {
    let Some([0x1e, low, high, length @ ..]) = header.get(..EDIT_HEADER) else {
        return Err(invalid("invalid edit attachment prefix"));
    };
    let n = u16::from_le_bytes([*low, *high]) as usize;
    let size = u64::from_le_bytes(length.try_into().unwrap());
    if n == 0 || size == 0 || size > 32 << 30 {
        return Err(invalid("invalid edit attachment size"));
    }
    Ok((n, size))
}
