use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, Result};

use crate::Message;

/// One message: its JSON header and, for messages that carry rows, an Arrow batch.
/// The direct-call transport passes `Frame`s without encoding them.
#[derive(Clone, Debug)]
pub struct Frame {
    pub message: Message,
    pub body: Option<RecordBatch>,
}

impl Frame {
    pub fn new(message: Message) -> Frame {
        Frame {
            message,
            body: None,
        }
    }
    pub fn with_body(message: Message, body: RecordBatch) -> Frame {
        Frame {
            message,
            body: Some(body),
        }
    }
}

/// How the body of an encoded frame travels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum BodyKind {
    None = 0,
    /// The Arrow IPC stream follows the header.
    Inline = 1,
    /// The payload names a shared-memory segment holding the Arrow IPC stream
    /// (`name\nlen`); only the shared-memory transport produces it.
    Shm = 2,
    /// The payload names a region of the sender's arena (`name\noffset\nlen`) holding the
    /// batch as buffers (`transport/buffers.rs`); only the shared-memory transport
    /// produces it.
    Buffers = 3,
}

impl BodyKind {
    fn from_u8(b: u8) -> Result<BodyKind> {
        match b {
            0 => Ok(BodyKind::None),
            1 => Ok(BodyKind::Inline),
            2 => Ok(BodyKind::Shm),
            3 => Ok(BodyKind::Buffers),
            _ => Err(Error::Protocol(format!("unknown body kind {b}"))),
        }
    }
}

/// A frame as read from a byte stream, before its body is decoded.
pub struct RawFrame {
    pub message: Message,
    pub kind: BodyKind,
    pub payload: Buffer,
}

/// The Arrow IPC stream encoding of one batch.
pub fn ipc_bytes(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut w = StreamWriter::try_new(&mut out, &batch.schema()).map_err(Error::protocol)?;
    w.write(batch).map_err(Error::protocol)?;
    w.finish().map_err(Error::protocol)?;
    drop(w);
    Ok(out)
}

/// Column of a `Rows` or `Expand` batch: each row's RNG seed, derived from its cell key
/// (`seed`). The worker seeds before it calls the function on the row.
pub const SEED: &str = "__fg_seed";

/// The RNG seed of a call or cell: the first 8 bytes of its key.
pub fn seed(key: &fg_core::Key) -> u64 {
    u64::from_le_bytes(key.0[..8].try_into().expect("a key has 32 bytes"))
}

/// The body of a `Batch` to a worker: the op's input columns only (design §6). The rows'
/// `_id`s stay with the node, which matches results to rows by position; only a fused
/// graph's router, which places rows by root `_id`, gets them.
pub fn worker_body(input: &RecordBatch) -> RecordBatch {
    match input.schema().index_of("_id") {
        Ok(i) => {
            let keep: Vec<usize> = (0..input.num_columns()).filter(|c| *c != i).collect();
            input
                .project(&keep)
                .expect("projection of existing columns")
        }
        Err(_) => input.clone(),
    }
}

/// Prefix of the internal column next to a tensor column `<c>` that holds a CUDA IPC handle
/// per row whose value a worker produced on a GPU: a reader process on the same machine opens
/// it in place. Every handle is delivered to exactly one reader or sent back (`Discard`) to
/// its producer, named by the field's `fg.producer` metadata.
pub const HANDLES: &str = "__fg_cuda_";

/// `PRODUCER` metadata key of a `HANDLES` column: the worker process that exported it.
pub const PRODUCER: &str = "fg.producer";

/// `input` without its `HANDLES` columns, and those columns with their producers.
pub fn split_handles(input: &RecordBatch) -> (RecordBatch, Vec<(ArrayRef, String)>) {
    let schema = input.schema();
    let (mut keep, mut out) = (Vec::new(), Vec::new());
    for (i, f) in schema.fields().iter().enumerate() {
        if f.name().starts_with(HANDLES) {
            let producer = f.metadata().get(PRODUCER).cloned().unwrap_or_default();
            out.push((input.column(i).clone(), producer));
        } else {
            keep.push(i);
        }
    }
    if out.is_empty() {
        return (input.clone(), out);
    }
    (
        input
            .project(&keep)
            .expect("projection of existing columns"),
        out,
    )
}

/// Decode an Arrow IPC stream of one batch. The arrays point into `buf` (no copy).
pub fn ipc_decode(mut buf: Buffer) -> Result<RecordBatch> {
    let mut decoder = StreamDecoder::new();
    let mut batch = None;
    while !buf.is_empty() {
        if let Some(b) = decoder.decode(&mut buf).map_err(Error::protocol)? {
            batch.get_or_insert(b);
        }
    }
    decoder.finish().map_err(Error::protocol)?;
    batch.ok_or_else(|| Error::Protocol("empty Arrow stream in frame body".into()))
}

/// Wire layout: `u32 len ‖ u8 body kind ‖ u32 header len ‖ JSON header ‖ payload`, where
/// `len` counts every byte after itself. All integers are little-endian. Returns the bytes
/// before the payload only, so the payload is written beside them with no copy
/// (`Tx::send_raw`, spec 3.12).
pub fn encode_raw(message: &Message, kind: BodyKind, payload_len: usize) -> Result<Vec<u8>> {
    let header = serde_json::to_vec(message).map_err(Error::protocol)?;
    let total = 1 + 4 + header.len() + payload_len;
    let total32 = u32::try_from(total)
        .map_err(|_| Error::Protocol(format!("frame of {total} bytes is too large")))?;
    let mut out = Vec::with_capacity(4 + 1 + 4 + header.len());
    out.extend_from_slice(&total32.to_le_bytes());
    out.push(kind as u8);
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    Ok(out)
}

/// Encode a whole frame with its body inline: the Arrow IPC stream is written in place after
/// the header, one copy of the batch's buffers.
pub fn encode_frame(frame: &Frame) -> Result<bytes::Bytes> {
    let Some(b) = &frame.body else {
        return encode_raw(&frame.message, BodyKind::None, 0).map(bytes::Bytes::from);
    };
    let header = serde_json::to_vec(&frame.message).map_err(Error::protocol)?;
    // The rows' own bytes: a slice of a large batch does not reserve its parent's buffers.
    let rows: usize = b
        .columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0))
        .sum();
    let mut out = Vec::with_capacity(4 + 1 + 4 + header.len() + rows + 1024);
    out.extend_from_slice(&[0; 4]);
    out.push(BodyKind::Inline as u8);
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    let mut w = StreamWriter::try_new(&mut out, &b.schema()).map_err(Error::protocol)?;
    w.write(b).map_err(Error::protocol)?;
    w.finish().map_err(Error::protocol)?;
    drop(w);
    let total = u32::try_from(out.len() - 4)
        .map_err(|_| Error::Protocol(format!("frame of {} bytes is too large", out.len() - 4)))?;
    out[..4].copy_from_slice(&total.to_le_bytes());
    Ok(bytes::Bytes::from(out))
}

/// Split one frame (the bytes after its leading length) into header and payload.
pub fn decode_raw(bytes: Buffer) -> Result<RawFrame> {
    if bytes.len() < 5 {
        return Err(Error::Protocol("short frame".into()));
    }
    let kind = BodyKind::from_u8(bytes[0])?;
    let hlen = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
    let hend = 5usize
        .checked_add(hlen)
        .ok_or_else(|| Error::Protocol("short header".into()))?;
    let header = bytes
        .get(5..hend)
        .ok_or_else(|| Error::Protocol("short header".into()))?;
    let message = crate::message::from_json(header)?;
    let payload = bytes.slice(hend);
    Ok(RawFrame {
        message,
        kind,
        payload,
    })
}

/// A whole encoded frame, its leading length included (`encode_frame` bytes, as `Chunk`s
/// reassemble them), split into header and payload. E: Protocol when the length is wrong.
pub(crate) fn decode_whole(bytes: bytes::Bytes) -> Result<RawFrame> {
    let len = bytes
        .get(..4)
        .map(|b| u32::from_le_bytes(b.try_into().unwrap()) as usize);
    if len != Some(bytes.len().saturating_sub(4)) {
        return Err(Error::Protocol(format!(
            "a reassembled frame of {} bytes says {len:?}",
            bytes.len()
        )));
    }
    decode_raw(Buffer::from(bytes).slice(4))
}

/// Bytes a read may take beyond the frame being read.
const READ_AHEAD: usize = 256 << 10;
/// Maximum single wire frame length (256 MiB); larger payloads travel as `Chunk`s.
pub const MAX_FRAME: usize = 256 << 20;
/// Maximum bytes reserved ahead of received bytes so 4 forged wire bytes cannot OOM-allocate.
const MAX_RESERVE: usize = 1 << 20;

/// Incremental frame splitting for byte streams: feed bytes in any chunks, take whole
/// frames out.
#[derive(Default)]
pub struct FrameSplitter {
    buf: Vec<u8>,
    /// Where the first frame not taken yet starts in `buf`.
    start: usize,
}

impl FrameSplitter {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer().extend_from_slice(bytes);
    }

    /// Rejects a wire frame whose declared length exceeds [`MAX_FRAME`].
    pub fn check_len(&self) -> Result<()> {
        if let Some(len) = self.frame_len()
            && len > MAX_FRAME
        {
            return Err(Error::Protocol(format!(
                "frame of {len} bytes exceeds max {MAX_FRAME}"
            )));
        }
        Ok(())
    }

    /// The buffer to append the next bytes to (a reader's `read_buf`). Reserves up to
    /// `MAX_RESERVE` ahead of received bytes (capped at the declared frame length), so 4
    /// forged length bytes cannot trigger a multi-GiB allocation while legitimate frames
    /// grow smoothly without extra copies.
    pub fn buffer(&mut self) -> &mut Vec<u8> {
        if self.start > 0 {
            self.buf.drain(..self.start);
            self.start = 0;
        }
        match self.frame_len() {
            Some(len) if len <= MAX_FRAME && 4 + len > READ_AHEAD => {
                let remaining = (4 + len).saturating_sub(self.buf.len());
                let step = MAX_RESERVE.max(self.buf.len()).min(remaining);
                self.buf.reserve_exact(step);
            }
            _ => self.buf.reserve(READ_AHEAD),
        }
        &mut self.buf
    }

    fn frame_len(&self) -> Option<usize> {
        let b = self.buf.get(self.start..self.start + 4)?;
        Some(u32::from_le_bytes(b.try_into().unwrap()) as usize)
    }

    /// The next complete frame's bytes (without the length prefix), if one is buffered.
    pub fn next_frame(&mut self) -> Option<Buffer> {
        let len = self.frame_len()?;
        let end = self.start.checked_add(4)?.checked_add(len)?;
        if self.buf.len() < end {
            return None;
        }
        if self.start == 0 && end == self.buf.len() {
            if self.buf.capacity() <= len.saturating_mul(2).max(4096) {
                return Some(
                    Buffer::from_vec(std::mem::take(&mut self.buf)).slice_with_length(4, len),
                );
            }
            let frame = Buffer::from(&self.buf[4..end]);
            self.buf.clear();
            return Some(frame);
        }
        let frame = Buffer::from(&self.buf[self.start + 4..end]);
        self.start = end;
        Some(frame)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};

    use super::*;
    use crate::{Env, to_raw};

    fn batch(n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(Int64Array::from((0..n).collect::<Vec<_>>())) as ArrayRef,
            ),
            (
                "s",
                Arc::new(StringArray::from(
                    (0..n).map(|i| format!("row {i}")).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    /// Decode one frame whose body (if any) is inline.
    fn decode_frame(bytes: Buffer) -> Result<Frame> {
        let raw = decode_raw(bytes)?;
        let body = match raw.kind {
            BodyKind::None => None,
            BodyKind::Inline => Some(ipc_decode(raw.payload)?),
            BodyKind::Shm | BodyKind::Buffers => {
                return Err(Error::Protocol(
                    "shared-memory body without shared memory".into(),
                ));
            }
        };
        Ok(Frame {
            message: raw.message,
            body,
        })
    }

    fn env(key: u64) -> Env {
        Env {
            pipe: 7,
            key,
            from: 1,
        }
    }

    fn some_messages() -> Vec<Message> {
        vec![
            Message::Request {
                seq: 9,
                method: "status".into(),
                args: to_raw(&serde_json::json!({"job": "job-1"})).unwrap(),
                env: Some(env(3)),
            },
            Message::Reply {
                seq: 9,
                value: to_raw(&serde_json::json!(["running", null])).unwrap(),
            },
            Message::Ack { pipe: 7, key: 3 },
            Message::Chunk {
                chunk: crate::Chunk {
                    pipe: 7,
                    key: 3,
                    index: 1,
                    count: 2,
                },
            },
            Message::JobDone {
                env: env(4),
                job: "job-1".into(),
            },
            Message::Cancel {
                env: None,
                job: "job-1".into(),
                calls: None,
                lease: Some(2),
            },
            Message::SqlRows {
                seq: 5,
                env: env(1),
                end: true,
            },
            Message::Fetch {
                seq: 5,
                hash: fg_core::Key::of(b"h"),
                offset: 1,
                len: Some(2),
                loc: None,
            },
            Message::Error {
                seq: 9,
                kind: "DuplicateId".into(),
                message: "t".into(),
                ids: Some(vec!["a".into()]),
            },
        ]
    }

    #[test]
    fn messages_round_trip_requests_and_replies_included() {
        for (i, m) in some_messages().into_iter().enumerate() {
            let body = (i % 2 == 0).then(|| batch(i as i64 + 1));
            let frame = Frame {
                message: m.clone(),
                body: body.clone(),
            };
            let bytes = encode_frame(&frame).unwrap();
            let back = decode_frame(Buffer::from_vec(bytes[4..].to_vec())).unwrap();
            assert_eq!(
                serde_json::to_string(&back.message).unwrap(),
                serde_json::to_string(&m).unwrap()
            );
            assert_eq!(back.body, body);
        }
    }

    #[test]
    fn a_request_whose_tag_is_not_first_still_parses() {
        let json = br#"{"seq":1,"method":"m","args":{"a":1},"type":"Request"}"#;
        match crate::message::from_json(json).unwrap() {
            Message::Request {
                seq,
                method,
                args,
                env,
            } => {
                assert_eq!(
                    (seq, method.as_str(), args.get(), env),
                    (1, "m", r#"{"a":1}"#, None)
                );
            }
            other => panic!("got {}", other.name()),
        }
    }

    #[test]
    fn splitter_handles_every_split_point() {
        let frames: Vec<Frame> = some_messages()
            .into_iter()
            .take(4)
            .enumerate()
            .map(|(i, m)| Frame {
                message: m,
                body: (i % 2 == 1).then(|| batch(5)),
            })
            .collect();
        let wire: Vec<u8> = frames
            .iter()
            .flat_map(|f| encode_frame(f).unwrap().to_vec())
            .collect();
        for cut in 0..wire.len() {
            let mut s = FrameSplitter::default();
            let mut got = Vec::new();
            for part in [&wire[..cut], &wire[cut..]] {
                s.push(part);
                while let Some(f) = s.next_frame() {
                    got.push(decode_frame(f).unwrap());
                }
            }
            assert_eq!(got.len(), frames.len(), "cut at {cut}");
            for (a, b) in got.iter().zip(&frames) {
                assert_eq!(a.message.name(), b.message.name());
                assert_eq!(a.body, b.body);
            }
        }
    }

    #[test]
    fn a_frame_larger_than_a_read_is_read_in_place() {
        let big = Frame::with_body(Message::Ack { pipe: 1, key: 1 }, batch(30_000));
        let small = encode_frame(&Frame::new(Message::Ack { pipe: 1, key: 2 })).unwrap();
        let wire = encode_frame(&big).unwrap();
        assert!(wire.len() > 2 * READ_AHEAD);
        assert!(wire.len() <= MAX_RESERVE);
        let mut s = FrameSplitter::default();
        s.push(&wire[..100]);
        let at = s.buffer().as_ptr();
        for chunk in wire[100..].chunks(READ_AHEAD / 3) {
            s.push(chunk);
        }
        let f = s.next_frame().unwrap();
        assert_eq!(
            f.as_ptr(),
            at.wrapping_add(4),
            "the body is the buffer it was read into"
        );
        assert_eq!(decode_frame(f).unwrap().body.unwrap(), batch(30_000));
        s.push(&small);
        assert_eq!(
            decode_frame(s.next_frame().unwrap())
                .unwrap()
                .message
                .name(),
            "Ack"
        );
        assert!(s.next_frame().is_none());
    }

    #[test]
    fn forged_huge_frame_length_does_not_oom_and_is_rejected() {
        let mut s = FrameSplitter::default();
        s.push(&u32::MAX.to_le_bytes());
        assert!(s.check_len().is_err());
        assert!(s.buffer().capacity() <= 2 * MAX_RESERVE);
    }
}
