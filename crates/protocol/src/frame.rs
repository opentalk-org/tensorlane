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
/// `len` counts every byte after itself. All integers are little-endian.
pub fn encode_raw(message: &Message, kind: BodyKind, payload: &[u8]) -> Result<Vec<u8>> {
    let header = serde_json::to_vec(message).map_err(Error::protocol)?;
    let total = 1 + 4 + header.len() + payload.len();
    let total32 = u32::try_from(total)
        .map_err(|_| Error::Protocol(format!("frame of {total} bytes is too large")))?;
    let mut out = Vec::with_capacity(4 + total);
    out.extend_from_slice(&total32.to_le_bytes());
    out.push(kind as u8);
    out.extend_from_slice(&(header.len() as u32).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(payload);
    Ok(out)
}

/// Encode a frame with its body inline: the Arrow IPC stream is written in place after the
/// header, one copy of the batch's buffers.
pub fn encode_frame(frame: &Frame) -> Result<Vec<u8>> {
    let Some(b) = &frame.body else {
        return encode_raw(&frame.message, BodyKind::None, &[]);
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
    Ok(out)
}

/// Split one frame (the bytes after its leading length) into header and payload.
pub fn decode_raw(bytes: Buffer) -> Result<RawFrame> {
    if bytes.len() < 5 {
        return Err(Error::Protocol("short frame".into()));
    }
    let kind = BodyKind::from_u8(bytes[0])?;
    let hlen = u32::from_le_bytes(bytes[1..5].try_into().unwrap()) as usize;
    let header = bytes
        .get(5..5 + hlen)
        .ok_or_else(|| Error::Protocol("short header".into()))?;
    let message: Message = serde_json::from_slice(header).map_err(Error::protocol)?;
    let payload = bytes.slice(5 + hlen);
    Ok(RawFrame {
        message,
        kind,
        payload,
    })
}

/// Decode one frame whose body (if any) is inline.
#[cfg(test)]
fn decode_frame(bytes: Buffer) -> Result<Frame> {
    let raw = decode_raw(bytes)?;
    let body = match raw.kind {
        BodyKind::None => None,
        BodyKind::Inline => Some(ipc_decode(raw.payload)?),
        BodyKind::Shm | BodyKind::Buffers => {
            return Err(Error::Protocol(
                "shared-memory body on a transport without shared memory".into(),
            ));
        }
    };
    Ok(Frame {
        message: raw.message,
        body,
    })
}

/// Bytes a read may take beyond the frame being read.
const READ_AHEAD: usize = 256 << 10;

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

    /// The buffer to append the next bytes to (a reader's `read_buf`). A frame larger than
    /// a read gets room for exactly its rest: its bytes are not copied again as they arrive,
    /// and the buffer becomes the frame's body.
    pub fn buffer(&mut self) -> &mut Vec<u8> {
        self.buf.drain(..self.start);
        self.start = 0;
        match self.frame_len() {
            Some(len) if 4 + len > READ_AHEAD => self
                .buf
                .reserve_exact((4 + len).saturating_sub(self.buf.len())),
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
        let end = self.start + 4 + len;
        if self.buf.len() < end {
            return None;
        }
        if self.start == 0 && end == self.buf.len() {
            return Some(Buffer::from_vec(std::mem::take(&mut self.buf)).slice_with_length(4, len));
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
    use crate::{
        BatchMode, CallRecord, CallStatus, CommitRecord, GraphSpec, JobPlan, Resources, WireError,
    };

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

    fn err() -> WireError {
        WireError {
            row: 3,
            attempt: 2,
            error_type: "ValueError".into(),
            message: "bad".into(),
            traceback: "tb".into(),
            out_of_memory: false,
        }
    }

    /// One instance of every message type, every field set.
    fn every_message() -> Vec<Message> {
        let plan = JobPlan {
            job_id: "job-1".into(),
            graph: GraphSpec::default(),
            listed: ["n1".to_string()].into(),
            live_tables: Default::default(),
            fixed: [("t".to_string(), 3)].into(),
            recipes: Default::default(),
            refresh: Default::default(),
            slices: Default::default(),
            limit: Some(5),
            codes: Default::default(),
            follow: false,
            calls: Default::default(),
            loops: Default::default(),
            bundle: "ab".into(),
            code: None,
            declared: [("double".to_string(), "v1".to_string())].into(),
            partition: None,
            split_rows: false,
            cache_versions: Default::default(),
            heads: Default::default(),
            sizes: Default::default(),
            manifests: Default::default(),
            files: Default::default(),
            blobs: Default::default(),
            coverage: Default::default(),
            partitions: 1024,
            new_tables: Default::default(),
            split: None,
            idle_ms: None,
            stores: Default::default(),
        };
        vec![
            Message::Hello {
                process: "123".into(),
                role: "worker".into(),
                project: "demo".into(),
                worker: Some("gpu".into()),
                ops: vec!["f".into()],
                language: "python".into(),
                resources: Resources {
                    cpu: 2.0,
                    gpu: 1.0,
                    memory_bytes: 1 << 30,
                    gpu_memory: vec![],
                },
                transports: vec!["shm".into(), "unix".into()],
                host: "h1".into(),
                labels: vec!["gpu".into()],
                listen: Some("127.0.0.1:1".into()),
                token: Some("tok".into()),
                code: Default::default(),
            },
            Message::Assign {
                job: "job-1".into(),
                op: "f".into(),
                op_key: "ab".into(),
                bundle: Some("cd".into()),
                entry: "ef".into(),
                init: "{}".into(),
                batch: Some(crate::BatchSpec {
                    max_items: 8,
                    max_cost: Some(2.0),
                    cost: Some(crate::Cost::Column("c".into())),
                    max_wait_ms: 50,
                }),
                workdir: Some("/w".into()),
            },
            Message::Batch {
                seq: 1,
                job: "job-1".into(),
                op: "f".into(),
                node: "n1".into(),
                mode: BatchMode::Stream,
                process: Some(1),
                stream: Some(crate::StreamStart {
                    call_id: "call-1".into(),
                    seed: 7,
                    starts: vec![("xs".into(), 1, 5)],
                    rank: 1,
                    ranks: 2,
                    group: Some(crate::RankPlace {
                        master: "gpu-0".into(),
                        local_rank: 0,
                        local_ranks: 1,
                    }),
                }),
                feed: true,
            },
            Message::Result {
                seq: 1,
                errors: vec![err()],
                worker: "w".into(),
                seconds: Some(0.25),
            },
            Message::Read {
                seq: 2,
                call: 9,
                param: "xs".into(),
                pass: 1,
                from: 10,
                max_rows: 64,
            },
            Message::Rows {
                seq: 2,
                call: 9,
                param: "xs".into(),
                end: true,
            },
            Message::Yield {
                seq: 3,
                call: 9,
                errors: vec![err()],
                positions: Some("{}".into()),
            },
            Message::Return {
                seq: 4,
                call: 9,
                errors: vec![],
            },
            Message::Fetch {
                seq: 5,
                hash: "h".into(),
                offset: 100,
                len: Some(100),
            },
            Message::Blob {
                seq: 5,
                hash: "h".into(),
                offset: 100,
                path: Some("/p".into()),
            },
            Message::Log {
                job: "job-1".into(),
                op: "f".into(),
                stream: "stdout".into(),
                line: "hi".into(),
            },
            Message::Commit {
                seq: 6,
                record: CommitRecord {
                    job_id: "job-1".into(),
                    table: "t".into(),
                    lance_version: 4,
                    rows: 10,
                    columns: Some(vec!["y".into()]),
                },
            },
            Message::Ack { seq: 6 },
            Message::Lease {
                project: "demo".into(),
                store: "/s".into(),
                catalog: "sqlite:///s/c".into(),
                home: "n1".into(),
                placement: vec![crate::Placement {
                    worker: "w".into(),
                    node: "n1".into(),
                    host: "h1".into(),
                    addr: None,
                    count: 2,
                    unplaced: None,
                }],
                plan: Box::new(plan),
                generation: 2,
                credentials: None,
                chunked: true,
                given: vec![],
            },
            Message::Heartbeat { generation: 2 },
            Message::Cancel {
                job: "job-1".into(),
            },
            Message::CallDone {
                seq: 7,
                record: CallRecord {
                    id: "call-1".into(),
                    job_id: "job-1".into(),
                    op: "f".into(),
                    call_key: fg_core::Key::of(b"k"),
                    table: Some("t".into()),
                    status: CallStatus::Succeeded,
                    rows_out: 3,
                    result_blob: None,
                    cursor: None,
                    base: None,
                },
            },
            Message::SqlRows { seq: 8, end: false },
            Message::Request {
                seq: 9,
                method: "status".into(),
                args: serde_json::json!({"job": "job-1"}),
            },
            Message::Reply {
                seq: 9,
                value: serde_json::json!(["running", null]),
            },
            Message::Error {
                seq: 9,
                kind: "NotFound".into(),
                message: "x".into(),
            },
        ]
    }

    #[test]
    fn every_message_round_trips() {
        let all = every_message();
        let names: std::collections::BTreeSet<_> = all.iter().map(|m| m.name()).collect();
        for want in [
            "Hello",
            "Assign",
            "Batch",
            "Result",
            "Read",
            "Rows",
            "Yield",
            "Return",
            "Fetch",
            "Blob",
            "Log",
            "Commit",
            "Ack",
            "Lease",
            "Heartbeat",
            "Cancel",
        ] {
            assert!(names.contains(want), "{want} missing");
        }
        for (i, m) in all.into_iter().enumerate() {
            let body = (i % 2 == 0).then(|| batch(i as i64 + 1));
            let frame = Frame {
                message: m.clone(),
                body: body.clone(),
            };
            let bytes = encode_frame(&frame).unwrap();
            let back = decode_frame(Buffer::from_vec(bytes[4..].to_vec())).unwrap();
            assert_eq!(
                serde_json::to_value(&back.message).unwrap(),
                serde_json::to_value(&m).unwrap()
            );
            assert_eq!(back.body, body);
        }
    }

    #[test]
    fn splitter_handles_every_split_point() {
        let frames: Vec<Frame> = every_message()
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
            .flat_map(|f| encode_frame(f).unwrap())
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
    fn random_sizes_round_trip() {
        let mut state = 0x9e3779b97f4a7c15u64;
        for _ in 0..50 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let n = (state % 5000) as i64;
            let f = Frame::with_body(Message::Ack { seq: n as u64 }, batch(n));
            let bytes = encode_frame(&f).unwrap();
            let mut s = FrameSplitter::default();
            let step = 1 + (state % 997) as usize;
            let mut out = None;
            for chunk in bytes.chunks(step) {
                s.push(chunk);
                if let Some(b) = s.next_frame() {
                    out = Some(decode_frame(b).unwrap());
                }
            }
            assert_eq!(out.unwrap().body.unwrap(), batch(n));
        }
    }

    #[test]
    fn a_frame_larger_than_a_read_is_read_in_place() {
        let big = Frame::with_body(Message::Ack { seq: 1 }, batch(100_000));
        let small = encode_frame(&Frame::new(Message::Ack { seq: 2 })).unwrap();
        let wire = encode_frame(&big).unwrap();
        assert!(wire.len() > 2 * READ_AHEAD);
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
        assert_eq!(decode_frame(f).unwrap().body.unwrap(), batch(100_000));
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
}
