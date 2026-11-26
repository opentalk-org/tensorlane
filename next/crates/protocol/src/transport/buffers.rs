//! The body encoding of every shared-memory frame (`BodyKind::Buffers`): a batch as its
//! ArrayData tree, each buffer either copied once straight into an arena region (`Inline`)
//! or left where it already is in shared memory and named (`Ref`, so tensors handed from
//! one worker to another are never copied). The receiver rebuilds the arrays with buffers
//! pointing into the mappings. TCP bodies stay Arrow IPC: across machines bytes are
//! always copied.
//!
//! Region layout: `u32 header length ‖ JSON header ‖ u32 schema length ‖ schema ‖ zero
//! padding to 64 bytes ‖ inline buffers`, each inline buffer starting 64-byte aligned. The
//! schema is an Arrow IPC schema message as raw bytes (so field metadata survives); the
//! header holds one node per array: length, offset, null count, validity and data buffers,
//! children. Arrays keep their offsets, so sliced and dictionary arrays need no re-encoding.

use std::sync::Arc;

use arrow_array::{RecordBatch, make_array};
use arrow_buffer::Buffer;
use arrow_data::{ArrayData, ArrayDataBuilder};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions};
use arrow_schema::{DataType, Schema};
use fg_core::{Error, Result};
use serde::{Deserialize, Serialize};

const ALIGN: usize = 64;

static COPIED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static NAMED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Bytes of buffers this process has copied into bodies, and bytes it named as `Ref`s.
pub fn body_bytes() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (COPIED.load(Relaxed), NAMED.load(Relaxed))
}

/// A buffer that already lives in a shared-memory file: the receiver maps it there.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Ref {
    pub file: String,
    pub offset: u64,
    pub len: u64,
    /// The sender keeps the buffer alive until the receiver returns this id (`Unref`).
    pub lend: u64,
}

/// Where a body was written: a region of the sender's arena.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BodyHandle {
    pub arena: String,
    pub offset: u64,
    pub len: u64,
}

/// RAII write guard for a freshly allocated arena region: commits the region once written
/// (allowing wire `Release` to free it) or aborts it if dropped before `commit`.
pub(crate) struct RegionGuard<'a> {
    writer: &'a dyn RegionWriter,
    offset: usize,
    buf: &'a mut [u8],
    committed: bool,
}

impl<'a> RegionGuard<'a> {
    pub(crate) fn new(writer: &'a dyn RegionWriter, offset: usize, buf: &'a mut [u8]) -> Self {
        Self {
            writer,
            offset,
            buf,
            committed: false,
        }
    }

    pub(crate) fn bytes_mut(&mut self) -> &mut [u8] {
        self.buf
    }

    pub(crate) fn commit(mut self) -> usize {
        self.committed = true;
        let off = self.offset;
        self.writer.commit(off);
        off
    }
}

impl Drop for RegionGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.writer.abort(self.offset);
        }
    }
}

/// Hands out writable regions of one arena.
pub(crate) trait RegionWriter {
    /// The arena's file name (under the shared-memory dir).
    fn arena(&self) -> &str;
    /// A free region of `len` bytes, 64-byte aligned, guarded against premature wire release.
    /// `None` when the arena has no room.
    fn alloc(&self, len: usize) -> Option<RegionGuard<'_>>;
    /// Marks a region finalized and ready for the peer to release.
    fn commit(&self, offset: usize);
    /// Releases a region that was aborted before its handle was handed out.
    fn abort(&self, offset: usize);
}

#[derive(Serialize, Deserialize)]
enum Loc {
    /// `(offset, len)` inside the region.
    #[serde(rename = "i")]
    Inline(u64, u64),
    #[serde(rename = "r")]
    Ref(Ref),
}

#[derive(Serialize, Deserialize)]
struct Node {
    len: usize,
    offset: usize,
    nulls: usize,
    /// The validity buffer, absent when the array has no nulls.
    validity: Option<Loc>,
    buffers: Vec<Loc>,
    children: Vec<Node>,
}

#[derive(Serialize, Deserialize)]
struct Header {
    rows: usize,
    columns: Vec<Node>,
}

struct Layout<'a> {
    can_ref: &'a dyn Fn(&Buffer) -> Option<Ref>,
    inline: Vec<(usize, Buffer)>,
    end: usize,
    named: u64,
}

impl Layout<'_> {
    fn loc(&mut self, b: &Buffer) -> Loc {
        if let Some(r) = (self.can_ref)(b) {
            self.named += r.len;
            return Loc::Ref(r);
        }
        let at = self.end;
        self.inline.push((at, b.clone()));
        self.end = (at + b.len()).div_ceil(ALIGN) * ALIGN;
        Loc::Inline(at as u64, b.len() as u64)
    }

    fn node(&mut self, d: &ArrayData) -> Node {
        // The receiver reads validity bits at the array's offset; a null buffer whose own
        // bit offset differs is realigned (rare: arrays built from parts).
        let validity = d.nulls().filter(|n| n.null_count() > 0).map(|n| {
            if n.offset() == d.offset() {
                self.loc(n.buffer())
            } else {
                let bits = arrow_buffer::BooleanBuffer::from_iter(
                    std::iter::repeat_n(true, d.offset()).chain(n.iter()),
                );
                self.loc(bits.inner())
            }
        });
        Node {
            len: d.len(),
            offset: d.offset(),
            nulls: d.null_count(),
            validity,
            buffers: d.buffers().iter().map(|b| self.loc(b)).collect(),
            children: d.child_data().iter().map(|c| self.node(c)).collect(),
        }
    }
}

/// The IPC schema message of `schema`. The sender keeps the bytes of the last schema it
/// encoded, so a stream of batches of one `Arc<Schema>` encodes it once.
fn schema_bytes(schema: &Arc<Schema>) -> Arc<Vec<u8>> {
    type Last = std::sync::Mutex<Option<(Arc<Schema>, Arc<Vec<u8>>)>>;
    static LAST: Last = std::sync::Mutex::new(None);
    let mut last = LAST.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((s, b)) = &*last
        && Arc::ptr_eq(s, schema)
    {
        return b.clone();
    }
    let msg = IpcDataGenerator::default()
        .schema_to_bytes_with_dictionary_tracker(
            schema,
            &mut DictionaryTracker::new(false),
            &IpcWriteOptions::default(),
        )
        .ipc_message;
    let bytes = Arc::new(msg);
    *last = Some((schema.clone(), bytes.clone()));
    bytes
}

fn schema_from_bytes(bytes: &[u8]) -> Result<Schema> {
    let msg = arrow_ipc::root_as_message(bytes).map_err(Error::protocol)?;
    let fb = msg
        .header_as_schema()
        .ok_or_else(|| Error::Protocol("body holds no schema".into()))?;
    Ok(arrow_ipc::convert::fb_to_schema(fb))
}

/// Write `batch` into a region from `out`. Buffers `can_ref` names stay where they are;
/// the rest are copied once into the region. `None` when the arena has no room.
pub(crate) fn encode(
    batch: &RecordBatch,
    out: &dyn RegionWriter,
    can_ref: &dyn Fn(&Buffer) -> Option<Ref>,
) -> Result<Option<BodyHandle>> {
    let mut layout = Layout {
        can_ref,
        inline: Vec::new(),
        end: 0,
        named: 0,
    };
    let columns: Vec<Node> = batch
        .columns()
        .iter()
        .map(|c| layout.node(&c.to_data()))
        .collect();
    let header = serde_json::to_vec(&Header {
        rows: batch.num_rows(),
        columns,
    })
    .map_err(Error::protocol)?;
    let schema = schema_bytes(&batch.schema());
    let hlen32 = u32::try_from(header.len())
        .map_err(|_| Error::Protocol("body header exceeds u32".into()))?;
    let slen32 = u32::try_from(schema.len())
        .map_err(|_| Error::Protocol("body schema exceeds u32".into()))?;
    let schema_at = 4usize
        .checked_add(header.len())
        .and_then(|v| v.checked_add(4))
        .ok_or_else(|| Error::Protocol("body layout overflow".into()))?;
    let data_at = schema_at
        .checked_add(schema.len())
        .and_then(|v| v.checked_add(ALIGN - 1))
        .map(|v| (v / ALIGN) * ALIGN)
        .ok_or_else(|| Error::Protocol("body layout overflow".into()))?;
    let total = data_at
        .checked_add(layout.end)
        .ok_or_else(|| Error::Protocol("body layout overflow".into()))?;
    let Some(mut guard) = out.alloc(total) else {
        return Ok(None);
    };
    {
        let region = guard.bytes_mut();
        region[..4].copy_from_slice(&hlen32.to_le_bytes());
        region[4..4 + header.len()].copy_from_slice(&header);
        region[schema_at - 4..schema_at].copy_from_slice(&slen32.to_le_bytes());
        region[schema_at..schema_at + schema.len()].copy_from_slice(&schema);
        region[schema_at + schema.len()..data_at].fill(0);
        let data = &mut region[data_at..total];
        let mut end = 0;
        for (at, b) in &layout.inline {
            data[end..*at].fill(0);
            data[*at..*at + b.len()].copy_from_slice(b.as_slice());
            end = at + b.len();
        }
        data[end..].fill(0);
    }
    let offset = guard.commit();
    let copied: usize = layout.inline.iter().map(|(_, b)| b.len()).sum();
    COPIED.fetch_add(copied as u64, std::sync::atomic::Ordering::Relaxed);
    NAMED.fetch_add(layout.named, std::sync::atomic::Ordering::Relaxed);
    Ok(Some(BodyHandle {
        arena: out.arena().to_string(),
        offset: offset as u64,
        len: total as u64,
    }))
}

/// The types of an array's children, as `ArrayData` stores them.
fn child_types(dt: &DataType) -> Vec<DataType> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => vec![f.data_type().clone()],
        DataType::Struct(fs) => fs.iter().map(|f| f.data_type().clone()).collect(),
        DataType::Union(fs, _) => fs.iter().map(|(_, f)| f.data_type().clone()).collect(),
        DataType::Dictionary(_, v) => vec![v.as_ref().clone()],
        DataType::RunEndEncoded(r, v) => vec![r.data_type().clone(), v.data_type().clone()],
        _ => Vec::new(),
    }
}

fn build(
    node: Node,
    dt: &DataType,
    region: &Buffer,
    data_at: usize,
    resolve: &dyn Fn(&Ref) -> Result<Buffer>,
) -> Result<ArrayData> {
    let get = |l: &Loc| -> Result<Buffer> {
        match l {
            Loc::Inline(o, n) => {
                let off = usize::try_from(*o)
                    .ok()
                    .and_then(|o| data_at.checked_add(o))
                    .ok_or_else(|| Error::Protocol("buffer offset overflow".into()))?;
                let len = usize::try_from(*n)
                    .map_err(|_| Error::Protocol("buffer length overflow".into()))?;
                let end = off
                    .checked_add(len)
                    .ok_or_else(|| Error::Protocol("buffer end overflow".into()))?;
                if end > region.len() {
                    return Err(Error::Protocol("buffer outside its region".into()));
                }
                Ok(region.slice_with_length(off, len))
            }
            Loc::Ref(r) => resolve(r),
        }
    };
    let buffers = node.buffers.iter().map(get).collect::<Result<Vec<_>>>()?;
    let validity = node.validity.as_ref().map(get).transpose()?;
    let types = child_types(dt);
    if types.len() != node.children.len() {
        return Err(Error::Protocol(format!(
            "{dt}: {} children in the body, {} in the type",
            node.children.len(),
            types.len()
        )));
    }
    let children = node
        .children
        .into_iter()
        .zip(&types)
        .map(|(c, t)| build(c, t, region, data_at, resolve))
        .collect::<Result<Vec<_>>>()?;
    ArrayDataBuilder::new(dt.clone())
        .len(node.len)
        .offset(node.offset)
        .null_count(node.nulls)
        .null_bit_buffer(validity)
        .buffers(buffers)
        .child_data(children)
        .build()
        .map_err(Error::protocol)
}

/// Rebuild a batch from its region; `resolve` maps each `Ref` buffer. The arrays point
/// into `region` and into what `resolve` returns: nothing is copied.
pub(crate) fn decode(
    region: Buffer,
    resolve: &dyn Fn(&Ref) -> Result<Buffer>,
) -> Result<RecordBatch> {
    if region.len() < 4 {
        return Err(Error::Protocol("short body region".into()));
    }
    let hlen = u32::from_le_bytes(region.as_slice()[..4].try_into().unwrap()) as usize;
    let h_end = 4usize
        .checked_add(hlen)
        .ok_or_else(|| Error::Protocol("body header outside its region".into()))?;
    if h_end > region.len() {
        return Err(Error::Protocol("body header outside its region".into()));
    }
    let header: Header =
        serde_json::from_slice(&region.as_slice()[4..h_end]).map_err(Error::protocol)?;
    let schema_at = h_end
        .checked_add(4)
        .ok_or_else(|| Error::Protocol("body schema outside its region".into()))?;
    if schema_at > region.len() {
        return Err(Error::Protocol("body schema outside its region".into()));
    }
    let slen =
        u32::from_le_bytes(region.as_slice()[h_end..schema_at].try_into().unwrap()) as usize;
    let s_end = schema_at
        .checked_add(slen)
        .ok_or_else(|| Error::Protocol("body schema outside its region".into()))?;
    if s_end > region.len() {
        return Err(Error::Protocol("body schema outside its region".into()));
    }
    let data_at = s_end
        .checked_add(ALIGN - 1)
        .map(|v| (v / ALIGN) * ALIGN)
        .ok_or_else(|| Error::Protocol("body data offset overflow".into()))?;
    let schema = Arc::new(schema_from_bytes(&region.as_slice()[schema_at..s_end])?);
    if schema.fields().len() != header.columns.len() {
        return Err(Error::Protocol(
            "body columns do not match its schema".into(),
        ));
    }
    let columns = header
        .columns
        .into_iter()
        .zip(schema.fields())
        .map(|(n, f)| {
            let data = build(n, f.data_type(), &region, data_at, resolve)?;
            data.validate_full().map_err(Error::protocol)?;
            Ok(make_array(data))
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(header.rows)),
    )
    .map_err(Error::protocol)
}
