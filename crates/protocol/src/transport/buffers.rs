//! The body encoding of every shared-memory frame (`BodyKind::Buffers`): a batch as its
//! ArrayData tree, each buffer either copied once straight into an arena region (`Inline`)
//! or left where it already is in shared memory and named (`Ref`, so tensors handed from
//! one worker to another are never copied). The receiver rebuilds the arrays with buffers
//! pointing into the mappings. TCP bodies stay Arrow IPC: across machines bytes are
//! always copied.
//!
//! Region layout: `u32 header length ‖ JSON header ‖ zero padding to 64 bytes ‖ inline
//! buffers`, each inline buffer starting 64-byte aligned. The header holds the schema (an
//! Arrow IPC schema message, so field metadata survives) and one node per array: length,
//! offset, null count, validity and data buffers, children. Arrays keep their offsets, so
//! sliced and dictionary arrays need no re-encoding.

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

/// Hands out writable regions of one arena.
pub(crate) trait RegionWriter {
    /// The arena's file name (under the shared-memory dir).
    fn arena(&self) -> &str;
    /// A free region of `len` bytes, 64-byte aligned: its offset and bytes. `None` when
    /// the arena has no room.
    // An allocator: each call hands out a region no other caller holds.
    #[allow(clippy::mut_from_ref)]
    fn alloc(&self, len: usize) -> Option<(usize, &mut [u8])>;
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
    /// Arrow IPC schema message, hex.
    schema: String,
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

fn schema_hex(schema: &Schema) -> String {
    let msg = IpcDataGenerator::default()
        .schema_to_bytes_with_dictionary_tracker(
            schema,
            &mut DictionaryTracker::new(false),
            &IpcWriteOptions::default(),
        )
        .ipc_message;
    let mut s = String::with_capacity(msg.len() * 2);
    for b in msg {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn schema_from_hex(hex: &str) -> Result<Schema> {
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2).unwrap_or("zz"), 16))
        .collect::<std::result::Result<Vec<u8>, _>>()
        .map_err(Error::protocol)?;
    let msg = arrow_ipc::root_as_message(&bytes).map_err(Error::protocol)?;
    let fb = msg
        .header_as_schema()
        .ok_or_else(|| Error::Protocol("body header holds no schema".into()))?;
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
        schema: schema_hex(&batch.schema()),
        rows: batch.num_rows(),
        columns,
    })
    .map_err(Error::protocol)?;
    let data_at = (4 + header.len()).div_ceil(ALIGN) * ALIGN;
    let total = data_at + layout.end;
    let Some((offset, region)) = out.alloc(total) else {
        return Ok(None);
    };
    region[..4].copy_from_slice(&(header.len() as u32).to_le_bytes());
    region[4..4 + header.len()].copy_from_slice(&header);
    let data = &mut region[data_at..total];
    let mut end = 0;
    for (at, b) in &layout.inline {
        data[end..*at].fill(0);
        data[*at..*at + b.len()].copy_from_slice(b.as_slice());
        end = at + b.len();
    }
    data[end..].fill(0);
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
                let (o, n) = (data_at + *o as usize, *n as usize);
                if o + n > region.len() {
                    return Err(Error::Protocol("buffer outside its region".into()));
                }
                Ok(region.slice_with_length(o, n))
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
    if 4 + hlen > region.len() {
        return Err(Error::Protocol("body header outside its region".into()));
    }
    let header: Header =
        serde_json::from_slice(&region.as_slice()[4..4 + hlen]).map_err(Error::protocol)?;
    let data_at = (4 + hlen).div_ceil(ALIGN) * ALIGN;
    let schema = Arc::new(schema_from_hex(&header.schema)?);
    if schema.fields().len() != header.columns.len() {
        return Err(Error::Protocol(
            "body columns do not match its schema".into(),
        ));
    }
    let columns = header
        .columns
        .into_iter()
        .zip(schema.fields())
        .map(|(n, f)| build(n, f.data_type(), &region, data_at, resolve).map(make_array))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(header.rows)),
    )
    .map_err(Error::protocol)
}

/// For receivers of bodies that hold no `Ref`s.
#[cfg(test)]
pub(crate) fn no_refs(r: &Ref) -> Result<Buffer> {
    Err(Error::Protocol(format!(
        "body names shared buffer {} but this connection maps none",
        r.file
    )))
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::{
        Array, ArrayRef, BooleanArray, DictionaryArray, FixedSizeBinaryArray, Float64Array,
        Int64Array, NullArray, StringArray, StructArray, types::Int32Type,
    };
    use arrow_schema::{Field, Fields};
    use tokio::sync::mpsc;

    use super::*;
    use crate::transport::arena::{Arena, Mapped};

    fn round_trip(
        batch: &RecordBatch,
        can_ref: &dyn Fn(&Buffer) -> Option<Ref>,
    ) -> (RecordBatch, u64) {
        let dir = tempfile::tempdir().unwrap();
        let a = Arena::create(dir.path()).unwrap();
        let h = encode(batch, &a, can_ref).unwrap().unwrap();
        let (rel, _rx) = mpsc::unbounded_channel();
        let region = Mapped::default()
            .view(
                dir.path(),
                &h.arena,
                h.offset as usize,
                h.len as usize,
                &rel,
            )
            .unwrap();
        let back = decode(region, &|r| {
            assert_eq!(r.file, "elsewhere");
            Ok(Buffer::from_vec(vec![7u8; r.len as usize]))
        })
        .unwrap();
        (back, h.len)
    }

    fn sample() -> RecordBatch {
        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.values().append_value("a");
        lists.append(true);
        lists.append(false);
        lists.values().append_value("bc");
        lists.values().append_null();
        lists.append(true);
        let lists = lists.finish();
        let strukt = StructArray::new(
            Fields::from(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Utf8, true),
            ]),
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("p"), Some("q"), None])),
            ],
            None,
        );
        let dict: DictionaryArray<Int32Type> = vec!["u", "v", "u"].into_iter().collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("_id", Arc::new(StringArray::from(vec!["a", "b", "c"]))),
            ("f", Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5]))),
            (
                "b",
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            ),
            ("l", Arc::new(lists)),
            ("s", Arc::new(strukt)),
            ("n", Arc::new(NullArray::new(3))),
            (
                "k",
                Arc::new(
                    FixedSizeBinaryArray::try_from_iter([[1u8; 32], [2u8; 32], [3u8; 32]].iter())
                        .unwrap(),
                ),
            ),
            ("d", Arc::new(dict)),
        ];
        let mut meta = std::collections::HashMap::new();
        meta.insert("fg.blob".to_string(), "1".to_string());
        let fields: Vec<Field> = columns
            .iter()
            .map(|(n, a)| {
                let f = Field::new(*n, a.data_type().clone(), a.null_count() > 0 || *n == "n");
                if *n == "_id" {
                    f.with_metadata(meta.clone())
                } else {
                    f
                }
            })
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns.into_iter().map(|(_, a)| a).collect(),
        )
        .unwrap()
    }

    #[test]
    fn every_layout_round_trips_with_its_metadata() {
        let b = sample();
        let (back, _) = round_trip(&b, &|_| None);
        assert_eq!(back, b);
        assert_eq!(back.schema().field(0).metadata()["fg.blob"], "1");
    }

    #[test]
    fn sliced_batches_keep_their_offsets() {
        let b = sample().slice(1, 2);
        assert_eq!(round_trip(&b, &|_| None).0, b);
    }

    #[test]
    fn named_buffers_are_resolved_not_copied() {
        let x = Int64Array::from_iter_values(0..1000);
        let b = RecordBatch::try_from_iter([("x", Arc::new(x) as ArrayRef)]).unwrap();
        let big = |buf: &Buffer| {
            (buf.len() == 8000).then(|| Ref {
                lend: 0,
                file: "elsewhere".into(),
                offset: 0,
                len: 8000,
            })
        };
        let (back, len) = round_trip(&b, &big);
        assert!(len < 1024, "only the header is in the region: {len}");
        let v = back
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            v.values()[0],
            i64::from_le_bytes([7; 8]),
            "read from the resolver"
        );
    }
}
