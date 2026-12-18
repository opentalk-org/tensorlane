//! One Arrow stream per batch. A decoded array owns its mapped frame credit.
use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, root_as_message, writer::StreamWriter};
use arrow_schema::Schema;
use bytes::Bytes;
use memmap2::Mmap;
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use std::fs::File;
use std::io::{self, Write};
use std::sync::Arc;
use tl_core::{Result, runtime};
use tl_exec::Invocation;
use tl_net::Sealed;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const FRAME: usize = 256 << 20;
const EOS: &[u8] = &[255, 255, 255, 255, 0, 0, 0, 0];

pub(super) fn project(mut input: Invocation<'_>, cursors: &tl_exec::Cursors) -> Result<RecordBatch> {
    let memberships = input.take_memberships();
    let scoped = matches!(
        input.shape(),
        tl_graph::ComputeShape::Reduce
            | tl_graph::ComputeShape::ManyToMany
            | tl_graph::ComputeShape::Expand1ToN
    ) || input.outputs().len() > 1;
    let rows = input.batches().values().map(RecordBatch::num_rows).max().unwrap_or_default();
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let mut lengths = tl_core::Map::new();
    for (slot, batch) in input.into_batches() {
        let n = batch.num_rows();
        let (schema, values, _) = batch.into_parts();
        if n == rows {
            fields.extend(schema.fields.iter().cloned());
            columns.extend(values);
        } else if values.is_empty() {
            lengths.insert(slot, n);
        } else {
            // The wire carries one rectangular batch. The singleton occupies
            // only its first cell. Padding must never duplicate its payload.
            for (field, array) in schema.fields.iter().zip(values) {
                let padding = arrow_array::new_null_array(array.data_type(), rows - n);
                let values =
                    arrow_select::concat::concat(&[array.as_ref(), padding.as_ref()]).map_err(runtime)?;
                fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                columns.push(values);
            }
        }
    }
    for (domain, mut ordinals) in memberships {
        // Padding shares the rectangular IPC page, never the logical order.
        ordinals.resize(rows, u32::MAX);
        fields.push(Arc::new(arrow_schema::Field::new(domain, arrow_schema::DataType::UInt32, false)));
        columns.push(Arc::new(arrow_array::UInt32Array::from(ordinals)));
    }
    // Never propagate incoming batch metadata such as tl.state or tl.latest.
    let mut schema = Schema::new(fields);
    if scoped {
        schema.metadata.insert("tl.scoped".into(), "1".into());
    }
    if cursors.slots().len() > 0 {
        let slots = cursors.slots().collect::<Vec<_>>();
        schema.metadata.insert("tl.more".into(), serde_json::to_string(&slots).map_err(runtime)?);
        lengths.extend(slots.into_iter().map(|slot| (slot.clone(), 0)));
    }
    if !lengths.is_empty() {
        schema.metadata.insert("tl.lengths".into(), serde_json::to_string(&lengths).map_err(runtime)?);
    }
    RecordBatch::try_new_with_options(
        Arc::new(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(runtime)
}

pub(super) struct Limited<W> {
    pub out: W,
    pub remaining: usize,
}

impl<W: Write> Write for Limited<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.remaining {
            return Err(io::Error::other("worker frame exceeds byte limit"));
        }
        let count = self.out.write(data)?;
        self.remaining -= count;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

pub(super) fn encode(batch: &RecordBatch, limit: usize) -> Result<Sealed> {
    let fd = memfd_create("tl-input", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).map_err(runtime)?;
    let file = File::from(fd);
    let writer = Limited { out: &file, remaining: limit.min(FRAME) };
    let mut ipc = StreamWriter::try_new(writer, batch.schema_ref()).map_err(runtime)?;
    ipc.write(batch).map_err(runtime)?;
    ipc.finish().map_err(runtime)?;
    let seals = SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL;
    fcntl_add_seals(&file, seals).map_err(runtime)?;
    Sealed::new(file)
}

struct Mapped {
    data: Mmap,
    _credit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Mapped {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

// Check both length prefixes before the incremental decoder can reserve
// buffers from untrusted sizes. The worker emits no compressed data.
fn check(mut data: &[u8]) -> Result<()> {
    for schema in [true, false] {
        let malformed = || runtime("malformed Arrow worker frame");
        let length = data.strip_prefix(&EOS[..4]).and_then(|b| b.get(..4)).ok_or_else(malformed)?;
        let len = u32::from_le_bytes(length.try_into().unwrap()) as usize;
        let (header, remaining) = data[8..].split_at_checked(len).ok_or_else(malformed)?;
        let message = root_as_message(header).map_err(runtime)?;
        if schema {
            if message.header_as_schema().is_none() || message.bodyLength() != 0 {
                return Err(malformed());
            }
        } else {
            let record = message.header_as_record_batch().ok_or_else(malformed)?;
            if record.compression().is_some() || !(0..=1024).contains(&record.length()) {
                return Err(malformed());
            }
        }
        data = remaining.get(message.bodyLength() as usize..).ok_or_else(malformed)?;
    }
    if data != EOS {
        return Err(runtime("expected a single complete Arrow worker batch"));
    }
    Ok(())
}

pub(super) async fn decode(file: Sealed, credit: &Arc<Semaphore>, limit: usize) -> Result<RecordBatch> {
    let len = file.size();
    if len == 0 || len > FRAME.min(limit) as u64 {
        return Err(runtime("invalid worker frame size"));
    }
    let permit = credit.clone().acquire_many_owned(len as u32).await.map_err(runtime)?;
    let data = Mmap::map_if_safe(file.file()).map_err(runtime)?;
    check(&data)?;
    let mut bytes = Buffer::from(Bytes::from_owner(Mapped { data, _credit: permit }));
    let mut decoder = StreamDecoder::new().with_require_alignment(true);
    let batch = decoder.decode(&mut bytes).map_err(runtime)?.ok_or_else(|| runtime("empty Arrow stream"))?;
    if bytes.as_slice() != EOS || decoder.decode(&mut bytes).map_err(runtime)?.is_some() {
        return Err(runtime("expected one Arrow worker batch"));
    }
    decoder.finish().map_err(runtime)?;
    Ok(batch)
}
