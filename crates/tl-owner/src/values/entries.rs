//! How computed rows become the entries of one segment.
use super::{
    inline,
    pending::Level0,
    segment::{Inline, Row},
};
use arrow_array::RecordBatch;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use std::sync::Arc;
use tl_pack::ValueEntry;

/// Results above this size are not indexed; recomputing them is cheaper
/// than moving them through the index.
pub(super) const MAX_RESULT: usize = 1 << 20;
/// Inline keys longer than this would bloat the catalog record.
const INLINE_KEY: usize = 64;

/// One segment of new entries. A result too large to keep leaves a note.
pub(super) fn level(op: &str, entries: &[ValueEntry]) -> Option<Level0> {
    let mut rows: Vec<Row> = Vec::new();
    let mut inline: Vec<Inline> = Vec::new();
    let mut schema = None;
    for e in entries {
        let same = schema.as_ref().is_none_or(|(s, _)| s == e.output.schema_ref());
        if same
            && e.key_bytes.len() <= INLINE_KEY
            && let Some(value) = inline::encode(&e.output)
        {
            if schema.is_none() {
                let bytes = inline::schema_bytes(e.output.schema_ref()).unwrap_or_default();
                schema = Some((e.output.schema(), bytes));
            }
            inline.push((e.arg_digest.clone(), e.key_bytes.clone(), value));
        } else {
            let kept = encode_batch(&e.output).filter(|ipc| ipc.len() <= MAX_RESULT);
            if let Some(ipc) = kept.or_else(|| encode_batch(&unknown())) {
                rows.push((e.arg_digest.clone(), e.key_bytes.clone(), ipc));
            }
        }
    }
    if rows.is_empty() && inline.is_empty() {
        return None;
    }
    for list in [&mut rows, &mut inline] {
        list.sort_by(|a, b| a.0.cmp(&b.0));
        list.dedup_by(|a, b| a.0 == b.0);
    }
    let schema = schema.map(|(_, bytes)| bytes).unwrap_or_default();
    Some(Level0 { op: op.into(), rows, inline, schema })
}

/// An entry whose answer is not known any more.
pub(super) fn unknown() -> RecordBatch {
    RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()))
}

fn encode_batch(batch: &RecordBatch) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, batch.schema_ref()).ok()?;
    writer.write(batch).ok()?;
    writer.finish().ok()?;
    drop(writer);
    Some(buf)
}
pub(super) fn decode_batch(bytes: &[u8]) -> Option<RecordBatch> {
    let mut reader = StreamReader::try_new(bytes, None).ok()?;
    let batch = reader.next()?.ok()?;
    reader.next().is_none().then_some(batch)
}
