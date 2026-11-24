//! Per-machine commit logs (design §7): a node runtime writes one log per commit interval
//! for every table and partition it committed to, in one PUT. A log is self-describing:
//!
//! ```text
//! ┌──────────────┬──────────────┬─────┬──────────────────┬──────────────┬──────────┐
//! │ entry 0      │ entry 1      │ ... │ footer (JSON)    │ footer bytes │ FGLOG001 │
//! │ Arrow IPC    │ Arrow IPC    │     │ project, node,   │ u64 LE       │ magic    │
//! │ stream       │ stream       │     │ seq, entries     │              │          │
//! └──────────────┴──────────────┴─────┴──────────────────┴──────────────┴──────────┘
//! ```
//!
//! The footer indexes every entry (job, lease generations, table, partitions, byte range),
//! so the coordinator reads a log in one GET and decodes only the entries it applies.

use crate::Store;
use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::writer::StreamWriter;
use fg_core::{Error, Result};
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use fg_core::PartitionRange;

use crate::partitions::Write;

/// Logs live at `store/logs/<node>/<seq>.fglog`.
pub const LOG_DIR: &str = "logs";
const MAGIC: &[u8; 8] = b"FGLOG001";
const TRAILER: u64 = 16;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LogEntry {
    pub job: String,
    /// The lease generation the writer held; the coordinator refuses stale ones.
    pub generation: u64,
    /// The job's other lease generations whose cells this entry holds too (a node's lease
    /// ending in the log of its next one); the entry is applied only if all are fresh.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merged: Vec<u64>,
    pub table: String,
    pub kind: String,
    /// The partitions the rows belong to (`None`: the job is not partitioned).
    pub partitions: Option<PartitionRange>,
    pub rows: u64,
    pub offset: u64,
    pub len: u64,
    pub predicate: Option<String>,
    /// `Some`: the entry writes only these computed columns' cells; `None`: rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
    /// The code key of each part of `table` the job's listed nodes compute ("" its rows),
    /// as the job planned them, and whether the job ran with `limit=`: what a catalog
    /// rebuilt from the logs needs to tell stale steps (design §3.4).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub codes: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub limited: bool,
}

impl LogEntry {
    /// Every lease generation whose writes the entry holds.
    pub fn generations(&self) -> impl Iterator<Item = u64> + '_ {
        std::iter::once(self.generation).chain(self.merged.iter().copied())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogFooter {
    pub format: u32,
    pub project: String,
    pub node: String,
    pub seq: u64,
    /// Microseconds since the epoch.
    pub written: i64,
    pub entries: Vec<LogEntry>,
    /// Set when the coordinator has built the log into Lance: each entry's result. The
    /// entry bodies are gone then; the footer stays for the catalog rebuild.
    pub built: Option<Vec<Built>>,
}

/// What building one entry gave.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Built {
    /// Applied: the version it made (`None`: it changed nothing).
    Applied(Option<u64>),
    /// Refused for good (a stale lease): never applied.
    Refused(String),
    /// A prepared write refused because a commit since it was prepared touched the same
    /// files: never applied; the node runtime prepares it again on the latest version.
    Stale(String),
}

fn encode_into(body: &mut Vec<u8>, batch: &RecordBatch) -> Result<()> {
    let mut w = StreamWriter::try_new(body, &batch.schema()).map_err(Error::storage)?;
    w.write(batch).map_err(Error::storage)?;
    w.finish().map_err(Error::storage)
}

/// The batch in an entry's bytes; its arrays point into `bytes` (no copy).
fn decode(bytes: bytes::Bytes) -> Result<RecordBatch> {
    let mut buf = Buffer::from(bytes);
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    while !buf.is_empty() {
        if let Some(b) = decoder.decode(&mut buf).map_err(Error::storage)? {
            batches.push(b);
        }
    }
    decoder.finish().map_err(Error::storage)?;
    match batches.len() {
        1 => Ok(batches.pop().unwrap()),
        _ => {
            let schema = decoder
                .schema()
                .ok_or_else(|| Error::Storage("a log entry without a schema".into()))?;
            arrow::compute::concat_batches(&schema, &batches).map_err(Error::storage)
        }
    }
}

/// Write one log at `path` (relative to the store root) with one PUT. `entries` give each
/// write's job, generation, table and partitions; offsets are filled in here.
pub async fn write_log(
    store: &Store,
    path: &str,
    footer: LogFooter,
    writes: Vec<(LogEntry, Write)>,
) -> Result<LogFooter> {
    let (footer, body) = encode_log(footer, writes)?;
    store.put_object(path, body).await?;
    Ok(footer)
}

/// A log's bytes as `write_log` stores them, and its footer.
pub fn encode_log(
    mut footer: LogFooter,
    writes: Vec<(LogEntry, Write)>,
) -> Result<(LogFooter, Vec<u8>)> {
    let mut body = Vec::new();
    footer.entries.clear();
    for (mut e, w) in writes {
        e.kind = w.kind().to_string();
        e.rows = w.rows();
        e.columns = w.cell_columns();
        e.offset = body.len() as u64;
        match &w {
            Write::Delete(p) => e.predicate = Some(p.clone()),
            Write::Refs { runs, target } => {
                e.predicate = Some(serde_json::to_string(target).map_err(Error::protocol)?);
                encode_into(&mut body, runs)?;
            }
            Write::Prepared(p) => body.extend(p.encode()),
            _ => encode_into(&mut body, w.batch().expect("rows"))?,
        }
        e.len = body.len() as u64 - e.offset;
        // The next entry's Arrow buffers stay 8-byte aligned.
        body.resize(body.len().next_multiple_of(8), 0);
        footer.entries.push(e);
    }
    let meta = serde_json::to_vec(&footer).map_err(Error::protocol)?;
    body.extend(&meta);
    body.extend((meta.len() as u64).to_le_bytes());
    body.extend(MAGIC);
    Ok((footer, body))
}

/// Replace a built log with its footer and the entries' results, dropping their bodies:
/// the rows are in Lance, and a node retrying the log gets the same results back.
pub async fn seal_log(
    store: &Store,
    path: &str,
    mut footer: LogFooter,
    built: Vec<Built>,
) -> Result<()> {
    for e in &mut footer.entries {
        e.offset = 0;
        e.len = 0;
    }
    footer.built = Some(built);
    let mut body = serde_json::to_vec(&footer).map_err(Error::protocol)?;
    body.extend((body.len() as u64).to_le_bytes());
    body.extend(MAGIC);
    store.put_object(path, body).await
}

/// Read a log's footer: two ranged reads (trailer, then footer).
pub async fn read_footer(store: &Store, path: &str) -> Result<(LogFooter, u64)> {
    let size = store.object_size(path).await?;
    if size < TRAILER {
        return Err(Error::Storage(format!("{path} is not a commit log")));
    }
    let trailer = store.get_range(path, size - TRAILER..size).await?;
    let start = footer_start(path, &trailer, size)?;
    let meta = store.get_range(path, start..size - TRAILER).await?;
    Ok((parse_footer(&meta)?, start))
}

/// Read a whole log in one GET: its footer, and the bytes `read_entries` decodes.
pub async fn read_log(store: &Store, path: &str) -> Result<(LogFooter, bytes::Bytes)> {
    parse_log(path, store.get_object(path).await?)
}

/// A log's footer and bytes, from the bytes `encode_log` made.
pub fn parse_log(path: &str, log: bytes::Bytes) -> Result<(LogFooter, bytes::Bytes)> {
    let size = log.len() as u64;
    if size < TRAILER {
        return Err(Error::Storage(format!("{path} is not a commit log")));
    }
    let start = footer_start(path, &log[(size - TRAILER) as usize..], size)?;
    let footer = parse_footer(&log[start as usize..(size - TRAILER) as usize])?;
    Ok((footer, log))
}

/// Where the footer of a log of `size` bytes starts, from its trailer.
fn footer_start(path: &str, trailer: &[u8], size: u64) -> Result<u64> {
    if &trailer[8..] != MAGIC {
        return Err(Error::Storage(format!("{path} is not a commit log")));
    }
    let len = u64::from_le_bytes(trailer[..8].try_into().unwrap());
    size.checked_sub(TRAILER + len)
        .ok_or_else(|| Error::Storage(format!("{path} is not a commit log")))
}

fn parse_footer(meta: &[u8]) -> Result<LogFooter> {
    serde_json::from_slice(meta).map_err(Error::protocol)
}

/// The writes of the entries `keep(index, entry)` selects, from a log `read_log` read.
pub fn read_entries(
    log: &bytes::Bytes,
    footer: &LogFooter,
    keep: impl Fn(usize, &LogEntry) -> bool,
) -> Result<Vec<(LogEntry, Write)>> {
    let mut out = Vec::new();
    for (_, e) in footer
        .entries
        .iter()
        .enumerate()
        .filter(|(i, e)| keep(*i, e))
    {
        let bytes = (e.len > 0).then(|| log.slice(e.offset as usize..(e.offset + e.len) as usize));
        let w = match (e.kind.as_str(), bytes) {
            ("prepared", Some(b)) => {
                Write::Prepared(Box::new(crate::tables::Prepared::decode(&b)?))
            }
            (kind, b) => Write::from_parts(kind, b.map(decode).transpose()?, e.predicate.clone())?,
        };
        out.push((e.clone(), w));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn rows(ids: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("x", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(ids.to_vec())),
                Arc::new(Int64Array::from_iter_values(0..ids.len() as i64)),
            ],
        )
        .unwrap()
    }

    fn entry(table: &str, lo: u32) -> LogEntry {
        LogEntry {
            job: "job-1".into(),
            generation: 3,
            merged: vec![],
            table: table.into(),
            kind: String::new(),
            partitions: Some(PartitionRange {
                count: 4,
                lo,
                hi: lo + 1,
            }),
            ..LogEntry::default()
        }
    }

    #[tokio::test]
    async fn a_log_reads_back_entry_by_entry() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path().join("s").to_str().unwrap(),
            &dir.path().join("c"),
        )
        .await
        .unwrap();
        let footer = LogFooter {
            format: 1,
            project: "p".into(),
            node: "n1".into(),
            seq: 7,
            written: 0,
            entries: vec![],
            built: None,
        };
        let writes = vec![
            (entry("a", 0), Write::Upsert(rows(&["x", "y"]))),
            (entry("b", 1), Write::Delete("_id = 'z'".into())),
            (entry("a", 2), Write::Append(rows(&["w"]))),
        ];
        write_log(&store, "logs/n1/7.fglog", footer, writes)
            .await
            .unwrap();
        let (f, _) = read_footer(&store, "logs/n1/7.fglog").await.unwrap();
        assert_eq!((f.node.as_str(), f.seq, f.entries.len()), ("n1", 7, 3));
        let (f, log) = read_log(&store, "logs/n1/7.fglog").await.unwrap();
        assert_eq!((f.node.as_str(), f.seq, f.entries.len()), ("n1", 7, 3));
        let got = read_entries(&log, &f, |_, e| e.partitions.is_some_and(|p| p.lo == 2)).unwrap();
        assert_eq!(got.len(), 1);
        assert!(matches!(&got[0].1, Write::Append(b) if b.num_rows() == 1));
        let all = read_entries(&log, &f, |_, _| true).unwrap();
        assert!(matches!(&all[1].1, Write::Delete(p) if p == "_id = 'z'"));
        assert_eq!(all[0].0.rows, 2);

        let built = vec![
            Built::Applied(Some(4)),
            Built::Refused("fenced".to_string()),
            Built::Stale("conflict".to_string()),
        ];
        seal_log(&store, "logs/n1/7.fglog", f, built.clone())
            .await
            .unwrap();
        let (sealed, start) = read_footer(&store, "logs/n1/7.fglog").await.unwrap();
        assert_eq!(start, 0, "only the footer is left");
        assert_eq!(sealed.built, Some(built));
        assert_eq!(sealed.entries.len(), 3);
    }
}
