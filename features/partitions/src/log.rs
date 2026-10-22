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
//! The footer indexes every entry (job, lease generation, table, partitions, byte range),
//! so a reader fetches only the entries it wants with ranged reads.

use std::io::Cursor;

use arrow::array::RecordBatch;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use fg_core::{Error, Result};
use fg_store::Store;
use serde::{Deserialize, Serialize};

use fg_core::PartitionRange;

use crate::Write;

/// Logs live at `store/logs/<node>/<seq>.fglog`.
pub const LOG_DIR: &str = "logs";
const MAGIC: &[u8; 8] = b"FGLOG001";
const TRAILER: u64 = 16;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogEntry {
    pub job: String,
    /// The lease generation the writer held; the coordinator refuses stale ones.
    pub generation: u64,
    pub table: String,
    pub kind: String,
    /// The partitions the rows belong to (`None`: the job is not partitioned).
    pub partitions: Option<PartitionRange>,
    pub rows: u64,
    pub offset: u64,
    pub len: u64,
    pub predicate: Option<String>,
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
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut w = StreamWriter::try_new(Vec::new(), &batch.schema()).map_err(Error::storage)?;
    w.write(batch).map_err(Error::storage)?;
    w.into_inner().map_err(Error::storage)
}

fn decode(bytes: Vec<u8>) -> Result<RecordBatch> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(Error::storage)?;
    let schema = reader.schema();
    let batches: Vec<RecordBatch> = reader
        .collect::<std::result::Result<_, _>>()
        .map_err(Error::storage)?;
    arrow::compute::concat_batches(&schema, &batches).map_err(Error::storage)
}

/// Write one log at `path` (relative to the store root) with one PUT. `entries` give each
/// write's job, generation, table and partitions; offsets are filled in here.
pub async fn write_log(
    store: &Store,
    path: &str,
    mut footer: LogFooter,
    writes: Vec<(LogEntry, Write)>,
) -> Result<LogFooter> {
    let mut body = Vec::new();
    footer.entries.clear();
    for (mut e, w) in writes {
        e.kind = w.kind().to_string();
        e.rows = w.rows();
        e.offset = body.len() as u64;
        match &w {
            Write::Delete(p) => e.predicate = Some(p.clone()),
            _ => body.extend(encode(w.batch().expect("rows"))?),
        }
        e.len = body.len() as u64 - e.offset;
        footer.entries.push(e);
    }
    let meta = serde_json::to_vec(&footer).map_err(Error::protocol)?;
    body.extend(&meta);
    body.extend((meta.len() as u64).to_le_bytes());
    body.extend(MAGIC);
    store.put_object(path, body).await?;
    Ok(footer)
}

/// Read a log's footer: two ranged reads (trailer, then footer).
pub async fn read_footer(store: &Store, path: &str) -> Result<(LogFooter, u64)> {
    let size = store.object_size(path).await?;
    if size < TRAILER {
        return Err(Error::Storage(format!("{path} is not a commit log")));
    }
    let trailer = store.get_range(path, size - TRAILER..size).await?;
    if &trailer[8..] != MAGIC {
        return Err(Error::Storage(format!("{path} is not a commit log")));
    }
    let len = u64::from_le_bytes(trailer[..8].try_into().unwrap());
    let start = size - TRAILER - len;
    let meta = store.get_range(path, start..size - TRAILER).await?;
    let footer: LogFooter = serde_json::from_slice(&meta).map_err(Error::protocol)?;
    Ok((footer, start))
}

/// The writes of the entries `keep(index, entry)` selects, each fetched with its own
/// ranged read.
pub async fn read_entries(
    store: &Store,
    path: &str,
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
        let batch = if e.len > 0 {
            Some(decode(
                store.get_range(path, e.offset..e.offset + e.len).await?,
            )?)
        } else {
            None
        };
        out.push((
            e.clone(),
            Write::from_parts(&e.kind, batch, e.predicate.clone())?,
        ));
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
            table: table.into(),
            kind: String::new(),
            partitions: Some(PartitionRange {
                count: 4,
                lo,
                hi: lo + 1,
            }),
            rows: 0,
            offset: 0,
            len: 0,
            predicate: None,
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
        let got = read_entries(&store, "logs/n1/7.fglog", &f, |_, e| {
            e.partitions.is_some_and(|p| p.lo == 2)
        })
        .await
        .unwrap();
        assert_eq!(got.len(), 1);
        assert!(matches!(&got[0].1, Write::Append(b) if b.num_rows() == 1));
        let all = read_entries(&store, "logs/n1/7.fglog", &f, |_, _| true)
            .await
            .unwrap();
        assert!(matches!(&all[1].1, Write::Delete(p) if p == "_id = 'z'"));
        assert_eq!(all[0].0.rows, 2);
    }
}
