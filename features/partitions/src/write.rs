//! The writes one commit of a table consists of, and how they become Lance versions. Node
//! runtimes apply them directly in test mode; on a cluster they travel in commit logs and
//! the coordinator applies them.

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use fg_core::{Error, Result};
use fg_tables::Tables;

#[derive(Debug)]
pub enum Write {
    /// Rows with system columns, replacing rows with the same `_id`.
    Upsert(RecordBatch),
    /// Rows known to be new (cache entries, system records).
    Append(RecordBatch),
    /// Rows replacing rows with the same `_id` only where `__fg_hash` differs (views).
    Sync(RecordBatch),
    /// Computed cells of existing rows: `_id` plus column(s).
    Cells(RecordBatch),
    /// Rows to delete (a Lance predicate).
    Delete(String),
}

impl Write {
    pub fn bytes(&self) -> usize {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => {
                b.get_array_memory_size()
            }
            Write::Delete(p) => p.len(),
        }
    }

    pub fn rows(&self) -> u64 {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => {
                b.num_rows() as u64
            }
            Write::Delete(_) => 0,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Write::Upsert(_) => "upsert",
            Write::Append(_) => "append",
            Write::Sync(_) => "sync",
            Write::Cells(_) => "cells",
            Write::Delete(_) => "delete",
        }
    }

    pub fn batch(&self) -> Option<&RecordBatch> {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => Some(b),
            Write::Delete(_) => None,
        }
    }

    /// Rebuild a write from its kind and contents (a log entry).
    pub fn from_parts(
        kind: &str,
        batch: Option<RecordBatch>,
        predicate: Option<String>,
    ) -> Result<Write> {
        let need = |b: Option<RecordBatch>| {
            b.ok_or_else(|| Error::Protocol(format!("a {kind} write needs rows")))
        };
        Ok(match kind {
            "upsert" => Write::Upsert(need(batch)?),
            "append" => Write::Append(need(batch)?),
            "sync" => Write::Sync(need(batch)?),
            "cells" => Write::Cells(need(batch)?),
            "delete" => Write::Delete(
                predicate.ok_or_else(|| Error::Protocol("a delete needs a predicate".into()))?,
            ),
            other => return Err(Error::Protocol(format!("unknown write kind {other:?}"))),
        })
    }
}

/// What applying a table's writes produced.
pub struct Applied {
    /// The Lance version of the last write, `None` when nothing changed.
    pub version: Option<u64>,
    pub rows: u64,
    /// `Some`: only these computed columns' cells were written (input identities of the
    /// table's other columns do not change).
    pub columns: Option<Vec<String>>,
}

/// Coalesce consecutive writes of one kind and schema into one Lance write each, in order.
pub async fn apply(tables: &Tables, table: &str, writes: Vec<Write>) -> Result<Applied> {
    let rows: u64 = writes.iter().map(Write::rows).sum();
    let mut columns: Option<Vec<String>> = Some(Vec::new());
    for w in &writes {
        match (w, columns.as_mut()) {
            (Write::Cells(b), Some(cs)) => {
                for f in b.schema().fields() {
                    let n = f.name();
                    if !n.starts_with('_') && !cs.contains(n) {
                        cs.push(n.clone());
                    }
                }
            }
            _ => columns = None,
        }
    }
    let mut groups: Vec<Write> = Vec::new();
    for w in writes {
        match (groups.last_mut(), w) {
            (Some(Write::Upsert(a)), Write::Upsert(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (Some(Write::Append(a)), Write::Append(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (Some(Write::Sync(a)), Write::Sync(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (Some(Write::Cells(a)), Write::Cells(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (_, w) => groups.push(w),
        }
    }
    let mut version = None;
    for g in groups {
        let v = match g {
            Write::Upsert(b) => tables.upsert_rows(table, vec![b]).await?,
            Write::Append(b) => tables.append_rows(table, vec![b]).await?,
            Write::Sync(b) => tables.sync_rows(table, vec![b]).await?,
            Write::Cells(b) => {
                tables
                    .write_cells(table, vec![fg_tables::CellWrite { batch: b }])
                    .await?
            }
            Write::Delete(p) => tables.delete(table, &p).await?,
        };
        if v.is_some() {
            version = v;
        }
    }
    Ok(Applied {
        version,
        rows,
        columns,
    })
}
