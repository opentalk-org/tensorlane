//! The writes one commit of a table consists of, and how they become Lance versions. Node
//! runtimes apply them directly in test mode; on a cluster they travel in commit logs and
//! the coordinator applies them.

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use fg_core::{Error, Result};
use fg_tables::{Prepared, Tables};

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
    /// The table's whole contents (a set-based view recomputed in full).
    Replace(RecordBatch),
    /// A view kept as position references: its runs and where they point.
    Refs {
        runs: RecordBatch,
        target: fg_tables::RefTarget,
    },
    /// Rows already written as files by the node runtime; committing them is one manifest
    /// commit (`Tables::commit_prepared`).
    Prepared(Box<Prepared>),
}

/// Bytes of a batch's rows: not the spare capacity of its buffers, nor the parts of them
/// that other slices hold.
pub fn batch_bytes(b: &RecordBatch) -> usize {
    b.columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

impl Write {
    pub fn bytes(&self) -> usize {
        match self {
            Write::Upsert(b)
            | Write::Append(b)
            | Write::Sync(b)
            | Write::Cells(b)
            | Write::Replace(b)
            | Write::Refs { runs: b, .. } => batch_bytes(b),
            Write::Delete(p) => p.len(),
            Write::Prepared(_) => 0,
        }
    }

    pub fn rows(&self) -> u64 {
        match self {
            Write::Upsert(b)
            | Write::Append(b)
            | Write::Sync(b)
            | Write::Cells(b)
            | Write::Replace(b) => b.num_rows() as u64,
            Write::Delete(_) | Write::Refs { .. } => 0,
            Write::Prepared(p) => p.rows(),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Write::Upsert(_) => "upsert",
            Write::Append(_) => "append",
            Write::Sync(_) => "sync",
            Write::Cells(_) => "cells",
            Write::Delete(_) => "delete",
            Write::Replace(_) => "replace",
            Write::Refs { .. } => "refs",
            Write::Prepared(_) => "prepared",
        }
    }

    pub fn batch(&self) -> Option<&RecordBatch> {
        match self {
            Write::Upsert(b)
            | Write::Append(b)
            | Write::Sync(b)
            | Write::Cells(b)
            | Write::Replace(b)
            | Write::Refs { runs: b, .. } => Some(b),
            Write::Delete(_) | Write::Prepared(_) => None,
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
            "replace" => Write::Replace(need(batch)?),
            "refs" => Write::Refs {
                runs: need(batch)?,
                target: predicate
                    .as_deref()
                    .and_then(|t| serde_json::from_str(t).ok())
                    .ok_or_else(|| Error::Protocol("a refs write needs its target".into()))?,
            },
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

/// How the rows of `Upsert` writes relate to the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rows {
    /// They may already be there (a retry, a moved lease): merge by `_id`.
    MayExist,
    /// None of them can be there (a table new to the job, no work done twice): append.
    New,
}

/// Coalesce consecutive writes of one kind and schema into one Lance write each, in order.
/// Cells of rows written earlier in the same writes join those rows before anything is
/// written, so they cost no lookup.
pub async fn apply(
    tables: &Tables,
    table: &str,
    writes: Vec<Write>,
    rows_are: Rows,
) -> Result<Applied> {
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
            (Write::Prepared(p), Some(cs)) if p.cells().is_some() => {
                for n in p.cells().unwrap() {
                    if !cs.contains(n) {
                        cs.push(n.clone());
                    }
                }
            }
            _ => columns = None,
        }
    }
    let groups = group(writes)?;
    let mut version = None;
    for g in groups {
        let v = match g {
            Write::Prepared(p) => {
                let v = tables.commit_prepared(table, *p).await?;
                Box::pin(tables.maintain_id_index(table)).await?;
                Some(v)
            }
            // Another commit to the table since this one read it: nothing was written, so
            // it commits again on the latest version (every write here is idempotent).
            g => loop {
                match commit(tables, table, &g, rows_are).await {
                    Err(e) if fg_tables::is_stale(&e) => continue,
                    r => break r?,
                }
            },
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

/// Commit one write that is not prepared.
async fn commit(tables: &Tables, table: &str, w: &Write, rows_are: Rows) -> Result<Option<u64>> {
    match w {
        Write::Upsert(b) if rows_are == Rows::New => append(tables, table, b.clone()).await,
        Write::Upsert(b) => tables.upsert_rows(table, vec![b.clone()]).await,
        Write::Append(b) => append(tables, table, b.clone()).await,
        Write::Sync(b) => tables.sync_rows(table, vec![b.clone()]).await,
        Write::Cells(b) => {
            tables
                .write_cells(table, vec![fg_tables::CellWrite { batch: b.clone() }])
                .await
        }
        Write::Delete(p) => tables.delete(table, p).await,
        Write::Replace(b) => tables.replace_rows(table, vec![b.clone()]).await,
        Write::Refs { runs, target } => {
            Ok(Some(tables.write_refs(table, runs.clone(), target).await?))
        }
        Write::Prepared(_) => unreachable!("prepared writes commit once"),
    }
}

/// Consecutive writes of one kind and schema joined, and cells of rows an earlier write
/// carries folded into those rows, in order.
fn group(writes: Vec<Write>) -> Result<Vec<Write>> {
    let mut groups: Vec<Write> = Vec::new();
    for w in writes {
        let w = match w {
            Write::Cells(c) => match fold_cells(&mut groups, c)? {
                Some(rest) => Write::Cells(rest),
                None => continue,
            },
            w => w,
        };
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
            (_, Write::Cells(b)) => {
                // Cells of other columns commute: chunks computing several columns of a
                // table (cells of `y`, of `z`, of `y` again) give one write per column.
                let same = groups
                    .iter_mut()
                    .rev()
                    .take_while(|g| matches!(g, Write::Cells(_)))
                    .find_map(|g| match g {
                        Write::Cells(a) if a.schema() == b.schema() => Some(a),
                        _ => None,
                    });
                match same {
                    Some(a) => {
                        *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
                    }
                    None => groups.push(Write::Cells(b)),
                }
            }
            (_, w) => groups.push(w),
        }
    }
    Ok(groups)
}

/// Append rows in two phases, as a node runtime does on a cluster (`prepare`), unless the
/// table is new or the rows add columns.
async fn append(tables: &Tables, table: &str, rows: RecordBatch) -> Result<Option<u64>> {
    match tables
        .prepare_append(table, std::slice::from_ref(&rows))
        .await?
    {
        Some(p) => {
            let v = tables.commit_prepared(table, p).await?;
            Box::pin(tables.maintain_id_index(table)).await?;
            Ok(Some(v))
        }
        None => tables.append_rows(table, vec![rows]).await,
    }
}

/// The writes of one table as a node runtime logs them: consecutive writes joined and cells
/// of rows an earlier write carries folded into them (as `apply` does), then appends and
/// cells written as files (`Write::Prepared`), so the log carries no rows for them. Each
/// prepared write comes with the write it was prepared from, to prepare it again on a newer
/// version if the coordinator finds it stale.
pub async fn prepare(
    tables: &Tables,
    table: &str,
    writes: Vec<Write>,
) -> Result<Vec<(Write, Option<Write>)>> {
    let mut out = Vec::new();
    for w in group(writes)? {
        let prepared = match &w {
            Write::Append(b) => {
                tables
                    .prepare_append(table, std::slice::from_ref(b))
                    .await?
            }
            Write::Cells(b) => tables.prepare_cells(table, b).await?,
            _ => None,
        };
        out.push(match prepared {
            Some(p) => (Write::Prepared(Box::new(p)), Some(w)),
            None => (w, None),
        });
    }
    Ok(out)
}

/// Put the cells of rows that earlier writes in `groups` carry into those rows; the cells
/// of other rows come back (`None`: none left). Cells addressed by row address refer to
/// stored rows and stay as they are.
fn fold_cells(groups: &mut [Write], cells: RecordBatch) -> Result<Option<RecordBatch>> {
    use arrow::array::{Array, StringArray, new_null_array};
    use std::collections::HashMap;
    if cells.column_by_name(fg_tables::ROWADDR_COLUMN).is_some() {
        return Ok(Some(cells));
    }
    let ids = |b: &RecordBatch| -> Option<StringArray> {
        b.column_by_name("_id")?
            .as_any()
            .downcast_ref::<StringArray>()
            .cloned()
    };
    let Some(cell_ids) = ids(&cells) else {
        return Ok(Some(cells));
    };
    let mut left: Vec<bool> = vec![true; cells.num_rows()];
    for g in groups.iter_mut().rev() {
        let (Write::Upsert(rows) | Write::Append(rows)) = g else {
            continue;
        };
        let Some(row_ids) = ids(rows) else { continue };
        let at: HashMap<&str, usize> = (0..row_ids.len()).map(|i| (row_ids.value(i), i)).collect();
        // For each row of `rows`, the cell row that sets it.
        let mut from: Vec<Option<usize>> = vec![None; rows.num_rows()];
        let mut any = false;
        for (j, l) in left.iter_mut().enumerate() {
            if *l && let Some(&i) = at.get(cell_ids.value(j)) {
                from[i] = Some(j);
                *l = false;
                any = true;
            }
        }
        if !any {
            continue;
        }
        let mut fields: Vec<arrow::datatypes::FieldRef> =
            rows.schema().fields().iter().cloned().collect();
        let mut columns: Vec<arrow::array::ArrayRef> = rows.columns().to_vec();
        for (f, cell) in cells.schema().fields().iter().zip(cells.columns()) {
            if f.name() == "_id" {
                continue;
            }
            let base = match fields.iter().position(|x| x.name() == f.name()) {
                Some(k) if columns[k].data_type() == cell.data_type() => k,
                Some(_) => return Ok(Some(cells)),
                None => {
                    fields.push(f.clone());
                    columns.push(new_null_array(cell.data_type(), rows.num_rows()));
                    columns.len() - 1
                }
            };
            let sources: [&dyn Array; 2] = [columns[base].as_ref(), cell.as_ref()];
            let picks: Vec<(usize, usize)> = from
                .iter()
                .enumerate()
                .map(|(i, f)| f.map_or((0, i), |j| (1, j)))
                .collect();
            columns[base] = arrow::compute::interleave(&sources, &picks).map_err(Error::storage)?;
        }
        let schema = std::sync::Arc::new(arrow::datatypes::Schema::new_with_metadata(
            fields,
            rows.schema().metadata().clone(),
        ));
        *rows = RecordBatch::try_new(schema, columns).map_err(Error::storage)?;
        if !left.iter().any(|l| *l) {
            return Ok(None);
        }
    }
    let keep: arrow::array::BooleanArray = left.iter().map(|l| Some(*l)).collect();
    Ok(Some(
        arrow::compute::filter_record_batch(&cells, &keep).map_err(Error::storage)?,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn batch(cols: &[(&str, Vec<&str>)], ints: &[(&str, Vec<i64>)]) -> RecordBatch {
        let mut fields = Vec::new();
        let mut arrays: Vec<arrow::array::ArrayRef> = Vec::new();
        for (n, v) in cols {
            fields.push(Field::new(*n, DataType::Utf8, true));
            arrays.push(Arc::new(StringArray::from(v.clone())));
        }
        for (n, v) in ints {
            fields.push(Field::new(*n, DataType::Int64, true));
            arrays.push(Arc::new(Int64Array::from(v.clone())));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    #[test]
    fn cells_of_rows_written_in_the_same_commit_join_them() {
        let mut groups = vec![Write::Upsert(batch(
            &[("_id", vec!["a", "b", "c"])],
            &[("x", vec![1, 2, 3])],
        ))];
        let cells = batch(&[("_id", vec!["c", "z", "a"])], &[("y", vec![30, 99, 10])]);
        let rest = fold_cells(&mut groups, cells).unwrap().unwrap();
        assert_eq!(rest.num_rows(), 1);
        let Write::Upsert(rows) = &groups[0] else {
            panic!()
        };
        let y = rows
            .column_by_name("y")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!((y.value(0), y.is_null(1), y.value(2)), (10, true, 30));
        let only = batch(&[("_id", vec!["b"])], &[("y", vec![20])]);
        assert!(fold_cells(&mut groups, only).unwrap().is_none());
    }

    #[test]
    fn interleaved_cells_of_two_columns_give_one_write_per_column() {
        let y = |id: &str| Write::Cells(batch(&[("_id", vec![id])], &[("y", vec![1])]));
        let z = |id: &str| Write::Cells(batch(&[("_id", vec![id])], &[("z", vec![2])]));
        let groups = group(vec![y("a"), z("a"), y("b"), z("b")]).unwrap();
        let rows: Vec<usize> = groups
            .iter()
            .map(|g| match g {
                Write::Cells(b) => b.num_rows(),
                _ => panic!(),
            })
            .collect();
        assert_eq!(rows, vec![2, 2]);
    }
}
