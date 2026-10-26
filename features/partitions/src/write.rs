//! The writes one commit of a table consists of, and how they become Lance versions. Node
//! runtimes apply them directly in test mode; on a cluster they travel in commit logs and
//! the coordinator applies them.

use std::collections::HashMap;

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
            | Write::Refs { runs: b, .. } => batch_bytes(b),
            Write::Delete(p) => p.len(),
            Write::Prepared(_) => 0,
        }
    }

    pub fn rows(&self) -> u64 {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => {
                b.num_rows() as u64
            }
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

/// Which commits of a commit log's build add rows: their Lance transactions carry the log's
/// node and sequence number, the log entries the commit's writes come from and the commit's
/// index among the commits of those writes, so a second build of the log (its coordinator
/// died in the middle of the first) skips the ones made already. Every other write is
/// idempotent and runs again.
pub struct Mark<'a> {
    pub node: &'a str,
    pub seq: u64,
    /// The log entries of these writes.
    pub entries: &'a [usize],
    /// `(entry, commit)` already committed, and the version each made (`built_marks`).
    pub done: &'a HashMap<(usize, usize), u64>,
}

const NODE: &str = "fg.node";
const SEQ: &str = "fg.seq";
const ENTRIES: &str = "fg.entries";
const COMMIT: &str = "fg.commit";

/// The `(entry, commit)` of the build of log `seq` of `node` that `table` holds already,
/// with their versions. A node sends its next log only once its last one is built, so the
/// walk back over the table's versions stops at a commit of an earlier log of the same node.
pub async fn built_marks(
    tables: &Tables,
    table: &str,
    node: &str,
    seq: u64,
) -> Result<HashMap<(usize, usize), u64>> {
    let mut done = HashMap::new();
    tables
        .properties_back(table, |version, props| {
            if props.get(NODE).map(String::as_str) != Some(node) {
                return true;
            }
            match props.get(SEQ).and_then(|s| s.parse::<u64>().ok()) {
                Some(s) if s == seq => {
                    let commit = props.get(COMMIT).and_then(|c| c.parse().ok());
                    let entries = props.get(ENTRIES).map(String::as_str).unwrap_or("");
                    for e in entries.split(',').filter_map(|e| e.parse().ok()) {
                        if let Some(c) = commit {
                            done.insert((e, c), version);
                        }
                    }
                    true
                }
                Some(s) => s > seq,
                None => true,
            }
        })
        .await?;
    Ok(done)
}

impl Mark<'_> {
    /// The version commit `c` of these writes made, if it is in the table already. The
    /// first build may have grouped the entries otherwise (another verdict of the fence):
    /// any of them holding it means its rows are in.
    fn done(&self, c: usize) -> Option<u64> {
        self.entries
            .iter()
            .find_map(|&e| self.done.get(&(e, c)).copied())
    }

    fn properties(&self, c: usize) -> HashMap<String, String> {
        let entries: Vec<String> = self.entries.iter().map(usize::to_string).collect();
        HashMap::from([
            (NODE.to_string(), self.node.to_string()),
            (SEQ.to_string(), self.seq.to_string()),
            (ENTRIES.to_string(), entries.join(",")),
            (COMMIT.to_string(), c.to_string()),
        ])
    }
}

/// Coalesce consecutive writes of one kind and schema into one Lance write each, in order.
/// Cells of rows written earlier in the same writes join those rows before anything is
/// written, so they cost no lookup.
pub async fn apply(
    tables: &Tables,
    table: &str,
    writes: Vec<Write>,
    rows_are: Rows,
    mark: Option<&Mark<'_>>,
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
    for (c, g) in groups.into_iter().enumerate() {
        if let Some(v) = mark
            .filter(|_| matches!(g, Write::Prepared(_) | Write::Append(_)))
            .and_then(|m| m.done(c))
        {
            version = Some(v);
            continue;
        }
        let v = match g {
            Write::Prepared(mut p) => {
                if let Some(m) = mark {
                    p.set_properties(m.properties(c));
                }
                let v = tables.commit_prepared(table, *p).await?;
                Box::pin(tables.maintain_id_index(table)).await?;
                Some(v)
            }
            // Another commit to the table since this one read it: nothing was written, so
            // it commits again on the latest version (every write here is idempotent).
            g => loop {
                let props = mark.map(|m| m.properties(c));
                match commit(tables, table, &g, rows_are, props).await {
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
async fn commit(
    tables: &Tables,
    table: &str,
    w: &Write,
    rows_are: Rows,
    properties: Option<HashMap<String, String>>,
) -> Result<Option<u64>> {
    match w {
        Write::Append(b) if let Some(p) = properties => {
            tables.append_rows_with(table, vec![b.clone()], p).await
        }
        Write::Upsert(b) if rows_are == Rows::New => {
            tables.append_rows(table, vec![b.clone()]).await
        }
        Write::Upsert(b) => tables.upsert_rows(table, vec![b.clone()]).await,
        Write::Append(b) => tables.append_rows(table, vec![b.clone()]).await,
        Write::Sync(b) => tables.sync_rows(table, vec![b.clone()]).await,
        Write::Cells(b) => {
            tables
                .write_cells(table, vec![fg_tables::CellWrite { batch: b.clone() }])
                .await
        }
        Write::Delete(p) => tables.delete(table, p).await,
        Write::Refs { runs, target } => {
            Ok(Some(tables.write_refs(table, runs.clone(), target).await?))
        }
        Write::Prepared(_) => unreachable!("prepared writes commit once"),
    }
}

/// Consecutive writes of one kind and schema joined, and cells of rows an earlier write
/// carries folded into those rows, in order.
fn group(writes: Vec<Write>) -> Result<Vec<Write>> {
    let mut groups: Vec<Group> = Vec::new();
    for w in writes {
        let w = match w {
            Write::Cells(c) => match fold_cells(&mut groups, c)? {
                Some(rest) => Write::Cells(rest),
                None => continue,
            },
            w => w,
        };
        let (kind, b) = match w {
            Write::Upsert(b) => (Kind::Upsert, b),
            Write::Append(b) => (Kind::Append, b),
            Write::Sync(b) => (Kind::Sync, b),
            Write::Cells(b) => (Kind::Cells, b),
            w => {
                groups.push(Group::Other(w));
                continue;
            }
        };
        // Cells of other columns commute: chunks computing several columns of a table
        // (cells of `y`, of `z`, of `y` again) give one write per column.
        let joins = |g: &Group| matches!(g, Group::Batches { kind: k, schema, open: true, .. } if *k == kind && *schema == b.schema());
        let same = match kind {
            Kind::Cells => groups
                .iter_mut()
                .rev()
                .take_while(|g| {
                    matches!(
                        g,
                        Group::Batches {
                            kind: Kind::Cells,
                            ..
                        }
                    )
                })
                .find(|g| joins(g)),
            _ => groups.last_mut().filter(|g| joins(g)),
        };
        match same {
            Some(Group::Batches { parts, .. }) => parts.push(b),
            _ => groups.push(Group::Batches {
                kind,
                schema: b.schema(),
                parts: vec![b],
                open: true,
            }),
        }
    }
    groups.into_iter().map(Group::finish).collect()
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Upsert,
    Append,
    Sync,
    Cells,
}

/// Writes being joined: their batches are concatenated once, when the group is complete.
enum Group {
    Batches {
        kind: Kind,
        /// The schema of the writes the group joins.
        schema: arrow::datatypes::SchemaRef,
        parts: Vec<RecordBatch>,
        /// No cells were folded into its rows, so later writes of its schema join it.
        open: bool,
    },
    Other(Write),
}

impl Group {
    fn finish(self) -> Result<Write> {
        let (kind, parts) = match self {
            Group::Batches { kind, parts, .. } => (kind, parts),
            Group::Other(w) => return Ok(w),
        };
        let b = concat_aligned(parts)?;
        Ok(match kind {
            Kind::Upsert => Write::Upsert(b),
            Kind::Append => Write::Append(b),
            Kind::Sync => Write::Sync(b),
            Kind::Cells => Write::Cells(b),
        })
    }
}

/// The parts as one batch; a column some parts lack (cells folded into others) is null in
/// their rows.
fn concat_aligned(mut parts: Vec<RecordBatch>) -> Result<RecordBatch> {
    if parts.len() == 1 {
        return Ok(parts.pop().unwrap());
    }
    let first = parts[0].schema();
    let mut fields: Vec<arrow::datatypes::FieldRef> = first.fields().iter().cloned().collect();
    for p in &parts[1..] {
        for f in p.schema().fields() {
            if !fields.iter().any(|x| x.name() == f.name()) {
                fields.push(f.clone());
            }
        }
    }
    let schema = std::sync::Arc::new(arrow::datatypes::Schema::new_with_metadata(
        fields,
        first.metadata().clone(),
    ));
    let aligned: Vec<RecordBatch> = parts
        .iter()
        .map(|p| {
            let columns = schema
                .fields()
                .iter()
                .map(|f| {
                    p.column_by_name(f.name()).cloned().unwrap_or_else(|| {
                        arrow::array::new_null_array(f.data_type(), p.num_rows())
                    })
                })
                .collect();
            RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)
        })
        .collect::<Result<_>>()?;
    concat_batches(&schema, &aligned).map_err(Error::storage)
}

/// Appends of cache entries and system records up to this size travel in the log as rows,
/// and the coordinator writes their files: a log then costs its node one PUT for them.
const INLINE_BYTES: usize = 4 << 20;

/// The writes of one table as a node runtime logs them: consecutive writes joined and cells
/// of rows an earlier write carries folded into them (as `apply` does), then appends and
/// cells written as files (`Write::Prepared`), so the log carries no rows for them, except
/// small appends to `cache:<op>` and `fg.*` tables. Each prepared write comes with the
/// write it was prepared from, to prepare it again on a newer version if the coordinator
/// finds it stale.
pub async fn prepare(
    tables: &Tables,
    table: &str,
    writes: Vec<Write>,
) -> Result<Vec<(Write, Option<Write>)>> {
    let system = table.starts_with("cache:") || table.starts_with("fg.");
    let mut out = Vec::new();
    for w in group(writes)? {
        let (prepared, rest) = match &w {
            Write::Append(b) if system && batch_bytes(b) <= INLINE_BYTES => (None, None),
            Write::Append(b) => (
                tables
                    .prepare_append(table, std::slice::from_ref(b))
                    .await?,
                None,
            ),
            Write::Cells(b) => match tables.prepare_cells(table, b).await? {
                Some((p, rest)) => (Some(p), rest),
                None => (None, None),
            },
            _ => (None, None),
        };
        match prepared {
            Some(p) => out.push((Write::Prepared(Box::new(p)), Some(w))),
            None => out.push((w, None)),
        }
        // Cells of rows the log writes too: the coordinator joins them once it built those.
        if let Some(rest) = rest {
            out.push((Write::Cells(rest), None));
        }
    }
    Ok(out)
}

/// Put the cells of rows that earlier writes in `groups` carry into those rows; the cells
/// of other rows come back (`None`: none left). Cells addressed by row address refer to
/// stored rows and stay as they are.
fn fold_cells(groups: &mut [Group], cells: RecordBatch) -> Result<Option<RecordBatch>> {
    if cells.column_by_name(fg_tables::ROWADDR_COLUMN).is_some() {
        return Ok(Some(cells));
    }
    let Some(cell_ids) = cells
        .column_by_name("_id")
        .and_then(|c| c.as_any().downcast_ref::<arrow::array::StringArray>())
        .cloned()
    else {
        return Ok(Some(cells));
    };
    let mut left: Vec<bool> = vec![true; cells.num_rows()];
    for g in groups.iter_mut().rev() {
        let Group::Batches {
            kind: Kind::Upsert | Kind::Append,
            parts,
            open,
            ..
        } = g
        else {
            continue;
        };
        for rows in parts.iter_mut().rev() {
            match fold_into(rows, &cells, &cell_ids, &mut left)? {
                Fold::Untouched => continue,
                Fold::Folded => *open = false,
                Fold::TypeDiffers => return Ok(Some(cells)),
            }
            if !left.iter().any(|l| *l) {
                return Ok(None);
            }
        }
    }
    let keep: arrow::array::BooleanArray = left.iter().map(|l| Some(*l)).collect();
    Ok(Some(
        arrow::compute::filter_record_batch(&cells, &keep).map_err(Error::storage)?,
    ))
}

enum Fold {
    /// No cell is of these rows.
    Untouched,
    Folded,
    /// A cell's column has another type in these rows: the cells stay a write of their own.
    TypeDiffers,
}

/// Put the cells still `left` whose `_id` is a row of `rows` into that row.
fn fold_into(
    rows: &mut RecordBatch,
    cells: &RecordBatch,
    cell_ids: &arrow::array::StringArray,
    left: &mut [bool],
) -> Result<Fold> {
    use arrow::array::{Array, StringArray, new_null_array};
    use std::collections::HashMap;
    let Some(row_ids) = rows
        .column_by_name("_id")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
    else {
        return Ok(Fold::Untouched);
    };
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
        return Ok(Fold::Untouched);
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
            Some(_) => return Ok(Fold::TypeDiffers),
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
    Ok(Fold::Folded)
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

    fn ints(b: &RecordBatch, column: &str) -> Vec<Option<i64>> {
        let c = b.column_by_name(column).unwrap();
        c.as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn cells_of_rows_written_in_the_same_commit_join_them() {
        let rows = || {
            Write::Upsert(batch(
                &[("_id", vec!["a", "b", "c"])],
                &[("x", vec![1, 2, 3])],
            ))
        };
        let cells = || {
            Write::Cells(batch(
                &[("_id", vec!["c", "z", "a"])],
                &[("y", vec![30, 99, 10])],
            ))
        };
        let groups = group(vec![rows(), cells()]).unwrap();
        let [Write::Upsert(joined), Write::Cells(rest)] = &groups[..] else {
            panic!()
        };
        assert_eq!(ints(joined, "y"), [Some(10), None, Some(30)]);
        assert_eq!(rest.num_rows(), 1);
        let only = Write::Cells(batch(&[("_id", vec!["b"])], &[("y", vec![20])]));
        let groups = group(vec![rows(), only]).unwrap();
        let [Write::Upsert(joined)] = &groups[..] else {
            panic!()
        };
        assert_eq!(ints(joined, "y"), [None, Some(20), None]);
    }

    #[test]
    fn rows_join_in_one_batch_and_cells_of_some_leave_the_others_null() {
        let rows = |id: &str, x: i64| Write::Append(batch(&[("_id", vec![id])], &[("x", vec![x])]));
        let cells = Write::Cells(batch(&[("_id", vec!["b"])], &[("y", vec![20])]));
        let groups = group(vec![rows("a", 1), rows("b", 2), cells, rows("c", 3)]).unwrap();
        let [Write::Append(first), Write::Append(after)] = &groups[..] else {
            panic!()
        };
        assert_eq!(ints(first, "x"), [Some(1), Some(2)]);
        assert_eq!(ints(first, "y"), [None, Some(20)]);
        assert_eq!(ints(after, "x"), [Some(3)]);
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
