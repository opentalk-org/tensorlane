//! Resume of streaming calls (spec 7.16-7.17, design §3.5, §8): `_cursor` cells, `resume=`
//! per bucket, in-job rewinds and `drop_after`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Builder, ListBuilder, RecordBatch, StringBuilder, StructBuilder,
};
use arrow::datatypes::{DataType, Int64Type};
use fg_core::{Error, Result};
use fg_graph::streaming::{CallCursor, Position, YieldRead, resume_point};
use fg_protocol::{CallPlan, Committed, OpSpec, Part, YieldPoint};
use fg_store::tables::columns::cursor_type;

use crate::execution::runtime::Ctx;
use crate::execution::stage::Outlets;
use crate::execution::stream::StreamArg;
use crate::execution::worker::StreamStart;

/// One `_cursor` entry: the position, the table read, the version (kept: E/stages/stream.rs:1293).
pub type CursorEntry = (Position, String, u64);

/// The `_cursor` cell of one yield: one list row of (param, table, version, pass, offset), a
/// live input's version replaced by its covering version.
pub fn cursor_column(cursor: &CallCursor, covering: &BTreeMap<String, u64>) -> ArrayRef {
    cursor_column_with(cursor, covering, &[])
}

/// Like `cursor_column`, appending propagated `_cursor` entries from unstored (`store=False`)
/// upstream stream inputs.
pub fn cursor_column_with(
    cursor: &CallCursor,
    covering: &BTreeMap<String, u64>,
    extra: &[CursorEntry],
) -> ArrayRef {
    let mut row = Vec::new();
    for s in &cursor.streams {
        for (k, p) in s.passes.iter().enumerate() {
            let version = covering.get(&s.table).copied().unwrap_or(p.version);
            let q = Position {
                param: s.param.clone(),
                pass: k as u64,
                offset: p.rows,
            };
            row.push((q, s.table.clone(), version));
        }
    }
    row.extend(extra.iter().cloned());
    cursor_array(&[row])
}

/// kept: E/stages/stream.rs:1295 `cursor_array`.
fn cursor_array(rows: &[Vec<CursorEntry>]) -> ArrayRef {
    let DataType::List(item) = cursor_type() else {
        unreachable!("cursor_type is a list")
    };
    let DataType::Struct(fields) = item.data_type().clone() else {
        unreachable!("of structs")
    };
    let mut b = ListBuilder::new(StructBuilder::from_fields(fields.clone(), 0)).with_field(item);
    for row in rows {
        for (q, table, version) in row {
            let s = b.values();
            s.field_builder::<StringBuilder>(0)
                .expect("param")
                .append_value(&q.param);
            s.field_builder::<StringBuilder>(1)
                .expect("table")
                .append_value(table);
            s.field_builder::<Int64Builder>(2)
                .expect("version")
                .append_value(*version as i64);
            s.field_builder::<Int64Builder>(3)
                .expect("pass")
                .append_value(q.pass as i64);
            s.field_builder::<Int64Builder>(4)
                .expect("offset")
                .append_value(q.offset as i64);
            s.append(true);
        }
        b.append(true);
    }
    Arc::new(b.finish())
}

/// The last yield of the `resume=` type of call `call_id` of bucket `bucket` and its row: the
/// newest one not yet acked, else `CallPlan.resume[bucket]` read back from its fragment.
pub async fn last_resume(
    ctx: &Ctx,
    plan: &CallPlan,
    bucket: u32,
    call_id: &str,
) -> Result<Option<(YieldPoint, RecordBatch)>> {
    if let Some(p) = ctx.publisher.last_pending(call_id) {
        return Ok(Some(p));
    }
    let Some(point) = plan.resume.get(&bucket) else {
        return Ok(None);
    };
    // plan gap: `last_resume` gets no table; the call node is found by its call key in
    // `JobPlan.calls` and its yields table from the graph.
    let Some(node) = ctx
        .plan
        .calls
        .iter()
        .find(|(_, c)| c.call_key == plan.call_key)
        .map(|(n, _)| n.clone())
    else {
        return Ok(None);
    };
    let index = fg_graph::GraphIndex::new(&ctx.graph)?;
    let Some(table) = index.table_of(&node).map(str::to_string) else {
        return Ok(None);
    };
    Ok(committed_yield(ctx, &table, point)
        .await?
        .map(|r| (point.clone(), r)))
}

/// Withdraws the yields of `call` in `table` after `pos` (spec 7.16, 5.20): rows in the
/// stage's open base file by `Outlets::drop_after`, unsent ones by the publisher, sent ones by
/// the `Delete` part it queues and returns.
pub async fn drop_after(
    ctx: &Ctx,
    out: &Outlets,
    table: &str,
    call: &str,
    pos: u64,
) -> Result<Option<Part>> {
    let r = range_of(ctx, table, pos)?;
    ctx.publisher
        .open_call(call, table, &r.producer, r.range.end);
    out.drop_after(call, pos).await;
    Ok(ctx.publisher.drop_after(call, pos))
}

/// kept: E/stages/stream.rs:367-372: the annotation of the op's `resume=` parameter.
pub fn resume_type(op: &OpSpec) -> Option<String> {
    op.options.resume.as_ref().and_then(|r| {
        op.params
            .iter()
            .find(|p| &p.name == r)
            .and_then(|p| p.annotation.clone())
    })
}

/// kept: E/stages/stream.rs:1329: the entries of row `row` of a `_cursor` column.
pub fn cursor_entries(col: &ArrayRef, row: usize) -> Vec<CursorEntry> {
    let Some(list) = col.as_list_opt::<i32>() else {
        return Vec::new();
    };
    if list.is_null(row) {
        return Vec::new();
    }
    let items = list.value(row);
    let s = items.as_struct();
    let param = s.column(0).as_string::<i32>();
    let table = s.column(1).as_string::<i32>();
    let version = s.column(2).as_primitive::<Int64Type>();
    let pass = s.column(3).as_primitive::<Int64Type>();
    let offset = s.column(4).as_primitive::<Int64Type>();
    (0..s.len())
        .map(|i| {
            let q = Position {
                param: param.value(i).to_string(),
                pass: pass.value(i) as u64,
                offset: offset.value(i) as u64,
            };
            (q, table.value(i).to_string(), version.value(i) as u64)
        })
        .collect()
}

/// kept: E/stages/stream.rs:920: a call's own read positions (drops a `store=False` input's
/// producer positions).
pub fn own_positions(entries: Vec<CursorEntry>, streams: &[StreamArg]) -> Vec<Position> {
    entries
        .into_iter()
        .filter(|(q, table, _)| {
            streams
                .iter()
                .any(|s| s.param == q.param && s.table == *table)
        })
        .map(|(q, _, _)| q)
        .collect()
}

/// Where each stream parameter starts when a call resumes at `positions`: one per parameter,
/// at its last pass.
pub fn starts(positions: &[Position]) -> Vec<StreamStart> {
    let mut last: BTreeMap<&str, &Position> = BTreeMap::new();
    for q in positions {
        let e = last.entry(q.param.as_str()).or_insert(q);
        if q.pass >= e.pass {
            *e = q;
        }
    }
    last.values()
        .map(|q| StreamStart {
            param: q.param.clone(),
            pass: q.pass,
            offset: q.offset,
        })
        .collect()
}

/// The `_pos` of yield `index` of a call whose producer range starts at `start` (spec 3.35).
pub fn yield_pos(start: u64, index: u64) -> Vec<i64> {
    vec![(start + index) as i64]
}

/// The `_pos` range this lease produces `table` under for `producer`.
pub fn producer_range(ctx: &Ctx, table: &str, producer: &str) -> Result<std::ops::Range<u64>> {
    ctx.lease
        .positions
        .get(table)
        .and_then(|rs| rs.iter().find(|r| r.producer == producer))
        .map(|r| r.range.clone())
        .ok_or_else(|| {
            Error::Planning(format!(
                "this lease has no _pos range of {table} for {producer}"
            ))
        })
}

/// The row a committed `YieldPoint` names, from its fragment's manifest entry in the lease body.
async fn committed_yield(
    ctx: &Ctx,
    table: &str,
    point: &YieldPoint,
) -> Result<Option<RecordBatch>> {
    let Some(idx) = point.fragment else {
        return Ok(None);
    };
    let entry = ctx.body.get(idx)?;
    let rows = ctx.tables.read_fragment(table, entry, &[point.pos]).await?;
    let keep: Vec<u32> = match rows.column_by_name("_call") {
        Some(c) => {
            let c = c.as_string::<i32>();
            (0..rows.num_rows())
                .filter(|&i| !c.is_null(i) && c.value(i) == point.call)
                .map(|i| i as u32)
                .collect()
        }
        None => (0..rows.num_rows() as u32).collect(),
    };
    let Some(last) = keep.last() else {
        return Err(Error::NotFound(format!(
            "{table}: the yield of {} at {} is gone",
            point.call, point.pos
        )));
    };
    Ok(Some(crate::execution::util::take_rows(&rows, &[*last])?))
}

/// The resume-type yields of one running call, for in-job rewinds (design §3.5).
pub struct ResumeLog {
    points: Vec<(u64, Vec<Position>, RecordBatch)>,
    resume_type: Option<String>,
}

impl ResumeLog {
    pub fn new(resume_type: Option<String>) -> Self {
        ResumeLog {
            points: Vec::new(),
            resume_type,
        }
    }

    /// Records the yields of a chunk whose `type` is the resume type.
    pub fn push(&mut self, first_index: u64, rows: &RecordBatch, positions: &[Position]) {
        let Some(want) = &self.resume_type else {
            return;
        };
        let Some(types) = rows.column_by_name("type") else {
            return;
        };
        let Some(types) = types.as_string_opt::<i32>() else {
            return;
        };
        for i in 0..rows.num_rows() {
            if !types.is_null(i) && types.value(i) == want {
                self.points
                    .push((first_index + i as u64, positions.to_vec(), rows.slice(i, 1)));
            }
        }
    }

    /// Drops recorded resume points strictly after `pos` (after an in-job rewind).
    pub fn truncate_after(&mut self, pos: u64) {
        self.points.retain(|(p, _, _)| *p <= pos);
    }

    /// Clears recorded resume points (after restarting a call from scratch).
    pub fn clear(&mut self) {
        self.points.clear();
    }

    /// kept: G/streaming/cursor.rs:149 `resume_point` over the kept points.
    pub fn before(&self, limits: &[(String, u64)]) -> Option<(u64, Vec<Position>)> {
        self.before_with_row(limits).map(|(i, p, _)| (i, p))
    }

    /// Like `before`, also returning the recorded 1-row `RecordBatch` so rewinds work after ack.
    pub fn before_with_row(
        &self,
        limits: &[(String, u64)],
    ) -> Option<(u64, Vec<Position>, RecordBatch)> {
        let yields: Vec<YieldRead> = self
            .points
            .iter()
            .map(|(index, positions, _)| YieldRead {
                index: *index,
                is_resume_type: true,
                positions: positions.clone(),
            })
            .collect();
        let chosen = resume_point(&yields, limits)?;
        self.points
            .iter()
            .rev()
            .find(|(index, _, _)| *index == chosen.index)
            .map(|(index, positions, row)| (*index, positions.clone(), row.clone()))
    }
}

/// In-job rewind of a running call (design §3.5): the last resume point before `limits`,
/// its value, later yields withdrawn; None restarts the call from its first yield.
pub async fn rewind(
    ctx: &Ctx,
    table: &str,
    call: &str,
    start: u64,
    log: &ResumeLog,
    limits: &[(String, u64)],
) -> Result<Option<(u64, RecordBatch, Vec<StreamStart>)>> {
    let Some((index, positions, saved)) = log.before_with_row(limits) else {
        return Ok(None);
    };
    let pos = start + index;
    let value = ctx.publisher.pending_at(call, pos).unwrap_or(saved);
    let r = range_of(ctx, table, pos)?;
    ctx.publisher
        .open_call(call, table, &r.producer, r.range.end);
    ctx.publisher.drop_after(call, pos);
    Ok(Some((index, value, starts(&positions))))
}

/// The leased `_pos` range of `table` holding `pos` (else the first one).
fn range_of<'a>(ctx: &'a Ctx, table: &str, pos: u64) -> Result<&'a fg_protocol::LeasedRange> {
    let ranges = ctx
        .lease
        .positions
        .get(table)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    ranges
        .iter()
        .find(|r| r.range.contains(&pos))
        .or_else(|| ranges.first())
        .ok_or_else(|| Error::Planning(format!("this lease produces no _pos range of {table}")))
}

/// Covering versions per (input table, producer), from every `Committed` notice (I §5.4).
#[derive(Default)]
pub struct Covering {
    /// Per (table, producer): (range end, version that committed it), in notice order.
    versions: BTreeMap<(String, String), Vec<(u64, u64)>>,
}

impl Covering {
    /// Takes one notice's ranges at `c.version`.
    pub fn observe(&mut self, c: &Committed) {
        for r in &c.ranges {
            let v = self
                .versions
                .entry((r.table.clone(), r.producer.clone()))
                .or_default();
            v.push((r.hi, c.version));
        }
    }

    /// The covering version per table for these reads (table, producer, last `_pos` read):
    /// the first version whose committed range passes the position (committed seqs are a
    /// prefix, spec 6.6), the greatest over a table's reads; None while one is not committed.
    pub fn covering(&self, reads: &[(String, String, u64)]) -> Option<BTreeMap<String, u64>> {
        let mut out: BTreeMap<String, u64> = BTreeMap::new();
        for (table, producer, pos) in reads {
            let v = self.versions.get(&(table.clone(), producer.clone()))?;
            let version = v
                .iter()
                .filter(|(hi, _)| hi > pos)
                .map(|(_, ver)| *ver)
                .min()?;
            let e = out.entry(table.clone()).or_insert(version);
            *e = (*e).max(version);
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{Field, Schema};
    use fg_graph::streaming::{PassRead, ReadOrder, StreamRead};
    use fg_protocol::ProducerRange;

    #[test]
    fn a_cursor_cell_reads_back_with_the_covering_version() {
        let c = CallCursor {
            streams: vec![StreamRead {
                param: "rows".into(),
                table: "t".into(),
                passes: vec![PassRead {
                    version: 3,
                    rows: 10,
                    complete: false,
                    order: ReadOrder::Table,
                }],
            }],
            skipped: Vec::new(),
        };
        let col = cursor_column(&c, &BTreeMap::from([("t".to_string(), 7)]));
        let e = cursor_entries(&col, 0);
        assert_eq!(
            e,
            vec![(
                Position {
                    param: "rows".into(),
                    pass: 0,
                    offset: 10
                },
                "t".to_string(),
                7
            )]
        );
        let col = cursor_column(&c, &BTreeMap::new());
        assert_eq!(cursor_entries(&col, 0)[0].2, 3);
    }

    #[test]
    fn a_rewind_picks_the_last_resume_yield_before_the_edit() {
        let mut log = ResumeLog::new(Some("m:State".into()));
        let s = Arc::new(Schema::new(vec![Field::new("type", DataType::Utf8, true)]));
        let rows = RecordBatch::try_new(
            s,
            vec![Arc::new(StringArray::from(vec!["m:State", "m:Other"]))],
        )
        .unwrap();
        let at = |o| {
            vec![Position {
                param: "rows".into(),
                pass: 0,
                offset: o,
            }]
        };
        log.push(0, &rows, &at(10));
        log.push(2, &rows, &at(20));
        assert_eq!(log.before(&[("rows".into(), 15)]).map(|p| p.0), Some(0));
        assert_eq!(log.before(&[("rows".into(), 25)]).map(|p| p.0), Some(2));
        assert!(log.before(&[("rows".into(), 5)]).is_none());
    }

    #[test]
    fn a_read_is_covered_once_its_range_committed() {
        let mut c = Covering::default();
        let note = |version, hi| Committed {
            project: "p".into(),
            table: "t".into(),
            version,
            ranges: vec![ProducerRange {
                table: "t".into(),
                producer: "a".into(),
                lo: 0,
                hi,
            }],
            jobs: Vec::new(),
            fragments: None,
            rows: None,
            schema: None,
            added: None,
        };
        let read = vec![("t".to_string(), "a".to_string(), 15)];
        c.observe(&note(4, 10));
        assert!(c.covering(&read).is_none());
        c.observe(&note(5, 20));
        c.observe(&note(6, 30));
        assert_eq!(
            c.covering(&read),
            Some(BTreeMap::from([("t".to_string(), 5)]))
        );
    }

    #[test]
    fn a_resumed_call_starts_each_stream_at_its_last_pass() {
        let ps = vec![
            Position {
                param: "a".into(),
                pass: 0,
                offset: 5,
            },
            Position {
                param: "a".into(),
                pass: 1,
                offset: 2,
            },
            Position {
                param: "b".into(),
                pass: 0,
                offset: 9,
            },
        ];
        let s = starts(&ps);
        assert_eq!(s.len(), 2);
        assert_eq!((s[0].pass, s[0].offset, s[1].offset), (1, 2, 9));
        assert_eq!(yield_pos(100, 3), vec![103]);
    }
}
