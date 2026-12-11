//! Call (`fg.calls`), failure (`fg.errors`), and log (`fg.logs`) record builders.

use crate::batcher::Fault;
use crate::tmpdir::LogLine;
use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{
    Array, ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt32Array,
    UInt64Array,
};
use fg_logic::ir::{OpSpec, Param};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{concat_batches, take};
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

pub(crate) struct CallArgs(Vec<(String, String)>);
pub(crate) const SECRET: &str = "fg.secret";

pub(crate) async fn open_values(
    store: &fg_store::objstore::Store,
    graph: &mut fg_logic::ir::GraphSpec,
) -> Result<()> {
    use arrow_array::cast::AsArray;
    use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
    fn each<'a>(p: &'a mut Param, out: &mut Vec<&'a mut String>) {
        match p {
            Param::Constant { value, .. } => out.push(value),
            Param::List(ps) => ps.iter_mut().for_each(|p| each(p, out)),
            Param::Map(ps) => ps.values_mut().for_each(|p| each(p, out)),
            _ => {}
        }
    }
    let mut hexes = vec![];
    for node in graph.nodes.values_mut() {
        use fg_logic::ir::Node::{Actor, Column, Rows, Value};
        if let Column { op, params, .. }
        | Value { op, params, .. }
        | Rows { op, params, .. }
        | Actor { op, params, .. } = node
        {
            params.values_mut().chain(op.init.values_mut()).for_each(|p| each(p, &mut hexes));
        }
    }
    for hex in hexes {
        let Ok((meta, blob)) = crate::stamp::constant(hex) else { continue };
        let Some(path) = meta.get(fg_model::formats::VALUE) else { continue };
        let fields: Vec<String> = serde_json::from_str(path).map_err(|e| Error::Corrupt(e.to_string()))?;
        let at = blob
            .as_struct_opt()
            .and_then(|b| b.column_by_name("at"))
            .and_then(|a| a.as_fixed_size_binary_opt())
            .and_then(|a| a.value(0).try_into().ok())
            .ok_or_else(|| Error::Corrupt("value address".into()))?;
        let span = fg_model::formats::blob_span(&at);
        let bytes = crate::storage::read_blob(store, span, 0..span.len).await?;
        let mut read = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
        let batch = read.next().ok_or_else(|| Error::Corrupt("value: no rows".into()))??;
        let (meta, array) = crate::stamp::leaf(&batch, "value", &fields)?;
        let field = arrow_schema::Field::new("value", array.data_type().clone(), true).with_metadata(meta);
        let one = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field])), vec![array])?;
        *hex = ipc(&one)?.iter().map(|b| format!("{b:02x}")).collect();
    }
    Ok(())
}

impl CallArgs {
    pub(crate) fn of(params: &[(String, Param)]) -> CallArgs {
        let text = |p: &Param| match p {
            Param::Constant { value, .. } => match crate::stamp::constant(value).ok()? {
                (meta, _) if meta.contains_key(SECRET) => Some(format!("secret:{}", meta[SECRET])),
                (_, a) => array_value_to_string(&a, 0).ok(),
            },
            _ => None,
        };
        CallArgs(params.iter().filter_map(|(k, p)| Some((k.clone(), text(p)?))).collect())
    }
}

pub(crate) struct CallRecord {
    pub key: Key,
    pub attempt: u32,
    pub rows: (usize, usize),
    pub at: (i64, i64),
    pub ok: bool,
    pub stats: Option<fg_model::wire::CallStats>,
    pub cached: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Oom {
    Raised,
    Killed,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Failure {
    pub(crate) fault: Fault,
    pub(crate) attempts: u32,
}

impl Failure {
    pub(crate) fn texts(&self) -> (&str, &str, &str) {
        match &self.fault {
            Fault::User { type_name, message, traceback } => (type_name, message, traceback),
            Fault::Oom(Oom::Raised, m) => ("MemoryError", m, ""),
            Fault::Oom(Oom::Killed, m) => ("OutOfMemory", m, ""),
            Fault::Lost(m) => ("FieldgraphError", m, ""),
        }
    }
}

pub(crate) fn micros() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_micros() as i64
}

pub(crate) fn calls(op: &OpSpec, args: &CallArgs, calls: &[CallRecord]) -> Result<Option<RecordBatch>> {
    if calls.is_empty() {
        return Ok(None);
    }
    let text = |f: &dyn Fn(&CallRecord) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(calls.iter().map(f)))
    };
    let time = |f: &dyn Fn(&CallRecord) -> i64| -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from_iter_values(calls.iter().map(f)).with_timezone("UTC"))
    };
    let seconds = |f: &dyn Fn(&fg_model::wire::CallStats) -> f64| -> ArrayRef {
        Arc::new(Float64Array::from_iter(calls.iter().map(|c| c.stats.as_ref().map(f))))
    };
    let opt_u64 = |f: &dyn Fn(&fg_model::wire::CallStats) -> Option<u64>| -> ArrayRef {
        Arc::new(UInt64Array::from_iter(calls.iter().map(|c| c.stats.as_ref().and_then(f))))
    };
    let count = |f: &dyn Fn(&CallRecord) -> usize| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(calls.iter().map(|c| f(c) as u64)))
    };
    let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for _ in calls {
        args.0.iter().for_each(|(k, v)| (map.keys().append_value(k), map.values().append_value(v)).1);
        map.append(true)?;
    }
    let status = |c: &CallRecord| match (c.cached, c.ok) {
        (1.., _) => "cached",
        (0, true) => "succeeded",
        (0, false) => "failed",
    };
    let attempt: ArrayRef = Arc::new(UInt32Array::from_iter_values(calls.iter().map(|c| c.attempt)));
    Ok(Some(RecordBatch::try_from_iter_with_nullable([
        ("_id", text(&|c| format!("{}-{}-{}", c.key, c.at.0, c.attempt)), true),
        ("op", text(&|_| op.name.clone()), true),
        ("op_key", text(&|_| op.op_key.to_string()), true),
        ("call_key", text(&|c| c.key.to_string()), true),
        ("attempt", attempt, true),
        ("started", time(&|c| c.at.0), true),
        ("finished", time(&|c| c.at.1), true),
        ("status", text(&|c| status(c).into()), true),
        ("rows_in", count(&|c| c.rows.0), true),
        ("rows_out", count(&|c| if c.ok { c.rows.1 } else { 0 }), true),
        ("rows_cached", count(&|c| c.cached), true),
        ("worker_s", seconds(&|s| s.worker_s), true),
        ("gpu_seconds", seconds(&|s| s.gpu_seconds), true),
        ("blob_s", seconds(&|s| s.blob_s), true),
        ("peak_ram_bytes", opt_u64(&|s| s.peak_ram_bytes), true),
        ("peak_vram_bytes", opt_u64(&|s| s.peak_vram_bytes), true),
        ("args", Arc::new(map.finish()), true),
    ])?))
}

static LOG_IDS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn logs(lines: Vec<crate::tmpdir::OpLine>, dropped: u64) -> Result<Option<RecordBatch>> {
    let gap = (dropped > 0).then(|| {
        let line = format!("fieldgraph: {dropped} worker output lines dropped (the log queue was full)");
        (
            None,
            LogLine { call: None, worker: String::new(), process: 0, time: micros(), stream: "stderr", line },
        )
    });
    let lines: Vec<_> = gap.into_iter().chain(lines).collect();
    if lines.is_empty() {
        return Ok(None);
    }
    let id = LOG_IDS.fetch_add(lines.len() as u64, Relaxed);
    let text = |f: &dyn Fn(usize, &LogLine) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(lines.iter().enumerate().map(|(i, l)| f(i, &l.1))))
    };
    let time: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from_iter_values(lines.iter().map(|l| l.1.time)).with_timezone("UTC"),
    );
    let ops: ArrayRef = Arc::new(StringArray::from_iter(lines.iter().map(|l| l.0.as_deref())));
    Ok(Some(RecordBatch::try_from_iter([
        ("_id", text(&|i, l| format!("{}-{}-{}", l.process, l.time, id + i as u64))),
        ("op", ops),
        ("worker", text(&|_, l| l.worker.clone())),
        ("process", text(&|_, l| l.process.to_string())),
        ("time", time),
        ("stream", text(&|_, l| l.stream.to_owned())),
        ("line", text(&|_, l| l.line.clone())),
    ])?))
}

pub(crate) fn error_row(id: &str, op: &str, e: &Error) -> Result<RecordBatch> {
    let text = if let Error::Oom(m) = e { format!("MemoryError\n{m}") } else { e.to_string() };
    let mut text: Vec<_> = text.splitn(3, '\n').map(str::to_owned).collect();
    text.resize(3, String::new());
    let col = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
    let names = ["_id", "column", "error_type", "message", "traceback", "op"];
    Ok(RecordBatch::try_from_iter(
        names.into_iter().zip([id, op, &text[0], &text[1], &text[2], op].map(col)),
    )?)
}

pub(crate) fn ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    use lance::deps::datafusion::arrow::ipc::writer::StreamWriter;
    let mut w = StreamWriter::try_new(vec![], &batch.schema())?;
    (w.write(batch)?, Ok(w.into_inner()?)).1
}

pub(crate) fn hold(held: &mut Vec<RecordBatch>, batch: RecordBatch) {
    held.push(batch);
    let at = held.len() - held.iter().rev().take_while(|b| b.num_rows() < 64).count();
    if held.len() - at >= 64
        && let Ok(one) = concat_batches(&held[at].schema(), &held[at..])
    {
        held.truncate(at);
        held.push(one);
    }
}

#[cfg(test)]
#[path = "tests/records.rs"]
mod tests;

pub(crate) fn records(
    batch: &RecordBatch,
    column: &str,
    op: &str,
    failed: &[(usize, String, &Failure)],
) -> Result<Option<RecordBatch>> {
    if failed.is_empty() {
        return Ok(None);
    }
    let ids = batch.column_by_name("_id").ok_or_else(|| Error::Invalid("rows without _id".into()))?;
    let ids = take(ids, &UInt32Array::from_iter_values(failed.iter().map(|f| f.0 as u32)), None)?;
    let text = |f: &dyn Fn(&(usize, String, &Failure)) -> String| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(failed.iter().map(f)))
    };
    let time = TimestampMicrosecondArray::from(vec![micros(); failed.len()]).with_timezone("UTC");
    Ok(Some(RecordBatch::try_from_iter([
        ("_id", ids),
        ("column", text(&|_| column.to_owned())),
        ("error_type", text(&|f| f.2.texts().0.to_owned())),
        ("message", text(&|f| f.2.texts().1.to_owned())),
        ("traceback", text(&|f| f.2.texts().2.to_owned())),
        ("op", text(&|_| op.to_owned())),
        ("call", text(&|f| f.1.clone())),
        ("attempts", Arc::new(UInt32Array::from_iter_values(failed.iter().map(|f| f.2.attempts)))),
        ("time", Arc::new(time)),
    ])?))
}

pub(crate) type Flushed = (fg_model::formats::CellRun, Vec<(usize, crate::storage::Ref)>, bool);

pub(crate) struct Writer {
    cells: crate::storage::CellWriter,
    refs: std::collections::BTreeMap<fg_model::ids::FileId, (usize, Vec<(usize, crate::storage::Ref)>)>,
    left: std::collections::BTreeMap<fg_model::ids::FileId, u64>,
}

impl Writer {
    pub(crate) fn new(
        column: &str,
        op_key: Key,
        left: std::collections::BTreeMap<fg_model::ids::FileId, u64>,
    ) -> Writer {
        Writer { cells: crate::storage::CellWriter::new(column, op_key), refs: Default::default(), left }
    }

    pub(crate) fn add_rows(&mut self, f: fg_model::ids::FileId, n: u64) {
        self.left.entry(f).or_insert(n);
    }

    pub(crate) fn round(&mut self) -> Result<Vec<Flushed>> {
        Ok(self.cells.round()?.into_iter().map(|r| self.flushed(r)).collect())
    }

    fn flushed(&mut self, run: fg_model::formats::CellRun) -> Flushed {
        let (refs, whole) =
            (self.refs.remove(&run.fragment).unwrap_or_default().1, self.left.get(&run.fragment));
        (run, refs, whole == Some(&0))
    }

    pub(crate) fn push(&mut self, c: &crate::cell::Computed) -> Result<Vec<Flushed>> {
        use arrow_array::{cast::AsArray, types::UInt64Type};
        let addrs = c
            .batch
            .column_by_name(crate::cell::ADDR)
            .expect("computed rows have addresses")
            .as_primitive::<UInt64Type>();
        let values = c.batch.column_by_name(&c.column).expect("the stage's column is set");
        self.cells.value_meta =
            c.batch.schema().field_with_name(&c.column).expect("stage column").metadata().clone();
        let mut flushed = vec![];
        for cells in c.cells.chunk_by(|a, b| addrs.value(a.0) >> 32 == addrs.value(b.0) >> 32) {
            let fragment = fg_model::ids::FileId(addrs.value(cells[0].0) >> 32);
            let offsets: Vec<u32> = cells.iter().map(|c| addrs.value(c.0) as u32).collect();
            let keys: Vec<Key> = cells.iter().map(|c| c.1).collect();
            let failed: Vec<u32> = cells.iter().filter(|c| c.2).map(|c| addrs.value(c.0) as u32).collect();
            let picked_vals =
                if cells.len() == values.len() && cells.iter().enumerate().all(|(i, c)| c.0 == i) {
                    values.clone()
                } else {
                    take(values, &crate::cell::rows(&cells.iter().map(|c| c.0).collect::<Vec<_>>()), None)?
                };
            self.left
                .entry(fragment)
                .and_modify(|n| *n = n.saturating_sub((cells.len() - failed.len()) as u64));
            let (pending, refs) = self.refs.entry(fragment).or_default();
            refs.extend(cells.iter().enumerate().filter_map(|(e, c)| Some((*pending + e, c.3?))));
            *pending += cells.len();
            flushed.extend(
                self.cells.push(fragment, &offsets, &keys, &failed, picked_vals)?.map(|r| self.flushed(r)),
            );
        }
        Ok(flushed)
    }
}

pub(crate) fn sorted((mut run, mut refs, whole): Flushed) -> Result<Flushed> {
    if run.offsets.is_sorted() {
        return Ok((run, refs, whole));
    }
    let mut order: Vec<usize> = (0..run.offsets.len()).collect();
    order.sort_by_key(|i| run.offsets[*i]);
    let mut at = vec![0; order.len()];
    order.iter().enumerate().for_each(|(new, old)| at[*old] = new);
    let picked = UInt32Array::from_iter_values(order.iter().map(|i| *i as u32));
    run.values = take(&run.values, &picked, None)?;
    run.offsets = order.iter().map(|i| run.offsets[*i]).collect();
    run.keys = order.iter().map(|i| run.keys[*i]).collect();
    run.failed.sort();
    refs.iter_mut().for_each(|r| r.0 = at[r.0]);
    refs.sort_by_key(|r| r.0);
    Ok((run, refs, whole))
}

pub(crate) fn pos_col(n: usize, prefix: &[i64], start_i: i64) -> ArrayRef {
    use lance::deps::datafusion::arrow::buffer::OffsetBuffer;
    let (w, mut flat) = (prefix.len() + 1, Vec::with_capacity(n * (prefix.len() + 1)));
    for j in 0..n {
        flat.extend_from_slice(prefix);
        flat.push(start_i + j as i64);
    }
    let offsets = OffsetBuffer::new((0..=n).map(|j| (j * w) as i32).collect::<Vec<i32>>().into());
    Arc::new(arrow_array::ListArray::new(
        Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Int64, true)),
        offsets,
        Arc::new(arrow_array::Int64Array::from(flat)),
        None,
    ))
}

pub(crate) fn yield_cols(
    n: usize,
    prefix: &[i64],
    start_i: u64,
    (prev, running): (Key, [u8; 16]),
) -> Result<(ArrayRef, ArrayRef)> {
    use lance::deps::datafusion::arrow::buffer::Buffer;
    use rayon::prelude::*;
    let mut raw = vec![0u8; n * 16];
    if n >= 4096 {
        raw.par_chunks_mut(16).enumerate().for_each(|(j, dst)| {
            dst.copy_from_slice(&fg_logic::keys::yield_stamp(&prev, &running, start_i + j as u64).0);
        });
    } else {
        for (j, dst) in raw.as_chunks_mut::<16>().0.iter_mut().enumerate() {
            dst.copy_from_slice(&fg_logic::keys::yield_stamp(&prev, &running, start_i + j as u64).0);
        }
    }
    let stamps: ArrayRef =
        Arc::new(arrow_array::FixedSizeBinaryArray::try_new(16, Buffer::from_vec(raw), None)?);
    Ok((pos_col(n, prefix, start_i as i64), stamps))
}

pub(crate) fn view_stamps(n: usize, blk: i64, r0: i64) -> Result<ArrayRef> {
    use lance::deps::datafusion::arrow::buffer::Buffer;
    use rayon::prelude::*;
    let (mut raw, b0) = (vec![0u8; n * 16], blk.to_le_bytes());
    let one = |i: usize, dst: &mut [u8]| {
        dst.copy_from_slice(
            &Key::derive(fg_model::ids::Domain::Stamp, &[&b0, &(r0 + i as i64).to_le_bytes()]).0,
        );
    };
    if n >= 4096 {
        raw.par_chunks_mut(16).enumerate().for_each(|(i, dst)| one(i, dst));
    } else {
        raw.as_chunks_mut::<16>().0.iter_mut().enumerate().for_each(|(i, dst)| one(i, dst));
    }
    Ok(Arc::new(arrow_array::FixedSizeBinaryArray::try_new(16, Buffer::from_vec(raw), None)?))
}
