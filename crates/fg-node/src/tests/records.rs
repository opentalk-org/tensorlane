use super::logs as logs_batch;
use super::*;
use arrow_array::Int64Array;
use fg_logic::ir::OpSpec;
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::Arc;

fn constant(value: ArrayRef) -> Param {
    let batch = RecordBatch::try_from_iter([("v", value)]).unwrap();
    let hex = crate::records::ipc(&batch).unwrap().iter().map(|b| format!("{b:02x}")).collect();
    Param::Constant { hash: Key([1; 16]), value: hex }
}

#[test]
fn call_records_carry_op_key_status_and_constant_args() -> Result<()> {
    let params = vec![
        ("x".to_owned(), Param::Column { column: "x".into(), fields: vec![] }),
        ("k".to_owned(), constant(Arc::new(Int64Array::from(vec![3])))),
    ];
    let args = CallArgs::of(&params);
    let op = OpSpec::new("scaled", Key([7; 16]), "python", "m:scaled");
    let stats = |ok: bool| {
        ok.then_some(fg_model::wire::CallStats {
            worker_s: 0.5,
            gpu_seconds: 0.25,
            blob_s: 0.125,
            peak_ram_bytes: Some(512 << 20),
            peak_vram_bytes: Some(1024 << 20),
        })
    };
    let call = |attempt, ok| CallRecord {
        key: Key([9; 16]),
        attempt,
        rows: (4, 4),
        at: (10, 20),
        ok,
        stats: stats(ok),
        cached: 0,
    };
    let got = calls(&op, &args, &[call(1, false), call(2, true)])?.expect("two records");
    let text = |c: &str, i| array_value_to_string(got.column_by_name(c).unwrap(), i).unwrap();
    assert_eq!((text("op", 0), text("op_key", 0)), ("scaled".into(), Key([7; 16]).to_string()));
    assert_eq!((text("status", 0), text("status", 1)), ("failed".into(), "succeeded".into()));
    assert_eq!(
        (text("attempt", 1), text("rows_in", 1), text("rows_out", 0)),
        ("2".into(), "4".into(), "0".into())
    );
    assert_ne!(text("_id", 0), text("_id", 1), "each attempt is its own record");
    assert_eq!(text("args", 0), "{k: 3}", "constants only, decoded once as text");
    let measured = (text("worker_s", 1), text("gpu_seconds", 1), text("blob_s", 1), text("gpu_seconds", 0));
    let want = ("0.5".into(), "0.25".into(), "0.125".into(), "".into());
    assert_eq!(measured, want, "the worker's Stats, none for a failure");
    assert_eq!(
        (text("peak_ram_bytes", 1), text("peak_vram_bytes", 1), text("peak_ram_bytes", 0)),
        ((512u64 << 20).to_string(), (1024u64 << 20).to_string(), "".into())
    );
    let stored =
        fg_store::system::dataset_rows(fg_store::system::CALLS, &got, fg_model::ids::JobId(5), (1, 0))?;
    assert_eq!(stored.num_rows(), 2);
    assert_eq!(text("rows_cached", 1), "0", "a worker call answers from no cache");
    let hits = calls(&op, &args, &[CallRecord { cached: 4, ..call(1, true) }])?.expect("one record");
    let text = |c: &str| array_value_to_string(hits.column_by_name(c).unwrap(), 0).unwrap();
    assert_eq!((text("status"), text("rows_cached")), ("cached".into(), "4".into()), "a batch's hits");
    assert!(calls(&op, &args, &[])?.is_none());
    Ok(())
}

#[test]
fn an_opened_secret_is_a_constant_its_call_records_name_but_never_show() -> Result<()> {
    use fg_logic::ir::{GraphSpec, Name, Node, Store};
    let mut op = OpSpec::new("sealed", Key([7; 16]), "python", "m:sealed");
    op.init.insert("token".into(), Param::Secret("api".into()));
    let params = [("s".to_owned(), Param::List(vec![Param::Secret("api".into())]))].into();
    let node = Node::Column { op, params, constants: Key([2; 16]), store: Store::Stored };
    let mut graph = GraphSpec::default();
    graph.nodes.insert(Name::Column { table: "t".into(), column: "s".into() }, node);
    let missing = crate::calls::open_secrets(&mut graph.clone(), &[]).unwrap_err().to_string();
    assert!(missing.contains("\"api\" is not set"), "{missing}");
    crate::calls::open_secrets(&mut graph, &[("api".into(), "hunter2".into())])?;
    let Some(Node::Column { op, params, .. }) = graph.nodes.values().next() else { panic!("a column node") };
    let Param::List(items) = &params["s"] else { panic!("the list stays") };
    for p in [&items[0], &op.init["token"]] {
        let Param::Constant { value, .. } = p else { panic!("opened: {p:?}") };
        let (meta, array) = crate::stamp::constant(value).unwrap();
        assert_eq!(
            (meta[SECRET].as_str(), array_value_to_string(&array, 0).unwrap()),
            ("api", "hunter2".into())
        );
    }
    let args = CallArgs::of(&[("k".to_owned(), op.init["token"].clone())]);
    let (key, rows, at, stats) = (Key([9; 16]), (1, 1), (10, 20), None);
    let call = CallRecord { key, attempt: 1, rows, at, ok: true, stats, cached: 0 };
    let got = calls(op, &args, &[call])?.expect("one record");
    let text = array_value_to_string(got.column_by_name("args").unwrap(), 0).unwrap();
    assert_eq!(text, "{k: secret:api}", "the record names the secret, not its value");
    Ok(())
}

#[tokio::test]
async fn a_leases_output_lines_become_fg_logs_rows_inside_calls_by_op() -> Result<()> {
    use crate::tmpdir::{LeaseLogs, WorkerOut};
    let line = |call: Option<&str>, stream, text: &str| LogLine {
        call: call.map(String::from),
        worker: "w".into(),
        process: 7,
        time: 10,
        stream,
        line: text.into(),
    };
    let (logs, out) = (Arc::new(LeaseLogs::default()), WorkerOut::default());
    out.line(line(None, "stdout", "booting")); // before any stage holds the worker
    out.own((logs.clone(), "loud".into()));
    logs.called("K".into());
    for l in [line(Some("K"), "stderr", "oops"), line(Some("K"), "end", ""), line(None, "stdout", "idle")] {
        out.line(l);
    }
    let wait = std::time::Duration::from_millis(20);
    assert!(
        tokio::time::timeout(wait * 10, logs.settle(wait)).await.is_ok(),
        "a missing end waits at most `wait`"
    );
    out.line(line(Some("K"), "end", ""));
    tokio::time::timeout(wait, logs.settle(std::time::Duration::from_secs(60)))
        .await
        .expect("both ends seen");
    let (lines, dropped) = logs.take();
    let got = logs_batch(lines, dropped)?.expect("three lines");
    let text = |c: &str, i| array_value_to_string(got.column_by_name(c).unwrap(), i).unwrap();
    let rows: Vec<_> =
        (0..got.num_rows()).map(|i| (text("op", i), text("line", i), text("process", i))).collect();
    let row = |op: &str, l: &str| (op.to_owned(), l.to_owned(), "7".to_owned());
    assert_eq!(rows, [row("", "booting"), row("loud", "oops"), row("", "idle")], "outside a call: no op");
    fg_store::system::dataset_rows(fg_store::system::LOGS, &got, fg_model::ids::JobId(5), (1, 0))?;
    let next = Arc::new(LeaseLogs::default());
    out.line(line(Some("K"), "stdout", "late")); // after the reply, before another stage holds it
    out.own((next.clone(), "other".into()));
    out.line(line(None, "stdout", "next"));
    assert_eq!(logs.take().0.len(), 1, "a call's late lines stay its lease's");
    assert_eq!(next.take().0.len(), 1, "the next stage's lines are its own");
    Ok(())
}

#[test]
fn a_calls_failure_row_names_its_op() -> Result<()> {
    let row = error_row("k", "explode", &Error::Failed("KeyError\n'x'\nTraceback".into()))?;
    let text = |c: &str| array_value_to_string(row.column_by_name(c).unwrap(), 0).unwrap();
    assert_eq!(
        (text("op"), text("error_type"), text("message")),
        ("explode".into(), "KeyError".into(), "'x'".into())
    );
    let oom = error_row("k", "oom", &Error::Oom("too big".into()))?; // twice in one link
    let text = |c: &str| array_value_to_string(oom.column_by_name(c).unwrap(), 0).unwrap();
    assert_eq!((text("error_type"), text("message")), ("MemoryError".into(), "too big".into()));
    Ok(())
}

#[tokio::test]
async fn a_blob_value_constant_opens_to_the_value_through_its_field_path() {
    use arrow_array::{FixedSizeBinaryArray, StringArray, StructArray, cast::AsArray, types::Int64Type};
    use arrow_schema::{DataType, Field, Schema};
    let s = fg_testkit::TempStore::default();
    let store = fg_store::objstore::Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    // The stored value: one row of `value: struct<n: int64>`, as IPC in a blob.
    let n: ArrayRef = Arc::new(Int64Array::from(vec![21]));
    let value = StructArray::from(vec![(Arc::new(Field::new("n", DataType::Int64, false)), n)]);
    let bytes =
        crate::records::ipc(&RecordBatch::try_from_iter([("value", Arc::new(value) as ArrayRef)]).unwrap())
            .unwrap();
    let (hash, len) = (fg_store::blobs::hash(&bytes), bytes.len() as u64);
    let mut pack = fg_store::blobs::PackWriter::new(fg_model::ids::FileId(1));
    pack.push(fg_store::blobs::key(&hash).unwrap(), bytes.into());
    pack.finish(&store).await.unwrap();
    let at =
        fg_model::formats::blob_at(fg_model::formats::Span { pack: fg_model::ids::FileId(1), off: 0, len });
    // Its address, as the coordinator puts it in the lease (`values::put`).
    let text = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
    let at = Arc::new(FixedSizeBinaryArray::try_from_iter([at].into_iter()).unwrap()) as ArrayRef;
    let blob =
        StructArray::try_from(vec![("hash", text(&hash)), ("name", text("total")), ("at", at)]).unwrap();
    let meta = [(fg_model::formats::VALUE.to_owned(), r#"["n"]"#.to_owned())].into();
    let field = Field::new("value", arrow_array::Array::data_type(&blob).clone(), false).with_metadata(meta);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(blob)]).unwrap();
    let hex: String = crate::records::ipc(&batch).unwrap().iter().map(|b| format!("{b:02x}")).collect();
    let mut graph = fg_logic::ir::GraphSpec::default();
    graph.column("t", "z", &OpSpec::new("add", Key([2; 16]), "python", "m:add"), &["x"]);
    let z = fg_logic::ir::Name::Column { table: "t".into(), column: "z".into() };
    let Some(fg_logic::ir::Node::Column { params, .. }) = graph.nodes.get_mut(&z) else { unreachable!() };
    params.insert("v".into(), Param::List(vec![Param::Constant { hash: Key([9; 16]), value: hex }]));
    crate::records::open_values(&store, &mut graph).await.unwrap();
    let Some(fg_logic::ir::Node::Column { params, .. }) = graph.nodes.get(&z) else { unreachable!() };
    let Param::List(ps) = &params["v"] else { panic!() };
    let Param::Constant { hash, value } = &ps[0] else { panic!("{ps:?}") };
    let (meta, array) = crate::stamp::constant(value).unwrap();
    assert_eq!(
        (*hash, array.as_primitive::<Int64Type>().value(0)),
        (Key([9; 16]), 21),
        "the value's field n"
    );
    assert!(!meta.contains_key(fg_model::formats::VALUE), "opened once");
}

#[test]
fn held_one_row_batches_become_one_batch_per_64_in_order() {
    use arrow_array::{cast::AsArray, types::Int64Type};
    let row = |i: i64| RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![i])) as ArrayRef)]);
    let mut held = vec![];
    (0..200).for_each(|i| hold(&mut held, row(i).unwrap()));
    let sizes: Vec<usize> = held.iter().map(|b| b.num_rows()).collect();
    assert_eq!(sizes, [vec![64; 3], vec![1; 8]].concat(), "the 8 newest wait for a run of 64");
    let all = concat_batches(&held[0].schema(), &held).unwrap();
    assert_eq!(all.column(0).as_primitive::<Int64Type>().values().to_vec(), (0..200).collect::<Vec<i64>>());
}
