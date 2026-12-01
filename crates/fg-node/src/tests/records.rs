use super::*;
use arrow_array::Int64Array;
use fg_logic::ir::OpSpec;
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::Arc;

fn constant(value: ArrayRef) -> Param {
    let batch = RecordBatch::try_from_iter([("v", value)]).unwrap();
    let hex = crate::bucket::ipc(&batch).unwrap().iter().map(|b| format!("{b:02x}")).collect();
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
    let call = |attempt, ok| CallRecord { key: Key([9; 16]), attempt, rows: (4, 4), at: (10, 20), ok };
    let got = calls(&op, &args, &[call(1, false), call(2, true)])?.expect("two records");
    let text = |c: &str, i| array_value_to_string(got.column_by_name(c).unwrap(), i).unwrap();
    assert_eq!((text("op", 0), text("op_key", 0)), ("scaled".into(), Key([7; 16]).to_string()));
    assert_eq!((text("status", 0), text("status", 1)), ("failed".into(), "ok".into()));
    assert_eq!(
        (text("attempt", 1), text("rows_in", 1), text("rows_out", 0)),
        ("2".into(), "4".into(), "0".into())
    );
    assert_ne!(text("_id", 0), text("_id", 1), "each attempt is its own record");
    assert_eq!(text("args", 0), "{k: 3}", "constants only, decoded once as text");
    let stored =
        fg_store::system::dataset_rows(fg_store::system::CALLS, &got, fg_model::ids::JobId(5), (1, 0))?;
    assert_eq!(stored.num_rows(), 2);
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
    let call = CallRecord { key: Key([9; 16]), attempt: 1, rows: (1, 1), at: (10, 20), ok: true };
    let got = calls(op, &args, &[call])?.expect("one record");
    let text = array_value_to_string(got.column_by_name("args").unwrap(), 0).unwrap();
    assert_eq!(text, "{k: secret:api}", "the record names the secret, not its value");
    Ok(())
}

#[test]
fn a_cells_log_lines_become_fg_logs_rows_by_op_and_wait_for_both_end_marks() -> Result<()> {
    use crate::procs::{LogLine, Shared};
    let line = |call: &str, stream, text: &str| LogLine {
        call: Some(call.into()),
        worker: "w".into(),
        process: 7,
        time: 10,
        stream,
        line: text.into(),
    };
    let shared = Shared::default();
    for l in [line("K", "stdout", "hi"), line("other", "stdout", "not ours"), line("K", "end", "")] {
        shared.log(l);
    }
    let op = OpSpec::new("loud", Key([7; 16]), "python", "m:loud");
    let call = CallRecord { key: Key([9; 16]), attempt: 1, rows: (1, 1), at: (10, 20), ok: true };
    let key = Key([9; 16]).to_string();
    shared.log(line(&key, "stderr", "oops"));
    shared.log(line(&key, "end", ""));
    let mut logs = Logs::default();
    logs.expect(&calls(&op, &CallArgs(vec![]), &[call])?.expect("one record"))?;
    let got = logs.take(&shared)?.expect("our line");
    let text = |c: &str, i| array_value_to_string(got.column_by_name(c).unwrap(), i).unwrap();
    assert_eq!(got.num_rows(), 1, "only the lines of this driver's calls, never the end marks");
    assert_eq!(
        (text("op", 0), text("stream", 0), text("line", 0), text("process", 0)),
        ("loud".into(), "stderr".into(), "oops".into(), "7".into())
    );
    assert!(!logs.done(), "one of its two streams has not ended yet");
    shared.log(line(&key, "end", ""));
    assert!(logs.take(&shared)?.is_none() && logs.done());
    assert_eq!(shared.logs.lock().unwrap().len(), 3, "other calls' lines stay for their drivers");
    fg_store::system::dataset_rows(fg_store::system::LOGS, &got, fg_model::ids::JobId(5), (1, 0))?;
    Ok(())
}
