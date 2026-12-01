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
