use super::*;
use crate::leases::tests::coordinator;
use arrow_array::{ArrayRef, Int64Array, ListArray, StringArray};
use fg_model::rpc::{Rpc, TableOptions};

fn rows(from: i64) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values([format!("r{from}")]));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values([from]));
    RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap()
}

fn index(columns: &[&str]) -> TableOptions {
    TableOptions { index: columns.iter().map(|c| c.to_string()).collect(), ..Default::default() }
}

#[tokio::test]
async fn a_bad_index_column_is_refused_at_definition() {
    let (c, _store) = coordinator().await;
    let define = |options| Rpc::Define { table: "u".into(), options };
    let err = c.control(define(index(&["nope"])), vec![rows(0)]).await.unwrap_err().to_string();
    assert!(err.contains("\"nope\"") && err.contains("index="), "{err}");
    let l: ArrayRef =
        Arc::new(ListArray::from_iter_primitive::<arrow_array::types::Int64Type, _, _>([Some(vec![Some(
            1,
        )])]));
    let listed = RecordBatch::try_from_iter([("_id", rows(0).column(0).clone()), ("l", l)]).unwrap();
    let err = c.control(define(index(&["l"])), vec![listed]).await.unwrap_err().to_string();
    assert!(err.contains("\"l\"") && err.contains("List"), "the column and its type are named: {err}");
    c.control(define(index(&["x"])), vec![rows(0)]).await.unwrap();
    let u = c.0.catalog.tables().await.unwrap().into_iter().find(|t| t.name == "u").unwrap();
    assert_eq!(u.index_cols, "[\"x\"]");
}

/// The system leases waiting for a node (the test has none).
fn system_leases(c: &crate::Coordinator) -> Vec<Lease> {
    let fleet = c.0.fleet.lock().unwrap();
    let waiting = fleet.waiting.iter().flatten();
    waiting.filter(|l| matches!(l.work, Work::System(_))).cloned().collect()
}

#[tokio::test]
async fn small_fragments_get_one_compaction_and_a_failed_one_is_not_retried() {
    let (c, _store) = coordinator().await;
    for i in 0..8 {
        c.control(Rpc::Append { table: "t".into() }, vec![rows(10 + i)]).await.unwrap();
    }
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    // The append that makes the 8th fragment leases it; later checks add no second one.
    c.0.maintain([t].into()).await;
    let leases = system_leases(&c);
    let [lease] = &leases[..] else { panic!("one compaction: {leases:?}") };
    let Work::System(SystemOp::Compact { fragments }) = &lease.work else { panic!() };
    assert_eq!(fragments.len(), AT, "leased by the edit that made {AT} fragments");
    assert!(lease.env.workers.is_empty(), "no workers: it takes no user capacity");
    // That compaction failed: the table gets no other on its own.
    c.0.fleet.lock().unwrap().waiting.clear();
    let mut job = c.0.catalog.job(lease.job).await.unwrap().unwrap();
    job.status = JobState::Failed;
    c.0.catalog.put_job(&job).await.unwrap();
    c.0.maintain([t].into()).await;
    assert!(system_leases(&c).is_empty(), "a failed compaction is not retried every round");
}
