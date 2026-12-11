use super::*;
use crate::leases::tests::coordinator;
use arrow_array::{ArrayRef, Int64Array, ListArray, StringArray};
use fg_model::ids::GenId;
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
    let define = |options| Rpc::Append { source_id: "u".into(), options, replace: true };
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
        // The plain control path: no edit schedules on its own, so only `maintain` below does.
        crate::control::control(
            &c.0,
            Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows(10 + i)],
        )
        .await
        .unwrap();
    }
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    // Two concurrent checks lease it once.
    tokio::join!(c.0.maintain([t].into()), c.0.maintain([t].into()));
    let leases = system_leases(&c);
    let [lease] = &leases[..] else { panic!("one compaction: {leases:?}") };
    let Work::System(SystemOp::Compact { fragments }) = &lease.work else { panic!() };
    assert!(fragments.len() >= AT, "one group of every small fragment: {fragments:?}");
    assert!(lease.env.workers.is_empty(), "no workers: it takes no user capacity");
    // That compaction failed: the table gets no other on its own.
    c.0.fleet.lock().unwrap().waiting.clear();
    let mut job = c.0.catalog.job(lease.job).await.unwrap().unwrap();
    job.status = JobState::Failed;
    c.0.catalog.put(std::slice::from_ref(&job)).await.unwrap();
    c.0.maintain([t].into()).await;
    assert!(system_leases(&c).is_empty(), "a failed compaction is not retried every round");
}

#[tokio::test]
async fn a_compaction_yields_to_a_user_lease_granted_over_its_fragments() {
    use crate::leases::tests::{hello, lease, node};
    let (c, _store) = coordinator().await;
    for i in 0..8 {
        crate::control::control(
            &c.0,
            Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
            vec![rows(10 + i)],
        )
        .await
        .unwrap();
    }
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let n = node(&c).await;
    let _beat = hello(&n, "a", true).await;
    c.0.maintain([t].into()).await;
    let (_s, compaction) = lease(&n).await;
    let Work::System(SystemOp::Compact { fragments }) = &compaction.work else { panic!("{compaction:?}") };
    let gens = [(compaction.generation, t)];
    assert!(c.0.yields(&gens).await.is_empty(), "alone, it commits");
    // A job still planning (it claims a column of t, with no lease yet) may lease any fragment.
    c.0.claims.lock().unwrap().insert((t, "y".into()), (JobId(50), fg_model::ids::Key::default()));
    assert_eq!(c.0.yields(&gens).await, [compaction.job], "it yields to a job still planning");
    c.0.claims.lock().unwrap().clear();
    // A user lease over one of its fragments, granted while it runs.
    let mut user = Lease::new(JobId(99), GenId(999), t, Work::Graph(vec![]), 0..0);
    user.region.fragments = Some(vec![fragments[0]]);
    c.0.grant_group(vec![user]).await;
    let _user = lease(&n).await;
    assert_eq!(c.0.yields(&gens).await, [compaction.job], "it yields: its parts are dropped");
    // Cancelled, not failed: once the user lease ends, the table is compacted again.
    c.0.stop(compaction.job, crate::jobs::Event::Cancel).await;
    c.0.release(compaction.generation).await;
    c.0.release(GenId(999)).await;
    c.0.maintain([t].into()).await;
    let (_s, again) = lease(&n).await;
    assert!(matches!(again.work, Work::System(_)) && again.job != compaction.job, "{again:?}");
    // An edit since it read may void rows of its fragments, which it would bring back: it yields.
    let gens = [(again.generation, t)];
    assert!(c.0.yields(&gens).await.is_empty());
    crate::control::control(
        &c.0,
        Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        vec![rows(30)],
    )
    .await
    .unwrap();
    assert!(c.0.yields(&gens).await.is_empty(), "an append voids none of its rows: it commits");
    crate::control::control(&c.0, Rpc::Delete { source_id: "t".into(), ids: vec!["r10".into()] }, vec![])
        .await
        .unwrap();
    assert_eq!(c.0.yields(&gens).await, [again.job], "an edit since its head");
}

#[tokio::test]
async fn a_per_row_lease_computes_only_the_fragments_its_columns_lack() {
    use fg_model::record::Coverage;
    let (c, _store) = coordinator().await;
    crate::control::control(
        &c.0,
        Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false },
        vec![rows(10)],
    )
    .await
    .unwrap();
    let cat = &c.0.catalog;
    let t = cat.table_id("t").await.unwrap().unwrap();
    let head = cat.head(t).await.unwrap().unwrap();
    let (mut graph, op_key) = (fg_logic::ir::GraphSpec::default(), fg_model::ids::Key([7; 16]));
    graph.column("t", "y", &fg_logic::ir::OpSpec::new("f", op_key, "python", "m:f"), &["x"]);
    let (selection, heads, views) = Default::default();
    let plan = facts::Plan { graph, selection, heads, views, overlay_keeps: Default::default() };
    let (names, run) = ([Name::Column { table: "t".into(), column: "y".into() }], RunOptions::default());
    let files = cat.files(t, head).await.unwrap();
    let all: Vec<FileId> = files.iter().map(|f| f.id).collect();
    assert_eq!(all.len(), 2);
    assert_eq!(c.0.computes(&plan, (t, &names[..]), head, &run).await.unwrap(), all, "none is covered");
    let read = crate::options::read_at(&plan, &names).unwrap();
    let (column_name, recipe) = read[0].clone();
    let files_read = crate::gc::keep::reads(&column_name, all[0], &[], &files);
    let (fragment, sample) = (all[0], None);
    let row = Coverage { table_id: t, fragment, column_name, op_key, files_read, sample, recipe };
    cat.put(&[row]).await.unwrap();
    let left = c.0.computes(&plan, (t, &names[..]), head, &run).await.unwrap();
    assert_eq!(left, all[1..], "a covered fragment is not held: a compaction may rewrite it meanwhile");
}

#[tokio::test]
async fn a_job_computing_cells_a_running_job_computes_waits_for_it() {
    let (c, _store) = coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let y = |k: u8| {
        let (key, args) = (fg_model::ids::Key([k; 16]), fg_model::record::Args(vec!["x".into()]));
        let recipes = vec![("y".to_string(), key, key, args)];
        [Target { table: "t".into(), t, names: vec![], recipes, also: vec![] }]
    };
    let (a, b) = (JobId(1), JobId(2));
    assert_eq!(c.0.claim(a, &y(1), true).unwrap(), None, "the first job claims y");
    assert_eq!(c.0.claim(b, &y(1), true).unwrap(), Some(a), "the same code waits for it");
    assert_eq!(c.0.claims.lock().unwrap()[&(t, "y".to_string())].0, a, "and claims nothing");
    let other = c.0.claim(b, &y(2), true);
    assert_eq!(other.unwrap(), None, "in VE, a distinct op/edge key never raises RecipeConflict");
    // A job that follows its input never ends: the same code runs beside it.
    let mut follow = Lease::new(a, GenId(7), t, Work::Graph(vec![]), 0..0);
    follow.options.follow = true;
    c.0.fleet.lock().unwrap().waiting.push_back(vec![follow]);
    assert_eq!(c.0.claim(b, &y(1), true).unwrap(), None);
}
