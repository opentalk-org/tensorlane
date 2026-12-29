//! `KEEP`, `REFRESH` and `UNREFRESH`, and loops.
use tl_engine::Engine;
use tl_tables::{EditOp, Tables};
use tl_types::RunStatus;

use crate::rig::{OPS, Rig, caller, compile, compile_with, integers, target};

const SOURCE: &str = "external numbers: { x: int }
let a = double(numbers.x)
let b = inc(a.value)
";

async fn filled(rig: &Rig) -> tl_graph::Compilation {
    let source = compile(&rig.engine, SOURCE);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1, 2, 3]).await;
    rig.run(&source).await;
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5, 7]);
    rig.calls.take("double");
    rig.calls.take("inc");
    source
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_repeats_selected_rows_and_can_be_undone() {
    let rig = Rig::new();
    let source = filled(&rig).await;
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    // Equal inputs keep their results until somebody asks.
    assert_eq!(rig.run(&source).await.dispatched_units, 0);

    let refresh = "REFRESH a.tlane:a WHERE value = 4";
    let outcome = rig.submit(&source, Some(refresh)).await.unwrap();
    assert_eq!(outcome.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [2]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 20, 6]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 21, 7]);
    // The refreshed rows stay without the statement.
    assert_eq!(rig.run(&source).await.dispatched_units, 0);

    let undo = rig.submit(&source, Some("UNREFRESH a.tlane:a")).await.unwrap();
    assert_eq!(undo.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [0; 0]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5, 7]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_whole_refresh_repeats_every_call() {
    let rig = Rig::new();
    let source = filled(&rig).await;
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    rig.submit(&source, Some("REFRESH a.tlane:a")).await.unwrap();
    assert_eq!(rig.calls.take("double"), [1, 2, 3]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [10, 20, 30]);
    rig.submit(&source, Some("UNREFRESH a.tlane:a")).await.unwrap();
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn kept_code_continues_the_results_of_the_old_one() {
    let rig = Rig::new();
    filled(&rig).await;
    let changed = compile_with(&rig.engine, SOURCE, &OPS.replace("x * 2", "x + x"));
    let outcome = rig.submit(&changed, Some("KEEP a.tlane:a")).await.unwrap();
    assert_eq!(outcome.status, RunStatus::Succeeded);
    assert_eq!(outcome.dispatched_units, 0);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6]);
    let kept = "SELECT keeps FROM ops WHERE current AND keeps IS NOT NULL";
    assert_eq!(rig.texts(kept).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loop_stops_by_itself_and_leaves_its_iterations() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let start = [5]
let (current, state) = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = double(current.value)
  return (current, state)
}
let after = inc(current.value)
",
    );
    let outcome = rig.run(&source).await;
    assert_eq!(outcome.status, RunStatus::Succeeded);
    // 5, then 5 + 10, then 5 + 30.
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:current\"").await, [35]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:after\"").await, [36]);
    let stores = rig.engine.stores();
    let id = outcome.commit.clone().unwrap();
    let commit = tl_tables::Tables::read_commit(&stores.tables(), 0, &id).await.unwrap().unwrap();
    let rounds = commit.loop_checkpoints.values().next().unwrap();
    assert_eq!(rounds.iter().map(|round| round.iter).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(rounds.iter().map(|round| round.stopped).collect::<Vec<_>>(), [false, false, true]);
    let warm = rig.run(&source).await;
    assert_eq!((warm.commit, warm.dispatched_units), (outcome.commit, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_with_equal_values_reaches_nothing_else() {
    let rig = Rig::new();
    let source = filled(&rig).await;
    rig.submit(&source, Some("REFRESH a.tlane:a WHERE value = 4")).await.unwrap();
    assert_eq!((rig.calls.take("double"), rig.calls.take("inc")), (vec![2], vec![]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undo_brings_back_only_the_rows_that_it_names() {
    let rig = Rig::new();
    let source = filled(&rig).await;
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    rig.submit(&source, Some("REFRESH a.tlane:a")).await.unwrap();
    rig.calls.take("double");
    rig.calls.take("inc");
    let undo = rig.submit(&source, Some("UNREFRESH a.tlane:a WHERE value = 20")).await.unwrap();
    assert_eq!(undo.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), Vec::<i64>::new());
    // Under load `inc(4)` from `filled` may cross `ValueMode::Auto`'s threshold and hit value reuse.
    let inc = rig.calls.take("inc");
    assert!(inc.is_empty() || inc == [4], "only the undone row may run, got {inc:?}");
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [10, 4, 30]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [11, 5, 31]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_after_a_delete_changes_the_rows_that_readers_see() {
    let rig = Rig::new();
    let source = compile(&rig.engine, &SOURCE.replace("x: int", "key x: int"));
    rig.run(&source).await;
    let numbers = target(&source, "numbers");
    rig.append(&numbers, 1..=5).await;
    rig.run(&source).await;
    let delete = EditOp::DeleteKeys { key_col: "x".into(), keys: vec!["1".into(), "3".into()] };
    rig.engine.edit(&caller(), "main", &integers(&numbers), &[delete]).await.unwrap();
    rig.run(&source).await;
    rig.calls.take("double");
    rig.calls.take("inc");

    rig.calls.set("double", |x| Ok(vec![x * 10]));
    rig.submit(&source, Some("REFRESH a.tlane:a WHERE value = 8")).await.unwrap();
    assert_eq!((rig.calls.take("double"), rig.calls.take("inc")), (vec![4], vec![40]));
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [4, 40, 10]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [5, 41, 11]);
    rig.submit(&source, Some("UNREFRESH a.tlane:a")).await.unwrap();
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [4, 8, 10]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_reaches_the_calls_behind_a_spread() {
    let rig = Rig::new();
    let source = "external numbers: { x: int }
let same = picky(numbers.x)
let twice = double(numbers.x)
let both = [...same, ...twice]
let next = inc(both.value)
let sum = total(next.value group all)
";
    let source = compile(&rig.engine, source);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1, 2, 3]).await;
    rig.run(&source).await;
    rig.calls.take("inc");
    // 2, 3, 4 and then 3, 5, 7.
    for (filter, repeated) in [("value = 4", [3]), ("_pos = 3", [2]), ("_pos >= 4 AND value < 6", [4])] {
        let refresh = format!("REFRESH a.tlane:next WHERE {filter}");
        let outcome = rig.submit(&source, Some(&refresh)).await.unwrap();
        assert_eq!(outcome.status, RunStatus::Succeeded, "{filter}");
        assert_eq!(rig.calls.take("inc"), repeated, "{filter}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_of_a_single_call_asks_for_its_result() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "let numbers = [1, 2, 3]\nlet sum = total(numbers.value group all)\n");
    rig.run(&source).await;
    let units = async |filter: &str| {
        let refresh = format!("REFRESH a.tlane:sum WHERE {filter}");
        let outcome = rig.submit(&source, Some(&refresh)).await.unwrap();
        (outcome.status, outcome.dispatched_units)
    };
    assert_eq!(units("value > 100").await, (RunStatus::Succeeded, 0));
    assert_eq!(units("value = 6").await, (RunStatus::Succeeded, 1));
    assert_eq!(units("missing = 6").await, (RunStatus::Failed, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_output_of_a_loop_can_be_read_by_its_name() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let start = [5]
let out = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = double(current.value)
  return (current, state)
}
",
    );
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    // The last iteration still adds its result to the state.
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:out.current\"").await, [35]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:out.state\" ORDER BY _pos").await, [5, 70]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_computes_some_rows_leaves_the_others_in_place() {
    let rig = Rig::new();
    let source = "external numbers: { x: int }\nlet a = sql`SELECT x * 2 AS value FROM ${numbers}`\n";
    let source = compile(&rig.engine, source);
    rig.run(&source).await;
    for (more, expected) in [(vec![1, 2, 3], vec![2, 4, 6]), (vec![4, 5], vec![2, 4, 6, 8, 10])] {
        rig.append(&target(&source, "numbers"), more).await;
        assert_eq!(rig.run(&source).await.dispatched_units, 1);
        assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, expected);
    }
    // The planner cannot tell which calls such a statement means.
    let refused = rig.submit(&source, Some("REFRESH a.tlane:a WHERE value = 6")).await.unwrap_err();
    assert!(refused.to_string().contains("REFRESH the whole table"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undo_behind_a_temporary_table_needs_none_of_its_rows() {
    let rig = Rig::new();
    let source = "external numbers: { x: int }
temp let live = picky(numbers.x)
let a = double(live.value)
";
    let source = compile(&rig.engine, source);
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), [1, 2, 3]).await;
    rig.run(&source).await;
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    rig.submit(&source, Some("REFRESH a.tlane:a")).await.unwrap();
    let values = "SELECT value FROM \"a.tlane:a\" ORDER BY _pos";
    assert_eq!(rig.ints(values).await, [10, 20, 30]);
    rig.calls.take("picky");
    rig.calls.take("double");
    for (undo, expected) in [
        ("UNREFRESH a.tlane:a WHERE value = 20", [10, 4, 30]),
        ("UNREFRESH a.tlane:a WHERE value > 1000", [10, 4, 30]),
        ("UNREFRESH a.tlane:a WHERE _pos <> 1", [2, 4, 6]),
    ] {
        let outcome = rig.submit(&source, Some(undo)).await.unwrap();
        assert_eq!(outcome.status, RunStatus::Succeeded, "{undo}");
        assert_eq!(rig.ints(values).await, expected, "{undo}");
    }
    assert_eq!((rig.calls.take("picky"), rig.calls.take("double")), (vec![], vec![]));
    // The rows of a REFRESH need their temporary input, which nobody computes for some of them only.
    let head = rig.head().await;
    for selected in
        ["REFRESH a.tlane:a WHERE _pos = 0", "UNREFRESH a.tlane:a; REFRESH a.tlane:a WHERE _pos = 0"]
    {
        let refused = rig.submit(&source, Some(selected)).await.unwrap_err();
        assert!(refused.to_string().contains("is temporary"), "{selected}: {refused}");
    }
    assert_eq!((rig.head().await, rig.calls.take("picky")), (head, vec![]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undo_of_what_was_never_refreshed_changes_nothing() {
    let rig = Rig::new();
    let source = filled(&rig).await;
    let undo = rig.submit(&source, Some("UNREFRESH a.tlane:a WHERE value = 4")).await.unwrap();
    assert_eq!(undo.status, RunStatus::Succeeded);
    let values = "SELECT value FROM \"a.tlane:a\" ORDER BY _pos";
    assert_eq!(rig.ints(values).await, [2, 4, 6]);
    let head = rig.head().await.unwrap();
    let tables = rig.engine.stores().tables();
    let commit = tables.read_commit(0, &head).await.unwrap().unwrap();
    let meta = tables.commit_meta(&commit).await.unwrap().unwrap();
    let node = &meta.nodes[&target(&source, "a").node];
    assert!(node.original.is_none() && !node.result.proof.overrides);
    // The rest still follows its input row by row.
    rig.calls.take("double");
    rig.append(&target(&source, "numbers"), [4]).await;
    rig.run(&source).await;
    assert_eq!(rig.calls.take("double"), [4]);
    assert_eq!(rig.ints(values).await, [2, 4, 6, 8]);
}
