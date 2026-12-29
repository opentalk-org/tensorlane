//! Failed runs, what they leave, and retries that continue them.
use std::sync::Arc;

use tl_core::{Error, Map};
use tl_engine::{Engine, RetryRequest};
use tl_plan::{CostHistory, Pricing};
use tl_refs::RefKeys;
use tl_run::{CostPricing, CostSample};
use tl_tables::{Tables, decode_cbor};
use tl_types::{FailedRunRecord, RunStatus};

use crate::rig::{Rig, caller, compile, soon, target};
use crate::worker::has_python;

const SOURCE: &str = "external numbers: { x: int }
let good = double(numbers.x)
let a = strict(numbers.x)
let b = inc(a.value)
";

fn retry(run_id: &str, only_errors: bool, filter: Option<&str>) -> RetryRequest {
    RetryRequest {
        caller: caller(),
        branch: "main".into(),
        run_id: run_id.into(),
        only_errors,
        filter: filter.map(str::to_owned),
        new_run: None,
        secrets: Default::default(),
    }
}

async fn failed(rig: &Rig) -> (tl_graph::Compilation, String) {
    let source = compile(&rig.engine, SOURCE);
    rig.refuse("");
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), 1..=5).await;
    let head = rig.head().await;
    rig.refuse("2 4");
    let outcome = rig.run(&source).await;
    assert_eq!(outcome.status, RunStatus::Partial);
    assert!(outcome.commit.is_none() && outcome.failed_commit.is_some());
    assert_eq!(rig.head().await, head, "a failure does not move the branch");
    (source, outcome.run_id)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_computes_only_what_is_missing() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let (source, run_id) = failed(&rig).await;
    let state = rig.engine.stores().refs().get(&RefKeys::failed(&run_id)).await.unwrap();
    let record: FailedRunRecord = decode_cbor(&state.body.unwrap()).unwrap();
    assert_eq!(record.failed_nodes, [target(&source, "a").node]);
    assert_eq!(record.failed_parents[&target(&source, "a").node], [1, 3]);
    let partial = rig.engine.stores().tables().read_commit(0, &record.partial_commit).await.unwrap().unwrap();
    assert!(partial.tables.contains_key(&target(&source, "good")), "finished work is kept");
    assert_eq!(rig.texts("SELECT message FROM errors ORDER BY message").await.len(), 2);

    rig.refuse("");
    rig.asked();
    rig.calls.take("double");
    let outcome = rig.engine.retry(retry(&run_id, true, None), &source).await.unwrap();
    assert_eq!(outcome.status, RunStatus::Succeeded);
    assert_eq!(rig.asked(), [2, 4]);
    assert_eq!(rig.calls.take("double"), [0; 0]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [2, 3, 4, 5, 6]);
    assert_eq!(rig.texts("SELECT parent_job FROM jobs WHERE parent_job IS NOT NULL").await, [run_id]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filter_selects_failures_by_message_or_input() {
    if !has_python() {
        return;
    }
    for filter in ["message LIKE '%take 4%'", "x > 3"] {
        let rig = Rig::new();
        let (source, run_id) = failed(&rig).await;
        rig.refuse("");
        rig.asked();
        let first = rig.engine.retry(retry(&run_id, true, Some(filter)), &source).await.unwrap();
        assert_eq!(rig.asked(), [4], "{filter}");
        // The other row is still open, so nothing is published.
        assert_eq!(first.status, RunStatus::Partial, "{filter}");
        let second = rig.engine.retry(retry(&first.run_id, true, None), &source).await.unwrap();
        assert_eq!(second.status, RunStatus::Succeeded, "{filter}");
        assert_eq!(rig.asked(), [2], "{filter}");
        assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [1, 2, 3, 4, 5]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_repeats_recorded_drops_without_prices() {
    if !has_python() {
        return;
    }
    let calls = crate::worker::Calls::usual();
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let rig = Rig::reopen(dir.clone(), calls.clone(), |builder| builder);
    let empty = compile(&rig.engine, "external numbers: { x: int }\nlet other = inc(numbers.x)\n");
    rig.run(&empty).await;
    // A result that continues an earlier one would keep what it reads.
    let chain = "external numbers: { x: int }\nlet mid = double(numbers.x)\nlet a = strict(mid.value)\n";
    let source = compile(&rig.engine, chain);
    rig.append(&target(&source, "numbers"), 1..=3).await;
    let mid = target(&source, "mid").node;
    let pricing = dropping(&source.graph.nodes[&mid].op_hash);
    let priced = Rig::reopen(dir.clone(), calls.clone(), |builder| builder.pricing(pricing));
    priced.refuse("4");
    let first = priced.run(&source).await;
    assert_eq!(first.status, RunStatus::Partial);
    assert_eq!(first.auto_drops.iter().map(|drop| &drop.node).collect::<Vec<_>>(), [&mid]);
    drop(priced);

    let again = Rig::reopen(dir, calls, |builder| builder);
    again.refuse("");
    again.asked();
    let second = again.engine.retry(retry(&first.run_id, true, None), &source).await.unwrap();
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(second.auto_drops, first.auto_drops);
    assert_eq!(again.asked(), [4]);
    assert_eq!(again.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6]);
    let error = again.try_sql("SELECT * FROM \"a.tlane:mid\"").await.unwrap_err();
    assert!(error.to_string().contains("store"), "{error}");
}

/// Prices under which keeping the results of this operation never pays.
fn dropping(op_hash: &str) -> Pricing {
    let sample = CostSample { rows: 1, bytes: 2 << 20, worker_s: 0.25, ..CostSample::default() };
    let price = CostPricing {
        worker_usd_per_s: 1.0,
        storage_usd_per_gb_day: 1e9 / f64::from(2 << 20),
        ..CostPricing::default()
    };
    let history = CostHistory { sample, ..CostHistory::default() };
    Pricing {
        store_pricing: Some(price),
        history: Map::from([(op_hash.to_owned(), history)]),
        ..Pricing::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_goes_on_where_a_repeated_temporary_result_changed_nothing() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let numbers = [1, 2, 3]
temp let live = picky(numbers.value)
let mid = double(live.value)
let out = slow(mid.value)
let last = total(live.value group all)
",
    );
    for name in ["slow", "total"] {
        rig.calls.set(name, |_| Err(Error::Call("not yet".into())));
    }
    let first = rig.run(&source).await;
    assert_ne!(first.status, RunStatus::Succeeded);
    for name in ["slow", "total"] {
        rig.calls.set(name, |x| Ok(vec![x]));
    }
    rig.calls.take("double");
    let second = soon(rig.engine.retry(retry(&first.run_id, false, None), &source)).await.unwrap();
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("double"), [0; 0]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:out\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:last\"").await, [6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_an_error_of_a_function_beside_other_results_leaves_a_partial_result() {
    for (error, status) in [
        (Error::Call("a bad value".into()), RunStatus::Partial),
        (Error::Runtime("a broken contract".into()), RunStatus::Failed),
    ] {
        let rig = Rig::new();
        let source = "let numbers = [1, 2, 3]\nlet a = double(numbers.value)\nlet sum = total(a.value group all)\nlet b = inc(a.value)\n";
        let source = compile(&rig.engine, source);
        rig.calls.set("total", move |_| Err(error.clone()));
        let outcome = rig.run(&source).await;
        assert_eq!(outcome.status, status);
        assert!(outcome.commit.is_none() && outcome.failed_commit.is_some());
        assert_eq!(rig.head().await, None);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_that_fails_can_be_retried() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    rig.refuse("");
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), 1..=3).await;
    let good = rig.run(&source).await;
    rig.asked();
    rig.refuse("2");
    let first = rig.submit(&source, Some("REFRESH a.tlane:a WHERE value >= 2")).await.unwrap();
    assert_eq!((first.status, rig.asked()), (RunStatus::Partial, vec![2, 3]));
    assert_eq!(rig.head().await, good.commit);
    rig.refuse("");
    let second = rig.engine.retry(retry(&first.run_id, true, None), &source).await.unwrap();
    assert_eq!((second.status, rig.asked()), (RunStatus::Succeeded, vec![2]));
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [1, 2, 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_never_mixes_results_of_a_temporary_table_that_came_out_different() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let numbers = [1, 2, 3]
temp let live = picky(numbers.value)
let sum = total(live.value group all)
let out = slow(live.value)
",
    );
    rig.calls.set("slow", |_| Err(Error::Call("not yet".into())));
    let first = rig.run(&source).await;
    assert_eq!(first.status, RunStatus::Partial);
    // The second attempt draws new rows and fails again. The third one draws the same rows as the second.
    rig.calls.set("picky", |x| Ok(vec![x + 100]));
    let second = soon(rig.engine.retry(retry(&first.run_id, false, None), &source)).await.unwrap();
    assert_eq!(second.status, RunStatus::Partial);
    rig.calls.set("slow", |x| Ok(vec![x]));
    rig.calls.take("total");
    let third = soon(rig.engine.retry(retry(&second.run_id, false, None), &source)).await.unwrap();
    assert_eq!(third.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("total"), [0; 0]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:out\" ORDER BY _pos").await, [101, 102, 103]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:sum\"").await, [306]);
    assert_eq!(rig.run(&source).await.dispatched_units, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_is_refused_once_its_inputs_changed() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let (source, run) = failed(&rig).await;
    rig.append(&target(&source, "numbers"), 6..=7).await;
    rig.asked();
    let refused = rig.engine.retry(retry(&run, true, None), &source).await.unwrap_err().to_string();
    assert!(refused.contains("start a new run"), "{refused}");
    assert_eq!(rig.asked(), [0; 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filter_never_repeats_calls_that_it_left_out() {
    if !has_python() {
        return;
    }
    let rig = Rig::new();
    let source =
        "let numbers = [1, 2, 3]\ntemp let live = picky(numbers.value)\nlet a = strict(live.value)\n";
    let source = compile(&rig.engine, source);
    rig.refuse("2 3");
    let first = rig.run(&source).await;
    assert_eq!(first.status, RunStatus::Partial);
    rig.asked();
    // The temporary rows come out different, so nobody knows any more which calls the filter means.
    rig.refuse("");
    rig.calls.set("picky", |x| Ok(vec![x + 100]));
    let filter = Some("message LIKE '%take 2%'");
    let refused = soon(rig.engine.retry(retry(&first.run_id, true, filter), &source)).await;
    let refused = refused.map(|outcome| outcome.status).unwrap_err().to_string();
    assert!(refused.contains("retry without one"), "{refused}");
    assert_eq!(rig.asked(), [0; 0]);
    let whole = soon(rig.engine.retry(retry(&first.run_id, true, None), &source)).await.unwrap();
    assert_eq!((whole.status, rig.asked()), (RunStatus::Succeeded, vec![101, 102, 103]));
}
