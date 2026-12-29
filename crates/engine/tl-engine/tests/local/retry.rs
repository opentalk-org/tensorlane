//! Failed runs, what they leave, and retries that continue them.
use std::sync::Arc;

use tl_core::Map;
use tl_engine::{Engine, RetryRequest};
use tl_plan::{CostHistory, Pricing};
use tl_refs::RefKeys;
use tl_run::{CostPricing, CostSample};
use tl_tables::{Tables, decode_cbor};
use tl_types::{FailedRunRecord, RunStatus};

use crate::rig::{Rig, caller, compile, target};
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
