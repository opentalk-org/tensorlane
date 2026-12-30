//! Plans that expect what earlier runs measured, and limits of runs.
use std::sync::Arc;

use tl_core::{Error, Map};
use tl_engine::{Engine, RetryRequest, RunSubmission};
use tl_plan::Pricing;
use tl_run::CostPricing;
use tl_types::RunStatus;

use super::{SOURCE, filled};
use crate::rig::{OPS, Rig, caller, compile, compile_with, submission, target};
use crate::stores::{Stores, request};

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_expects_what_the_last_run_took() {
    let rig = Rig::new();
    let source = filled(&rig, 1..=10).await;
    let plan = async || rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap();
    assert_eq!(plan().await.summary.est_worker_s, None, "it never had a row");
    rig.run(&source).await;
    assert_eq!(plan().await.summary.est_worker_s, None, "there is nothing to run");
    let measured = "SELECT CAST(sum(worker_s) * 1e9 AS BIGINT) FROM calls WHERE rows_out > 0";
    let took = rig.ints(measured).await[0] as f64 / 1e9;
    rig.append(&target(&source, "numbers"), 11..=30).await;
    let summary = plan().await.summary;
    // Only the first operation knows how many rows it gets.
    assert!(summary.est_worker_s.is_none_or(|expected| expected >= took), "{summary:?}");
    assert_eq!(summary.est_usd, None, "nobody named a price");

    let single = compile(&rig.engine, "external numbers: { x: int }\nstore let a = double(numbers.x)\n");
    let summary = rig.engine.plan(&caller(), &single, "main", &[], None).await.unwrap().summary;
    assert!(summary.est_worker_s.is_some_and(|expected| expected > 0.0), "{summary:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn measured_costs_decide_what_a_run_keeps() {
    // Rows of this size are never worth dropping, so a price alone changes nothing.
    let price = CostPricing { worker_usd_per_s: 1.0, storage_usd_per_gb_day: 1.0, ..CostPricing::default() };
    let pricing = Pricing { store_pricing: Some(price), ..Pricing::default() };
    let rig = Rig::with(|builder| builder.pricing(pricing));
    let source = filled(&rig, 1..=10).await;
    let ask = |hash| RunSubmission { expected_plan_hash: Some(hash), ..submission(None) };
    // Nothing was measured so far, so the first draft is the plan, which holds as well.
    assert!(matches!(rig.engine.run(ask("other".into()), &source).await, Err(Error::PlanStale)));
    let expected = rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap().plan_hash;
    assert_eq!(rig.engine.run(ask(expected), &source).await.unwrap().status, RunStatus::Succeeded);
    rig.append(&target(&source, "numbers"), 11..=30).await;
    let single = compile(&rig.engine, "external numbers: { x: int }\nstore let a = double(numbers.x)\n");
    let summary = rig.engine.plan(&caller(), &single, "main", &[], None).await.unwrap().summary;
    let (seconds, usd) = (summary.est_worker_s.unwrap(), summary.est_usd.unwrap());
    assert!((seconds - usd).abs() < 1e-9, "a second costs one dollar: {seconds} {usd}");
    // A run is held to the plan with its costs, not to a draft without them.
    let expected = rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap().plan_hash;
    assert!(matches!(rig.engine.run(ask("other".into()), &source).await, Err(Error::PlanStale)));
    let run = rig.engine.run(ask(expected), &source).await.unwrap();
    assert_eq!((run.status, run.auto_drops.len()), (RunStatus::Succeeded, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_can_start_from_an_older_version() {
    let rig = Rig::new();
    let source = filled(&rig, [1]).await;
    let older = rig.run(&source).await.commit.unwrap();
    let changed = compile_with(&rig.engine, SOURCE, &OPS.replace("x * 2", "x + x"));
    let newer = rig.run(&changed).await.commit.unwrap();
    let plan = async |from| {
        let caller = caller();
        let plan = rig.engine.plan_with_from(&caller, &source, "main", &[], None, from).await;
        plan.map(|plan| (plan.summary.seed, plan.summary.stages.len()))
    };
    assert_eq!(plan(Some(&*older)).await.unwrap(), (Some(older.clone()), 0));
    let (seed, stages) = plan(None).await.unwrap();
    assert!(seed == Some(newer) && stages > 0);
    assert!(matches!(plan(Some("gone")).await, Err(Error::NotFound(_))));
    // As a run would, it refuses to undo an edit.
    rig.append(&target(&source, "numbers"), [2]).await;
    assert!(matches!(plan(Some(&*older)).await, Err(Error::PlanStale)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_names_the_version_that_it_reads() {
    let rig = Rig::new();
    let source = filled(&rig, [1]).await;
    let commit = rig.run(&source).await.commit.unwrap();
    let later = compile(&rig.engine, &format!("{SOURCE}let old = a@main\nlet c = inc(old.value)\n"));
    let summary = rig.engine.plan(&caller(), &later, "main", &[], None).await.unwrap().summary;
    let origins: Vec<_> = summary.nodes.iter().filter_map(|node| node.origin.as_ref()).collect();
    let [origin] = origins.as_slice() else { panic!("{origins:?}") };
    assert_eq!((origin.store.0.as_str(), &origin.commit), ("store", &commit));
    assert_eq!(origin.ports[""], ["value"]);

    // A version of another store is named by that store, but not by its address.
    let known = Stores(Map::from([("store://up".to_owned(), rig.dir.path().to_owned())]));
    let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
    here.engine.fetch(&caller(), request(None)).await.unwrap();
    let later =
        compile(&here.engine, &format!("{SOURCE}let old = a@\"remote:up/main\"\nlet c = inc(old.value)\n"));
    let summary = here.engine.plan(&caller(), &later, "main", &[], None).await.unwrap().summary;
    let origins: Vec<_> = summary.nodes.iter().filter_map(|node| node.origin.as_ref()).collect();
    let [origin] = origins.as_slice() else { panic!("{origins:?}") };
    let fetched = here.engine.compare_commits(&caller(), "remote:up/main", "remote:up/main").await.unwrap();
    assert_eq!(origin.commit, fetched.to, "it can be looked up here");
    assert!(origin.store.0 != "store" && !origin.store.0.contains("up"), "{origin:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retry_keeps_to_its_limit() {
    let rig = Rig::new();
    let source = filled(&rig, 0..10_000).await;
    rig.calls.set("slow", |_| Err(Error::Call("no".into())));
    let failed = rig.run(&source).await;
    rig.calls.set("slow", |x| Ok(vec![x]));
    let retry = || RetryRequest {
        caller: caller(),
        branch: "main".into(),
        run_id: failed.run_id.clone(),
        only_errors: false,
        filter: None,
        new_run: None,
        secrets: Default::default(),
    };
    for limit in [0, usize::MAX] {
        assert!(rig.engine.retry_with(retry(), Some(limit), &source).await.is_err(), "{limit}");
    }
    let done = rig.engine.retry_with(retry(), Some(1), &source).await.unwrap();
    assert_eq!((done.status, done.dispatched_units), (RunStatus::Succeeded, 3));
    let options = format!("SELECT options FROM jobs WHERE id = '{}'", done.run_id);
    assert!(rig.texts(&options).await[0].contains(r#""max_workers":"1""#));
}
