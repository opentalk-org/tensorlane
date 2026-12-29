//! Cold and warm runs, edits, loops and dropped results.
use tl_engine::Engine;
use tl_types::RunStatus;

use crate::rig::{Rig, caller, compile, target};

const PIPELINE: &str = "let first = [1, 2, 3]
let a = double(first.value)
let b = inc(a.value)
let sum = sql`SELECT sum(value) AS s FROM ${b}`
";

#[tokio::test(flavor = "multi_thread")]
async fn a_second_run_reads_and_writes_nothing() {
    let rig = Rig::new();
    let source = compile(&rig.engine, PIPELINE);
    let plan = rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap();
    assert!(!plan.summary.stages.is_empty() && !plan.unit_keys.is_empty());
    let cold = rig.run(&source).await;
    assert_eq!(cold.status, RunStatus::Succeeded);
    assert!(cold.dispatched_units >= 3 && cold.payload_puts > 0);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5, 7]);
    assert_eq!(rig.ints("SELECT s FROM \"a.tlane:sum\"").await, [15]);
    assert_eq!(rig.head().await, cold.commit);

    let warm = rig.run(&source).await;
    assert_ne!(warm.run_id, cold.run_id);
    assert_eq!(warm.commit, cold.commit);
    assert_eq!((warm.dispatched_units, warm.payload_gets, warm.payload_puts), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edit_reaches_everything_that_reads_it() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "external numbers: { x: int }\nlet a = double(numbers.x)\nlet many = count_to(numbers.x)\nlet all = total(many.value group all)\n",
    );
    rig.run(&source).await;
    assert_eq!(rig.ints("SELECT count(*) FROM \"a.tlane:a\"").await, [0]);
    rig.append(&target(&source, "numbers"), [3, 1]).await;
    let second = rig.run(&source).await;
    assert_eq!(second.status, RunStatus::Succeeded);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [6, 2]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:many\" ORDER BY _pos").await, [1, 2, 3, 1]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:all\"").await, [7]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_leaves_the_store_as_it_is() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = inc(a.value)\n",
    );
    let plan = async || rig.engine.plan(&caller(), &source, "main", &[], None).await.unwrap();
    // Nobody has seen the source yet.
    assert!(!plan().await.summary.stages.is_empty());
    assert_eq!(rig.keys().await, [""; 0]);
    rig.run(&source).await;
    let keys = rig.keys().await;
    assert!(plan().await.summary.stages.is_empty());
    assert_eq!(rig.keys().await, keys);
}
