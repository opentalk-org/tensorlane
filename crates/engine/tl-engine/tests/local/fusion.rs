//! What cold runs upload, and stages that pass their rows on in memory.
use tl_core::Error;
use tl_engine::{Engine, RunOutcome};
use tl_graph::Compilation;
use tl_types::{PackReceipt, RunStatus};

use crate::rig::{Rig, caller, compile, target};

/// Rows for more than two units.
const ROWS: i64 = 10_000;
const NUMBERS: &str = "external numbers: { x: int }\n";

fn traffic(run: &RunOutcome) -> (u64, u64, u64) {
    (run.dispatched_units, run.payload_gets, run.payload_puts)
}

fn unstored(receipt: &PackReceipt) -> bool {
    !receipt.durable && receipt.extents.is_empty() && receipt.blocks.is_empty()
}

/// Run `tables` over the rows 1, 2 and 3. Only these runs are cold, not the one that makes the table for them.
async fn cold(tables: &str) -> (Rig, Compilation, RunOutcome) {
    let rig = Rig::new();
    let empty = compile(&rig.engine, NUMBERS);
    rig.run(&empty).await;
    rig.append(&target(&empty, "numbers"), 1..=3).await;
    let source = compile(&rig.engine, &format!("{NUMBERS}{tables}"));
    let run = rig.run(&source).await;
    (rig, source, run)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_stage_uploads_its_rows_once() {
    let (rig, source, cold) = cold("let a = double(numbers.x)\n").await;
    assert_eq!(cold.status, RunStatus::Succeeded);
    // One pack has the rows, the other everything else that the commit names.
    assert!(cold.payload_puts <= 2, "{} uploads", cold.payload_puts);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(traffic(&rig.run(&source).await), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_is_never_uploaded() {
    let tables = "temp let a = double(numbers.x)\nstore let b = inc(a.value)\n";
    let (rig, source, cold) = cold(tables).await;
    assert_eq!(cold.status, RunStatus::Succeeded);
    assert!(cold.payload_puts <= 2, "{} uploads", cold.payload_puts);
    let chains = rig.calls.chains();
    assert_eq!(chains.len(), 1);
    assert!(unstored(&chains[0][0]) && chains[0][1].durable, "{chains:?}");
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5, 7]);
    assert_eq!(traffic(&rig.run(&source).await), (0, 0, 0));

    // Another reader needs the rows of `a` again. What already followed from them stays.
    let both = compile(&rig.engine, &format!("{NUMBERS}{tables}store let c = slow(a.value)\n"));
    rig.calls.take("inc");
    assert_eq!(rig.run(&both).await.status, RunStatus::Succeeded);
    assert_eq!(rig.calls.take("inc"), [] as [i64; 0]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:c\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(traffic(&rig.run(&both).await), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_keeps_the_order_of_many_units() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        &format!(
            "{NUMBERS}temp let a = count_to(numbers.x)\ntemp let b = inc(a.value)\nstore let c = count_to(b.value)\n"
        ),
    );
    rig.run(&source).await;
    rig.calls.chains();
    rig.append(&target(&source, "numbers"), (0..ROWS).map(|row| row % 3)).await;
    let run = rig.run(&source).await;
    assert_eq!(run.status, RunStatus::Succeeded);
    let chains = rig.calls.chains();
    assert_eq!((chains.len(), chains[0].len()), (3, 3));
    assert!(chains.iter().all(|chain| unstored(&chain[0]) && unstored(&chain[1]) && chain[2].durable));
    let step = |x: i64| 1..=x;
    let expected: Vec<_> = (0..ROWS).flat_map(|row| step(row % 3)).flat_map(|x| step(x + 1)).collect();
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:c\" ORDER BY _pos").await, expected);
    assert_eq!(traffic(&rig.run(&source).await), (0, 0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_chain_runs_again_stage_by_stage() {
    let (rig, _, _) = cold("").await;
    let tables = "temp let a = double(numbers.x)\nstore let b = picky(a.value)\n";
    let source = compile(&rig.engine, &format!("{NUMBERS}{tables}"));
    let head = rig.head().await;
    rig.calls.set("picky", |x| if x == 4 { Err(Error::Call("no four".into())) } else { Ok(vec![x]) });
    let failed = rig.run(&source).await;
    assert_ne!(failed.status, RunStatus::Succeeded);
    assert_eq!(rig.head().await, head);

    // The chain fails once, and its stages then succeed one by one.
    let once = std::sync::atomic::AtomicBool::new(true);
    rig.calls.set("picky", move |x| match once.swap(false, std::sync::atomic::Ordering::SeqCst) {
        true => Err(Error::Call("not yet".into())),
        false => Ok(vec![x]),
    });
    let run = rig.run(&source).await;
    assert_eq!(run.status, RunStatus::Succeeded);
    let entry = rig.engine.log(&caller(), "main", 1).await.unwrap().remove(0);
    assert_eq!((entry.leases, entry.completed_rows), (2, 6), "what the chain tried does not count");
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [2, 4, 6]);
}
