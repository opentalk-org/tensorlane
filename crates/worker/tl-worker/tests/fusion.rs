//! Chains of stages in RAM: what they store, how large their batches are and how they fail.
mod support;

use std::sync::Arc;

use support::{Fixture, Numbers, by_row, compute, config, fixture, soon, table, target, unit, write};
use tl_core::{Error, Map};
use tl_graph::{ComputeShape, PersistMode, Runtime};
use tl_types::WorkUnit;
use tl_worker::{EarlierResult, EarlierTable, FusedStage, Worker};

const ROWS: i64 = 10_000;

fn chain(persist: [PersistMode; 3]) -> Vec<WorkUnit> {
    let names = ["shift", "twice", "negate"];
    names.into_iter().zip(persist).map(|(name, persist)| unit("run", name, persist)).collect()
}

/// `x + 1`, then each number twice, then `-x`. `fail` breaks the middle stage at one number.
async fn stages(fixture: &Fixture, fail: Option<i64>) -> [Arc<Numbers>; 3] {
    let root = write(&fixture.store, 0..ROWS).await;
    let shift = Numbers::new(|x| Ok(vec![x + 1]));
    let twice = Numbers::new(move |x| {
        if Some(x) == fail { Err(Error::Call("the middle broke".into())) } else { Ok(vec![x, x]) }
    });
    let negate = Numbers::new(|x| Ok(vec![-x]));
    let links = [
        ("shift", "numbers", ComputeShape::Map1To1, shift.clone()),
        ("twice", "shift", ComputeShape::Expand1ToN, twice.clone()),
        ("negate", "twice", ComputeShape::Map1To1, negate.clone()),
    ];
    for (name, source, shape, operator) in links {
        let root = root.clone();
        fixture.stages.add(name, move || {
            let mut spec = by_row(compute(name, source, shape, Runtime::Rust), ROWS as u64);
            if source == "numbers" {
                spec.inputs.insert(target("numbers"), table(&root, 0..ROWS as u64));
            }
            spec.operator = operator.operator();
            spec
        });
    }
    [shift, twice, negate]
}

fn expected() -> Vec<i64> {
    (1..=ROWS).flat_map(|x| [-x, -x]).collect()
}

#[tokio::test]
async fn temporary_stages_stay_in_ram_and_batches_stay_small() {
    use PersistMode::{Ephemeral, Stored};
    let fixture = fixture(config());
    let [_, twice, negate] = stages(&fixture, None).await;
    let before = fixture.store.objects.packs();
    let fused = FusedStage {
        stages: chain([Ephemeral, Ephemeral, Stored]),
        micro_batch_rows: 256,
        micro_batch_bytes: 1024,
    };
    let receipts = soon(fixture.worker.execute_fused(fused)).await.unwrap();
    assert_eq!(receipts.iter().map(|receipt| receipt.durable).collect::<Vec<_>>(), [false, false, true]);
    assert_eq!(receipts.iter().map(|receipt| receipt.rows).collect::<Vec<_>>(), [10_000, 20_000, 20_000]);
    assert!(receipts[..2].iter().all(|receipt| receipt.extents.is_empty()));
    assert_eq!(fixture.store.objects.packs(), before + 1, "only the last stage is stored");
    assert_eq!(fixture.read(&receipts[2]).await, expected());
    // 1024 bytes hold 128 numbers, which is less than the limit in rows.
    for stage in [twice, negate] {
        let batches = stage.batches.lock().unwrap();
        assert!(batches.len() > 1 && batches.iter().all(|rows| *rows <= 128), "{batches:?}");
    }
    let metrics = fixture.worker.metrics();
    assert!(metrics.fused_batches >= 2 * 10_000 / 128);
    assert_eq!((metrics.active_units, metrics.completed_units), (0, 3));
}

#[tokio::test]
async fn stored_stages_are_teed_beside_the_chain() {
    let fixture = fixture(config());
    stages(&fixture, None).await;
    let before = fixture.store.objects.packs();
    let fused = FusedStage {
        stages: chain([PersistMode::Stored; 3]),
        micro_batch_rows: 4096,
        micro_batch_bytes: 1 << 20,
    };
    let receipts = soon(fixture.worker.execute_fused(fused)).await.unwrap();
    assert_eq!(fixture.store.objects.packs(), before + 3);
    assert!(receipts.iter().all(|receipt| receipt.durable));
    assert_eq!(fixture.read(&receipts[0]).await, (1..=ROWS).collect::<Vec<_>>());
    assert_eq!(fixture.read(&receipts[1]).await, (1..=ROWS).flat_map(|x| [x, x]).collect::<Vec<_>>());
    assert_eq!(fixture.read(&receipts[2]).await, expected());
}

#[tokio::test]
async fn an_error_in_the_middle_ends_the_whole_chain() {
    let fixture = fixture(config());
    stages(&fixture, Some(7000)).await;
    let fused = FusedStage {
        stages: chain([PersistMode::Stored; 3]),
        micro_batch_rows: 100,
        micro_batch_bytes: 1 << 20,
    };
    let error = soon(fixture.worker.execute_fused(fused)).await.unwrap_err();
    assert!(error.to_string().contains("the middle broke"), "{error}");
    let metrics = fixture.worker.metrics();
    assert_eq!((metrics.active_units, metrics.completed_units, metrics.failed_units), (0, 0, 3));
    assert_eq!(fixture.worker.admission().available(), config().budget);
}

#[tokio::test]
async fn stages_that_do_not_follow_each_other_are_refused() {
    let fixture = fixture(config());
    stages(&fixture, None).await;
    let mut units = chain([PersistMode::Ephemeral; 3]);
    units.remove(1);
    let fused = FusedStage { stages: units, micro_batch_rows: 100, micro_batch_bytes: 1 << 20 };
    assert!(soon(fixture.worker.execute_fused(fused)).await.is_err());
    let empty = FusedStage { stages: Vec::new(), micro_batch_rows: 100, micro_batch_bytes: 1 << 20 };
    assert!(fixture.worker.execute_fused(empty).await.is_err());
    let mut other = chain([PersistMode::Ephemeral; 3]);
    other[2].run_id = "other".into();
    let mixed = FusedStage { stages: other, micro_batch_rows: 100, micro_batch_bytes: 1 << 20 };
    assert!(fixture.worker.execute_fused(mixed).await.is_err());
}

/// Rows of a running stage come once, so nothing of them can be compared first.
#[tokio::test]
async fn a_stage_behind_a_running_one_compares_no_earlier_groups() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..5).await;
    // The same rows as those that will come, with a result that shows if it stays.
    let (before, kept) = (write(&fixture.store, 1..6).await, write(&fixture.store, 0..5).await);
    let shift = Numbers::new(|x| Ok(vec![x + 1]));
    fixture.stages.add("shift", move || {
        let mut spec = by_row(compute("shift", "numbers", ComputeShape::Map1To1, Runtime::Rust), 5);
        spec.inputs.insert(target("numbers"), table(&root, 0..5));
        spec.operator = shift.operator();
        spec
    });
    let total = Numbers::new(|x| Ok(vec![x * 10]));
    fixture.stages.add("total", move || {
        let mut spec = by_row(compute("total", "shift", ComputeShape::Map1To1, Runtime::Rust), 5);
        spec.earlier = Some(EarlierResult {
            inputs: Map::from([(target("shift"), table(&before, 0..5))]),
            ports: Map::from([(String::new(), EarlierTable { rows: table(&kept, 0..5), counts: None })]),
        });
        spec.operator = total.operator();
        spec
    });
    let fused = FusedStage {
        stages: vec![unit("run", "shift", PersistMode::Ephemeral), unit("run", "total", PersistMode::Stored)],
        micro_batch_rows: 2,
        micro_batch_bytes: 1 << 20,
    };
    let receipts = soon(fixture.worker.execute_fused(fused)).await.unwrap();
    assert_eq!(fixture.read(&receipts[1]).await, [10, 20, 30, 40, 50]);
}
