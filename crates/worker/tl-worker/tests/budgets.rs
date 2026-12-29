//! What units reserve without naming it, and sums that no node could hold.
mod support;

use support::{
    Numbers, by_row, compute, config, fixture, soon, sql, table, target, unit, until, value, write,
};
use tl_graph::{ComputeShape, PersistMode, Runtime};
use tl_types::Extent;
use tl_worker::{
    AdmissionBudget, FusedStage, InputSource, InputTable, LocalWorker, StageSpec, Worker, WorkerConfig,
};

fn ram(bytes: u64) -> AdmissionBudget {
    AdmissionBudget { ram_bytes: bytes, ..Default::default() }
}

#[tokio::test]
async fn a_query_reserves_its_memory_even_if_it_names_none() {
    let budget = AdmissionBudget { ram_bytes: 300 << 20, ..support::budget() };
    let fixture = fixture(WorkerConfig { budget, ..config() });
    let root = write(&fixture.store, 0..10).await;
    fixture.stages.add("filter", move || {
        let mut spec = by_row(sql("filter", "SELECT value FROM \"$in0\" WHERE value > 6", true, "value"), 10);
        spec.resources = AdmissionBudget::default();
        spec.inputs.insert(target("numbers"), table(&root, 0..10));
        spec
    });
    // Another owner has taken enough that the pool of the query does not fit any more.
    let other = fixture.worker.admission().try_admit(&ram(100 << 20)).unwrap();
    let worker = fixture.worker.clone();
    let query =
        tokio::spawn(async move { worker.execute_unit(unit("run", "filter", PersistMode::Stored)).await });
    until("the unit arrives", || fixture.worker.metrics().active_units == 1).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(!query.is_finished(), "it may not start without a reservation");
    drop(other);
    let receipt = soon(query).await.unwrap().unwrap();
    assert_eq!(fixture.read(&receipt).await, [7, 8, 9]);
    assert_eq!(fixture.worker.admission().available(), budget);
}

fn plus_one(name: &str, source: &str) -> StageSpec {
    let mut spec = by_row(compute(name, source, ComputeShape::Map1To1, Runtime::Rust), 4);
    spec.operator = Numbers::new(|x| Ok(vec![x + 1])).operator();
    spec
}

#[tokio::test]
async fn sums_that_overflow_are_errors() {
    let fixture = fixture(WorkerConfig { budget: ram(u64::MAX), ..config() });
    let root = write(&fixture.store, 0..4).await;
    fixture.stages.add("first", move || {
        let mut spec = plus_one("first", "numbers");
        spec.inputs.insert(target("numbers"), table(&root, 0..4));
        spec.resources = ram(u64::MAX / 2 + 1);
        spec
    });
    fixture.stages.add("next", || {
        let mut spec = plus_one("next", "first");
        spec.resources = ram(u64::MAX / 2 + 1);
        spec
    });
    let stages = ["first", "next"].map(|name| unit("run", name, PersistMode::Ephemeral)).into();
    let fused = FusedStage { stages, micro_batch_rows: 16, micro_batch_bytes: 1024 };
    let error = soon(fixture.worker.execute_fused(fused)).await.unwrap_err();
    assert!(error.to_string().contains("overflow"), "{error}");

    // The same for inputs that a waiting unit would fetch ahead.
    fixture.stages.add("fetch", || {
        let mut spec = plus_one("fetch", "first");
        spec.resources = ram(1);
        spec.inputs.insert(target("first"), InputTable::new(value(), InputSource::Extents { first_row: 0 }));
        spec
    });
    let mut fetch = unit("run", "fetch", PersistMode::Ephemeral);
    let extent = |len| Extent { origin: 0, key: "packs/main/none.pk".into(), offset: 0, len, hash: [0; 32] };
    fetch.inputs = vec![extent(u64::MAX), extent(1)];
    let _all = fixture.worker.admission().try_admit(&ram(u64::MAX)).unwrap();
    let error = soon(fixture.worker.execute_unit(fetch)).await.unwrap_err();
    assert!(error.to_string().contains("overflow"), "{error}");
}

#[tokio::test]
async fn micro_batches_have_a_largest_size() {
    let build = |rows, bytes| {
        let store = support::store::store();
        let config = WorkerConfig { fused_batch_max_rows: rows, fused_batch_max_bytes: bytes, ..config() };
        LocalWorker::new(
            config,
            store.tables,
            std::sync::Arc::new(support::Stages::default()),
            store.dir.path(),
        )
    };
    assert!(build(4096, 16 << 20).is_ok());
    for (rows, bytes) in [(4097, 1), (0, 1), (1, (16 << 20) + 1), (1, 0)] {
        assert!(build(rows, bytes).is_err(), "{rows} rows, {bytes} bytes");
    }
}
