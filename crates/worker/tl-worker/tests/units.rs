//! Real units over a real store: compute, SQL, chunks of other units, retries and reuse.
mod support;

use std::sync::Arc;

use support::{
    Numbers, by_row, compute, config, fixture, soon, sql, table, target, unit, value, work, write,
};
use tl_core::{Error, Map, digest};
use tl_graph::{ComputeShape, InputSpec, OpKind, OpNode, PersistMode, Runtime};
use tl_types::{ParentOffset, ValueMode, ValuePolicy, WorkKind};
use tl_worker::{
    AdmissionBudget, EarlierResult, EarlierTable, InputSource, InputTable, StageSpec, Worker, WorkerConfig,
};

fn offsets(receipt: &tl_types::PackReceipt) -> Vec<(u64, u64, u64, bool)> {
    let tuple =
        |offset: &ParentOffset| (offset.parent_row, offset.child_start, offset.child_len, offset.completed);
    receipt.parent_offsets.iter().map(tuple).collect()
}

#[tokio::test]
async fn a_map_stores_the_rows_of_its_range() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..100).await;
    let double = Numbers::new(|x| Ok(vec![2 * x]));
    let operator = double.clone();
    fixture.stages.add("double", move || {
        let mut spec = by_row(compute("double", "numbers", ComputeShape::Map1To1, Runtime::Rust), 20);
        spec.inputs.insert(target("numbers"), table(&root, 30..50));
        spec.operator = operator.operator();
        spec
    });
    let before = fixture.store.objects.packs();
    let receipt =
        soon(fixture.worker.execute_unit(unit("run", "double", PersistMode::Stored))).await.unwrap();
    assert_eq!((receipt.rows, receipt.durable, receipt.attempt), (20, true, 1));
    assert_eq!((receipt.run_id.as_str(), receipt.stage.as_str()), ("run", "double-stage"));
    assert!(receipt.parent_offsets.is_empty() && receipt.union_routes.is_empty());
    assert_eq!(fixture.store.objects.packs(), before + 1);
    assert_eq!(fixture.read(&receipt).await, (30..50).map(|x| 2 * x).collect::<Vec<_>>());

    let metrics = fixture.worker.metrics();
    assert_eq!((metrics.active_units, metrics.completed_units, metrics.failed_units), (0, 1, 0));
    assert!(metrics.bytes_in > 0 && metrics.bytes_out > 0 && metrics.calls > 0);
    assert_eq!(fixture.worker.admission().available(), config().budget);

    let usage = receipt.details.usage.as_ref().unwrap();
    assert!(usage.worker_us.is_some_and(|took| took > 0) && usage.wait_us.is_some());
    assert!(usage.transfer_us.is_some_and(|took| took > 0) && usage.blob_us == Some(0));
    assert_eq!((usage.bytes_in, usage.bytes_out), (Some(metrics.bytes_in), Some(metrics.bytes_out)));
    assert_eq!(usage.rows_cached, Some(0));
    assert_eq!((usage.peak_ram_bytes, usage.peak_vram_bytes), (None, None), "it had no process");
}

#[tokio::test]
async fn a_stage_reads_only_the_rows_picked_for_its_calls() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..100).await;
    fixture.stages.add("same", move || {
        let mut spec = by_row(compute("same", "numbers", ComputeShape::Map1To1, Runtime::Rust), 4);
        let mut numbers = table(&root, 30..50);
        numbers.picked = Some(vec![31..32, 40..42, 49..50]);
        spec.inputs.insert(target("numbers"), numbers);
        spec.operator = Numbers::new(|x| Ok(vec![x])).operator();
        spec
    });
    let all = unit("run", "same", PersistMode::Stored);
    let receipt = soon(fixture.worker.execute_unit(all.clone())).await.unwrap();
    assert_eq!(fixture.read(&receipt).await, [31, 40, 41, 49]);
}

#[tokio::test]
async fn an_expansion_reports_its_parents_and_feeds_the_next_unit() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..5).await;
    fixture.stages.add("repeat", move || {
        let mut spec = by_row(compute("repeat", "numbers", ComputeShape::Expand1ToN, Runtime::Rust), 4);
        spec.inputs.insert(target("numbers"), table(&root, 1..5));
        spec.operator = Numbers::new(|x| Ok(if x == 2 { vec![] } else { vec![x; x as usize] })).operator();
        spec
    });
    let first = soon(fixture.worker.execute_unit(unit("run", "repeat", PersistMode::Stored))).await.unwrap();
    assert_eq!(offsets(&first), [(1, 0, 1, true), (2, 1, 0, true), (3, 1, 3, true), (4, 4, 4, true)]);
    assert_eq!(fixture.read(&first).await, [1, 3, 3, 3, 4, 4, 4, 4]);

    fixture.stages.add("total", || {
        let op = compute("total", "repeat", ComputeShape::Reduce, Runtime::Rust);
        let work = work(&op, WorkKind::Bucketed, 8);
        let mut spec = StageSpec::new(Arc::new(op), work, "main");
        let source = InputSource::Extents { first_row: 0 };
        spec.inputs.insert(target("repeat"), InputTable::new(value(), source));
        spec.operator = Some(tl_worker::Operator::Local(Arc::new(support::Sum)));
        spec
    });
    let mut next = unit("run", "total", PersistMode::Stored);
    next.inputs = first.extents;
    let total = soon(fixture.worker.execute_unit(next)).await.unwrap();
    assert_eq!(fixture.read(&total).await, [26]);
}

#[tokio::test]
async fn sql_filters_keep_their_parents_and_aggregates_do_not() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..10).await;
    let filtered = root.clone();
    fixture.stages.add("filter", move || {
        let mut spec = by_row(sql("filter", "SELECT value FROM \"$in0\" WHERE value > 6", true, "value"), 6);
        spec.inputs.insert(target("numbers"), table(&filtered, 4..10));
        spec
    });
    let kept = soon(fixture.worker.execute_unit(unit("run", "filter", PersistMode::Stored))).await.unwrap();
    assert_eq!(fixture.read(&kept).await, [7, 8, 9]);
    let lengths: Vec<_> = kept.parent_offsets.iter().map(|o| (o.parent_row, o.child_len)).collect();
    assert_eq!(lengths, [(4, 0), (5, 0), (6, 0), (7, 1), (8, 1), (9, 1)]);

    fixture.stages.add("count", move || {
        let op = sql("count", "SELECT count(*) AS value FROM \"$in0\"", false, "value");
        let work = work(&op, WorkKind::Source, 10);
        let mut spec = StageSpec::new(Arc::new(op), work, "main");
        spec.inputs.insert(target("numbers"), table(&root, 0..10));
        spec
    });
    let count = soon(fixture.worker.execute_unit(unit("run", "count", PersistMode::Stored))).await.unwrap();
    assert_eq!((fixture.read(&count).await, count.rows), (vec![10], 1));
    assert!(count.parent_offsets.is_empty());
}

#[tokio::test]
async fn an_inline_table_is_a_unit_too() {
    let fixture = fixture(config());
    fixture.stages.add("inline", || {
        let op = OpNode {
            kind: OpKind::Input(InputSpec::Inline(vec![vec!["2".into()], vec!["4".into()]].into())),
            inputs: Map::new(),
            ..compute("inline", "none", ComputeShape::Map1To1, Runtime::Rust)
        };
        let work = work(&op, WorkKind::Source, 2);
        StageSpec::new(Arc::new(op), work, "main")
    });
    let receipt =
        soon(fixture.worker.execute_unit(unit("run", "inline", PersistMode::Stored))).await.unwrap();
    assert_eq!(fixture.read(&receipt).await, [2, 4]);
}

#[tokio::test]
async fn only_the_selected_rows_run_again() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..50).await;
    let seen = Numbers::new(|x| Ok(vec![x + 1]));
    let operator = seen.clone();
    for shape in [ComputeShape::Map1To1, ComputeShape::Expand1ToN] {
        let (root, operator) = (root.clone(), operator.clone());
        fixture.stages.add("next", move || {
            let mut spec = by_row(compute("next", "numbers", shape, Runtime::Rust), 40);
            spec.inputs.insert(target("numbers"), table(&root, 10..50));
            spec.operator = operator.operator();
            spec
        });
        let mut retry = unit("run", "next", PersistMode::Stored);
        retry.selected_parents = Some(vec![12, 13, 40]);
        retry.attempt = 2;
        let receipt = soon(fixture.worker.execute_unit(retry)).await.unwrap();
        assert_eq!(offsets(&receipt), [(12, 0, 1, true), (13, 1, 1, true), (40, 2, 1, true)]);
        assert_eq!((fixture.read(&receipt).await, receipt.attempt), (vec![13, 14, 41], 2));
        assert_eq!(seen.batches.lock().unwrap().drain(..).sum::<usize>(), 3);
    }
    let mut wrong = unit("run", "next", PersistMode::Stored);
    wrong.selected_parents = Some(vec![9]);
    assert!(fixture.worker.execute_unit(wrong).await.is_err(), "not a row of this unit");
}

#[tokio::test]
async fn a_unit_without_any_result_is_an_error() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..6).await;
    fixture.stages.add("fragile", move || {
        let mut spec = by_row(compute("fragile", "numbers", ComputeShape::Expand1ToN, Runtime::Rust), 6);
        spec.inputs.insert(target("numbers"), table(&root, 0..6));
        let step = |x| if x == 3 { Err(Error::Call("three is too much".into())) } else { Ok(vec![x; 2]) };
        spec.operator = Numbers::new(step).operator();
        spec
    });
    // The operator got all rows in one batch, so none of them has a result.
    let error = soon(fixture.worker.execute_unit(unit("run", "fragile", PersistMode::Stored))).await;
    assert_eq!(error.unwrap_err(), Error::Call("three is too much".into()));
    assert_eq!(fixture.worker.admission().available(), config().budget);
}

#[tokio::test]
async fn equal_arguments_are_computed_once_across_units() {
    let fixture = fixture(config());
    let root = write(&fixture.store, 0..64).await;
    let square = Numbers::new(|x| Ok(vec![x * x]));
    let operator = square.clone();
    fixture.stages.add("square", move || {
        let mut spec = by_row(compute("square", "numbers", ComputeShape::Map1To1, Runtime::Rust), 64);
        spec.inputs.insert(target("numbers"), table(&root, 0..64));
        spec.work.value_policy = Some(ValuePolicy { probe: ValueMode::Force, fill: ValueMode::Force });
        spec.work.answers = vec![digest("answers", ["square"])];
        spec.operator = operator.operator();
        spec
    });
    let mut results = Vec::new();
    for run in ["first", "second"] {
        let receipt =
            soon(fixture.worker.execute_unit(unit(run, "square", PersistMode::Stored))).await.unwrap();
        results.push((fixture.read(&receipt).await, square.batches.lock().unwrap().drain(..).sum::<usize>()));
    }
    assert_eq!(results[0], ((0..64).map(|x| x * x).collect(), 64));
    assert_eq!(results[1], (results[0].0.clone(), 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_units_prefetch_their_inputs_without_blocking_each_other() {
    // One unit at a time, and little RAM besides.
    let ram = AdmissionBudget { cpu_millis: 1000, ram_bytes: 1 << 20, ..Default::default() };
    let fixture = fixture(WorkerConfig { budget: ram, prefetch_window: 3, ..config() });
    let root = write(&fixture.store, 0..5000).await;
    for (name, source) in [("first", "numbers"), ("next", "first")] {
        let root = root.clone();
        fixture.stages.add(name, move || {
            let mut spec = by_row(compute(name, source, ComputeShape::Map1To1, Runtime::Rust), 5000);
            let extents = InputTable::new(value(), InputSource::Extents { first_row: 0 });
            let input = if source == "numbers" { table(&root, 0..5000) } else { extents };
            spec.inputs.insert(target(source), input);
            spec.operator = Numbers::new(|x| Ok(vec![x + 1])).operator();
            spec
        });
    }
    let first = soon(fixture.worker.execute_unit(unit("run", "first", PersistMode::Stored))).await.unwrap();
    let mut units = tokio::task::JoinSet::new();
    for partition in 0..12 {
        let worker = fixture.worker.clone();
        let mut unit = unit("run", "next", PersistMode::Stored);
        (unit.partition, unit.inputs) = (partition, first.extents.clone());
        units.spawn(async move { worker.execute_unit(unit).await });
    }
    while let Some(done) = soon(units.join_next()).await {
        assert_eq!(fixture.read(&done.unwrap().unwrap()).await, (2..5002).collect::<Vec<_>>());
    }
    assert_eq!(fixture.worker.admission().available(), ram);
}

#[tokio::test]
async fn an_earlier_result_that_is_gone_only_costs_its_calls() {
    let (fixture, other) = (fixture(config()), fixture(config()));
    let root = write(&fixture.store, 0..5).await;
    // This store has none of its packs.
    let gone = write(&other.store, 0..5).await;
    fixture.stages.add("total", move || {
        let op = compute("total", "numbers", ComputeShape::Reduce, Runtime::Rust);
        let work = work(&op, WorkKind::Bucketed, 5);
        let mut spec = StageSpec::new(Arc::new(op), work, "main");
        spec.inputs.insert(target("numbers"), table(&root, 0..5));
        spec.earlier = Some(EarlierResult {
            inputs: Map::from([(target("numbers"), table(&gone, 0..5))]),
            ports: Map::from([(String::new(), EarlierTable { rows: table(&gone, 0..1), counts: None })]),
        });
        spec.operator = Some(tl_worker::Operator::Local(Arc::new(support::Sum)));
        spec
    });
    let total = soon(fixture.worker.execute_unit(unit("run", "total", PersistMode::Stored))).await.unwrap();
    assert_eq!(fixture.read(&total).await, [10]);
}
