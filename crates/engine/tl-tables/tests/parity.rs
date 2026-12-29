//! Timings against hand-written Python for the same data on the same disk. Run with
//! `cargo test --release -p tl-tables --test parity -- --ignored --nocapture`.
#[allow(dead_code, reason = "shared with the functional tests")]
#[path = "tables/support.rs"]
mod support;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, Float64Array, RecordBatch};
use futures_util::TryStreamExt;
use tl_graph::{PersistMode, Schema, TypeSpec};
use tl_tables::{ScanRequest, TableStore, Tables};
use tl_types::TableRoot;

use support::*;

const ROWS: i64 = 1_000_000;

/// Median time and the requests of one repetition.
async fn measure(name: &str, repeat: usize, objects: &Counted, mut work: impl AsyncFnMut()) {
    let mut times = Vec::with_capacity(repeat);
    let mut requests = Requests::default();
    for _ in 0..repeat {
        objects.take();
        let start = Instant::now();
        work().await;
        times.push(start.elapsed().as_secs_f64() * 1000.0);
        requests = objects.take();
    }
    times.sort_by(f64::total_cmp);
    let Requests { gets, puts, bytes } = requests;
    println!("{name:<36}{:>9.2} ms {gets:>4} GET {puts:>3} PUT {:>10} B read", times[repeat / 2], bytes);
}

async fn read_all(store: &TableStore, req: ScanRequest, persist: PersistMode) -> Vec<RecordBatch> {
    store.scan_persisted(req, persist).await.unwrap().try_collect().await.unwrap()
}

struct Data {
    schema: Schema,
    rows: RecordBatch,
    derived: Schema,
    tensor_schema: Schema,
    tensor: RecordBatch,
    wide_schema: Schema,
    wide: RecordBatch,
}

fn data() -> Data {
    let schema = schema(&[
        ("id", TypeSpec::Int),
        ("x", TypeSpec::Float),
        ("y", TypeSpec::Float),
        ("s", TypeSpec::Str),
    ]);
    let floats =
        |value: fn(i64) -> f64| Arc::new(Float64Array::from_iter_values((0..ROWS).map(value))) as ArrayRef;
    let columns = vec![
        ints(0..ROWS),
        floats(|i| i as f64 * 0.5),
        floats(|i| (i * 7919 % 1_000_003) as f64),
        texts((0..ROWS).map(|i| format!("row{}", i % 1000))),
    ];
    let rows = batch(&schema, columns);
    let derived = support::schema(&[("id", TypeSpec::Int), ("z", TypeSpec::Float)]);
    let tensor_schema = support::schema(&[("x", TypeSpec::Tensor(vec!["f32".into(), "768".into()]))]);
    let values = Float32Array::from_iter_values((0..8192 * 768).map(|i| (i % 251) as f32));
    let item = Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, false));
    let tensor: ArrayRef = Arc::new(FixedSizeListArray::new(item, 768, Arc::new(values), None));
    let tensor = batch(&tensor_schema, vec![tensor]);
    let names: Vec<_> = (0..50).map(|i| format!("c{i}")).collect();
    let wide_schema = support::schema(&names.iter().map(|n| (n.as_str(), TypeSpec::Int)).collect::<Vec<_>>());
    let wide =
        batch(&wide_schema, (0..50).map(|c| ints((0..200_000).map(move |i| (i + c) * 7919))).collect());
    Data { schema, rows, derived, tensor_schema, tensor, wide_schema, wide }
}

/// Write a table, derive another from it, optionally publish both, and read the result.
async fn two_stages(store: &TableStore, objects: &Counted, data: &Data, commits: bool) {
    let first = store.write_table(write(&data.schema, vec![data.rows.clone()])).await.unwrap();
    let req = ScanRequest { projection: Some(vec![0, 1, 2]), ..request(&first, &data.schema) };
    let derive = |rows: RecordBatch| {
        let (x, y) =
            (rows.column(1).as_primitive::<Float64Type>(), rows.column(2).as_primitive::<Float64Type>());
        let z = Float64Array::from_iter_values(x.values().iter().zip(y.values()).map(|(x, y)| x * 2.0 + y));
        batch(&data.derived, vec![rows.column(0).clone(), Arc::new(z)])
    };
    let derived = read_all(store, req, PersistMode::Stored).await.into_iter().map(derive).collect();
    let second = store.write_table(write(&data.derived, derived)).await.unwrap();
    if commits {
        publish(store, objects, "main", commit([(target("a"), first), (target("b"), second.clone())], "run"))
            .await;
    }
    let result = read_all(store, request(&second, &data.derived), PersistMode::Stored).await;
    assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), ROWS as usize);
}

async fn run(repeat: usize, latency_ms: u64) {
    let data = &data();
    // Without a slab every read is cold. The other store has one, and `disk` tables enter it at once.
    let Fixture { objects, store, .. } = &fixture(0);
    let warm = &fixture(1 << 30);
    objects.set_latency(latency_ms);
    warm.objects.set_latency(latency_ms);
    println!("\nTensorlane, {latency_ms} ms per request, median of {repeat}");
    measure("two_stages/tables_only", repeat, objects, async || {
        two_stages(store, objects, data, false).await
    })
    .await;
    measure("two_stages/with_commit", repeat, objects, async || two_stages(store, objects, data, true).await)
        .await;

    // The same on a node with a slab, which holds the indexes from the moment they are written.
    measure("two_stages/slab", repeat, &warm.objects, async || {
        two_stages(&warm.store, &warm.objects, data, false).await
    })
    .await;

    let table = warm.store.write_table(write(&data.schema, vec![data.rows.clone()])).await.unwrap();
    read_all(&warm.store, request(&table, &data.schema), PersistMode::Disk).await;
    measure("read_again/slab", repeat, &warm.objects, async || {
        read_all(&warm.store, request(&table, &data.schema), PersistMode::Disk).await;
    })
    .await;

    let mut tensor = TableRoot::default();
    measure("tensor_write", repeat, objects, async || {
        tensor = store.write_table(write(&data.tensor_schema, vec![data.tensor.clone()])).await.unwrap();
    })
    .await;
    let last = |batches: Vec<RecordBatch>| {
        let values = batches[batches.len() - 1].column(0).as_fixed_size_list().values().clone();
        assert_eq!(
            values.as_primitive::<Float32Type>().values().last(),
            Some(&((8192 * 768 - 1) as f32 % 251.0))
        );
    };
    measure("tensor_read/cold", repeat, objects, async || {
        last(read_all(store, request(&tensor, &data.tensor_schema), PersistMode::Stored).await);
    })
    .await;
    let cached = warm.store.write_table(write(&data.tensor_schema, vec![data.tensor.clone()])).await.unwrap();
    read_all(&warm.store, request(&cached, &data.tensor_schema), PersistMode::Disk).await;
    measure("tensor_read/slab", repeat, &warm.objects, async || {
        last(read_all(&warm.store, request(&cached, &data.tensor_schema), PersistMode::Disk).await);
    })
    .await;

    let wide = store.write_table(write(&data.wide_schema, vec![data.wide.clone()])).await.unwrap();
    measure("project_2_of_50/cold", repeat, objects, async || {
        let req = ScanRequest { projection: Some(vec![40, 7]), ..request(&wide, &data.wide_schema) };
        read_all(store, req, PersistMode::Stored).await;
    })
    .await;

    let dir = tempfile::tempdir().unwrap();
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let python = std::env::var_os("TL_PARITY_PYTHON").map(PathBuf::from);
    let python = python.unwrap_or_else(|| here.join("../../../sdks/python/.venv/bin/python"));
    let script = Command::new(python)
        .arg(here.join("tests/parity.py"))
        .arg(dir.path())
        .args([repeat.to_string(), latency_ms.to_string()])
        .output()
        .unwrap();
    assert!(script.status.success(), "{}", String::from_utf8_lossy(&script.stderr));
    println!("Python, {latency_ms} ms per request, median of {repeat}");
    for line in String::from_utf8(script.stdout).unwrap().lines() {
        let [name, time, reads, writes] = line.split(' ').collect::<Vec<_>>()[..] else { panic!("{line}") };
        println!("{name:<36}{time:>9} ms {reads:>4} GET {writes:>3} PUT");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark, for release builds"]
async fn parity() {
    run(7, 0).await;
    run(3, 200).await;
}
