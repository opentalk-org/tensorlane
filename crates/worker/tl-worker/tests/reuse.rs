//! Values that one unit computed and others reuse: who may, what it costs and when it is worth it.
mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use support::{Fixture, Numbers, by_row, compute, config, fixture, soon, table, target, unit, write};
use tl_core::{Map, digest};
use tl_graph::{ComputeShape, PersistMode, Runtime};
use tl_tables::Parts;
use tl_types::{ValueMode, ValuePolicy};
use tl_worker::Worker;

const ROWS: u64 = 64;

/// Squares whose calls are counted. The scope of the stage can change between units.
struct Squares {
    fixture: Fixture,
    calls: Arc<AtomicUsize>,
    scope: Arc<Mutex<&'static str>>,
}

impl Squares {
    async fn new(mode: ValueMode, cost: Duration) -> Self {
        let fixture = fixture(config());
        let root = write(&fixture.store, 0..ROWS as i64).await;
        let (calls, scope) = (Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new("main")));
        let (counter, current) = (calls.clone(), scope.clone());
        let square = Numbers::new(move |x| {
            counter.fetch_add(1, Ordering::SeqCst);
            // The work of the call.
            std::thread::sleep(cost);
            Ok(vec![x * x])
        });
        fixture.stages.add("square", move || {
            let op = compute("square", "numbers", ComputeShape::Map1To1, Runtime::Rust);
            let mut spec = by_row(op, ROWS);
            spec.scope = (*current.lock().unwrap()).into();
            spec.inputs.insert(target("numbers"), table(&root, 0..ROWS));
            spec.work.value_policy = Some(ValuePolicy { probe: mode, fill: mode });
            spec.work.answers = vec![digest("answers", ["square"])];
            spec.operator = square.operator();
            spec
        });
        Self { fixture, calls, scope }
    }

    /// Run the stage once. Returns its calls and the packs that it wrote.
    async fn run(&self, run: &str, scope: &'static str) -> (usize, u64) {
        *self.scope.lock().unwrap() = scope;
        let before = self.fixture.store.objects.packs();
        let work = unit(run, "square", PersistMode::Stored);
        let receipt = soon(self.fixture.worker.execute_unit(work)).await.unwrap();
        assert_eq!(self.fixture.read(&receipt).await, (0..ROWS as i64).map(|x| x * x).collect::<Vec<_>>());
        (self.calls.swap(0, Ordering::SeqCst), self.fixture.store.objects.packs() - before)
    }
}

#[tokio::test]
async fn values_travel_in_the_packs_of_the_output() {
    let squares = Squares::new(ValueMode::Force, Duration::ZERO).await;
    // One pack with the rows, the values, their cost and the index entries of all of them.
    assert_eq!(squares.run("first", "main").await, (ROWS as usize, 1));
    assert_eq!(squares.run("second", "main").await, (0, 1));
}

#[tokio::test]
async fn stored_values_name_the_operation_that_computed_them() {
    let squares = Squares::new(ValueMode::Force, Duration::ZERO).await;
    squares.run("first", "main").await;
    let tables = &squares.fixture.store.tables;
    let found = tables.add_cache_parts_by_op(&Map::new(), &mut Parts::default()).await.unwrap();
    let op = compute("square", "numbers", ComputeShape::Map1To1, Runtime::Rust);
    // Not the key of the values, which also stands for the types of the arguments.
    assert_eq!(found.keys().collect::<Vec<_>>(), [&Some(op.op_hash)]);
    assert!(found.values().all(|bytes| *bytes > 0));
}

#[tokio::test]
async fn values_never_cross_scopes() {
    let squares = Squares::new(ValueMode::Force, Duration::ZERO).await;
    squares.run("first", "main").await;
    assert_eq!(squares.run("second", "other").await.0, ROWS as usize, "not readable there");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_measured_cost_turns_reuse_on() {
    let squares = Squares::new(ValueMode::Auto, Duration::from_millis(3)).await;
    assert_eq!(squares.run("first", "main").await.0, ROWS as usize);
    assert_eq!(squares.run("second", "main").await.0, 0, "the first run told what a call costs");
}
