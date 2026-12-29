//! Integer stages over a real store, and a worker that runs them.
#![allow(dead_code, reason = "each test binary uses a part")]
pub mod store;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use async_trait::async_trait;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, Field, InputRef, InvocationScope, LineageId, OpKind, OpNode,
    OutputDelivery, PersistMode, Projection, Runtime, SqlSpec, TypeSpec,
};
use tl_tables::{Tables, WriteRequest};
use tl_types::{
    ActorCheckpoint, PackReceipt, StageWork, TableRoot, TargetKey, UnitKey, WorkKind, WorkUnit, WorkVolume,
};
use tl_worker::{
    AdmissionBudget, InputSource, InputTable, LocalWorker, OpProcess, Operator, StageResolver, StageSpec,
    WorkerConfig, read_receipt,
};

use store::Store;

pub const LIMIT: Duration = Duration::from_secs(30);

/// Fail instead of hanging.
pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future).await.expect("took too long")
}

/// Wait for a condition that another task or process brings about.
pub async fn until(what: &str, mut reached: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + LIMIT;
    while !reached() {
        assert!(std::time::Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub fn budget() -> AdmissionBudget {
    AdmissionBudget { cpu_millis: 4000, ram_bytes: 1 << 30, disk_bytes: 1 << 30, ..Default::default() }
}

pub fn node(name: &str) -> LineageId {
    LineageId(name.into())
}

pub fn target(name: &str) -> TargetKey {
    TargetKey { node: node(name), port: None }
}

pub fn value() -> Vec<Field> {
    vec![Field::new("value", TypeSpec::Int)]
}

pub fn ints(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

pub fn values(batches: &[RecordBatch]) -> Vec<i64> {
    let column = |batch: &RecordBatch| batch.column(0).as_primitive::<Int64Type>().values().to_vec();
    batches.iter().flat_map(column).collect()
}

/// An operation over the first column of `source`.
pub fn compute(name: &str, source: &str, shape: ComputeShape, runtime: Runtime) -> OpNode {
    let reduces = shape == ComputeShape::Reduce;
    let (domain, scope, delivery) = if reduces {
        ("group:0", InvocationScope::Global, Delivery::Iterator)
    } else {
        ("row", InvocationScope::Row, Delivery::Row)
    };
    let many = shape == ComputeShape::Expand1ToN;
    let row = InputRef { node: node(source), ..Default::default() };
    let arg = Arg::Input { value: Projection::Slot("pos:0".into()), domain: domain.into(), delivery };
    let call = CallSpec {
        file: "ops".into(),
        symbol: name.into(),
        scope,
        output: if many { OutputDelivery::Iterator } else { OutputDelivery::Single },
        args: Map::from([("pos:0".into(), arg)]),
        ..Default::default()
    };
    OpNode {
        id: node(name),
        kind: OpKind::Compute { shape, runtime, call: Box::new(call) },
        op_hash: tl_core::digest("test", [name]),
        inputs: Map::from([("pos:0".into(), row.at(0)), (domain.into(), row)]),
        outputs: Map::from([(String::new(), value())]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    }
}

/// A query over the column `value` of `numbers`, which it calls `$in0`.
pub fn sql(name: &str, query: &str, mask: bool, output: &str) -> OpNode {
    let spec = SqlSpec {
        query: query.into(),
        incremental: mask,
        volatile: false,
        mask,
        computed_filter: false,
        aligned: false,
        columns: vec![vec!["value".into()]],
        system_inputs: Default::default(),
        provenance: Map::new(),
    };
    let row = InputRef { node: node("numbers"), ..Default::default() };
    OpNode {
        id: node(name),
        kind: OpKind::Sql(spec),
        op_hash: tl_core::digest("test", [name]),
        inputs: Map::from([("$in0.0".into(), row.at(0)), ("$in0".into(), row)]),
        outputs: Map::from([(String::new(), vec![Field::new(output, TypeSpec::Int)])]),
        persist: PersistMode::Stored,
        actors: vec![],
        hints: Map::new(),
    }
}

pub fn work(op: &OpNode, work: WorkKind, rows: u64) -> StageWork {
    StageWork {
        node_id: op.id.clone(),
        canonical_op_hash: op.op_hash.clone(),
        work,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: rows },
        mask: Default::default(),
        row_filter: Default::default(),
        value_policy: None,
        answers: Vec::new(),
        sql_partitions: false,
    }
}

/// One stage over `rows` single rows.
pub fn by_row(op: OpNode, rows: u64) -> StageSpec {
    let work = work(&op, WorkKind::Chunk { key: "chunk".into(), rows }, rows);
    let mut spec = StageSpec::new(Arc::new(op), work, "main");
    spec.resources = AdmissionBudget { cpu_millis: 1000, ram_bytes: 1 << 20, ..Default::default() };
    spec
}

pub fn table(root: &TableRoot, rows: std::ops::Range<u64>) -> InputTable {
    let persist = PersistMode::Stored;
    let source =
        InputSource::Table { root: Box::new(root.clone()), rows: Some(rows), origins: Vec::new(), persist };
    InputTable::new(value(), source)
}

pub async fn write(store: &Store, numbers: std::ops::Range<i64>) -> TableRoot {
    let batch = RecordBatch::try_from_iter([("value", ints(numbers))]).unwrap();
    let request = WriteRequest {
        scope: "main".into(),
        schema: value(),
        persist: PersistMode::Stored,
        batches: vec![batch],
    };
    store.tables.write_table(request).await.unwrap()
}

type Build = Box<dyn Fn() -> StageSpec + Send + Sync>;

/// The stages of a test, by the name of their operation.
#[derive(Default)]
pub struct Stages(Mutex<Map<LineageId, Build>>);

impl Stages {
    pub fn add(&self, name: &str, build: impl Fn() -> StageSpec + Send + Sync + 'static) {
        self.0.lock().unwrap().insert(node(name), Box::new(build));
    }
}

#[async_trait]
impl StageResolver for Stages {
    async fn resolve(&self, unit: &WorkUnit) -> Result<StageSpec> {
        let stages = self.0.lock().unwrap();
        let build = stages.get(&unit.node).ok_or_else(|| invalid("unknown stage"))?;
        Ok(build())
    }
}

pub fn unit(run: &str, name: &str, persist: PersistMode) -> WorkUnit {
    WorkUnit {
        run_id: run.into(),
        stage: format!("{name}-stage"),
        node: node(name),
        partition: 0,
        attempt: 1,
        unit_key: UnitKey(format!("{name}-unit")),
        persist,
        inputs: Vec::new(),
        selected_parents: None,
        prefer_peers: Vec::new(),
    }
}

pub fn config() -> WorkerConfig {
    WorkerConfig::new("local", budget())
}

pub struct Fixture {
    pub store: Store,
    pub stages: Arc<Stages>,
    pub worker: Arc<LocalWorker>,
}

pub fn fixture(config: WorkerConfig) -> Fixture {
    let store = store::store();
    let stages = Arc::new(Stages::default());
    let scratch = store.dir.path().join("scratch");
    let worker = LocalWorker::new(config, store.tables.clone(), stages.clone(), scratch).unwrap();
    Fixture { store, stages, worker: Arc::new(worker) }
}

impl Fixture {
    pub async fn read(&self, receipt: &PackReceipt) -> Vec<i64> {
        let outputs = Map::from([(String::new(), value())]);
        values(&read_receipt(&self.store.storage, receipt, &outputs).await.unwrap()[""])
    }
}

type Step = Box<dyn Fn(i64) -> Result<Vec<i64>> + Send + Sync>;

/// An in-process operator from each number to any count of numbers. It remembers the size of every batch.
pub struct Numbers {
    step: Step,
    pub batches: Mutex<Vec<usize>>,
}

impl Numbers {
    pub fn new(step: impl Fn(i64) -> Result<Vec<i64>> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self { step: Box::new(step), batches: Mutex::default() })
    }

    pub fn operator(self: &Arc<Self>) -> Option<Operator> {
        Some(Operator::Local(self.clone()))
    }
}

#[async_trait]
impl OpProcess for Numbers {
    fn runtime(&self) -> Runtime {
        Runtime::Rust
    }

    async fn invoke(&self, _: &WorkUnit, input: RecordBatch) -> Result<RecordBatch> {
        self.batches.lock().unwrap().push(input.num_rows());
        let column = input.column_by_name("pos:0").ok_or_else(|| invalid("no argument"))?;
        let rows: Vec<_> = column
            .as_primitive::<Int64Type>()
            .values()
            .iter()
            .map(|x| (self.step)(*x))
            .collect::<Result<_>>()?;
        let parents: Vec<_> =
            rows.iter().enumerate().map(|(i, rows)| format!("{i}:{}", rows.len())).collect();
        let mut batch = RecordBatch::try_from_iter([("value", ints(rows.into_iter().flatten()))])
            .map_err(tl_core::runtime)?;
        batch.schema_metadata_mut().insert("tl.parents".into(), parents.join(";"));
        Ok(batch)
    }

    async fn invoke_actor(&self, _: &ActorCheckpoint, _: &str, _: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        Err(Error::Call("no actor".into()))
    }
}

/// An in-process operator that never answers. The channel tells when a call starts.
pub struct Stuck(pub tokio::sync::mpsc::UnboundedSender<()>);

#[async_trait]
impl OpProcess for Stuck {
    fn runtime(&self) -> Runtime {
        Runtime::Rust
    }

    async fn invoke(&self, _: &WorkUnit, _: RecordBatch) -> Result<RecordBatch> {
        self.0.send(()).map_err(tl_core::runtime)?;
        std::future::pending().await
    }

    async fn invoke_actor(&self, _: &ActorCheckpoint, _: &str, _: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        Err(Error::Call("no actor".into()))
    }
}

/// Adds everything up.
pub struct Sum;

#[async_trait]
impl OpProcess for Sum {
    fn runtime(&self) -> Runtime {
        Runtime::Rust
    }
    async fn invoke(&self, _: &WorkUnit, input: RecordBatch) -> Result<RecordBatch> {
        let column = input.schema().index_of("pos:0").map_err(tl_core::runtime)?;
        let total = values(&[input.project(&[column]).map_err(tl_core::runtime)?]).iter().sum();
        RecordBatch::try_from_iter([("value", ints([total]))]).map_err(tl_core::runtime)
    }
    async fn invoke_actor(&self, _: &ActorCheckpoint, _: &str, _: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        Err(Error::Call("no actor".into()))
    }
}
