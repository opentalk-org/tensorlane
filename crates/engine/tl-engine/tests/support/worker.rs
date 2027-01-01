//! Workers that run Python calls as closures, or in the real worker process of the SDK.
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use async_trait::async_trait;
use futures_util::StreamExt;
use tl_core::{Error, Map, Result, invalid};
use tl_engine::{
    ActorOutcome, ActorTurn, EarlierPort, EngineStores, Feed, RowLabels, UnitExecutor, UnitInput, UnitRequest,
};
use tl_graph::{OpKind, Runtime};
use tl_types::{PackReceipt, WorkUnit};
use tl_worker::{
    AdmissionBudget, EarlierResult, EarlierTable, FrameMode, FusedStage, InputProvenance, InputSource,
    InputTable, Launch, LocalWorker, LoopMetricPoint, MetricCollector, OpProcess, Operator, ProcessConfig,
    RowIdentities, StageResolver, StageSpec, SubprocessOp, UnitReport, WorkerConfig,
};

/// The environment of the SDK, whose worker runs `strict`. Only a worker process can name the rows that failed.
const PYTHON: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../sdks/python/.venv/bin/python");

pub fn has_python() -> bool {
    let found = Path::new(PYTHON).exists();
    if !found {
        println!("skipped: there is no {PYTHON}");
    }
    found
}

type Step = Arc<dyn Fn(i64) -> Result<Vec<i64>> + Send + Sync>;

/// Bodies of the functions in `OPS`, which a test can change like a user changes the world around them.
#[derive(Clone, Default)]
pub struct Calls {
    steps: Arc<Mutex<Map<String, Step>>>,
    /// Arguments of all calls so far.
    seen: Arc<Mutex<Map<String, Vec<i64>>>>,
    /// Functions that never answer, and who to tell when one starts.
    stuck: Arc<Mutex<Map<String, tokio::sync::mpsc::UnboundedSender<()>>>>,
    /// Receipts of the units that ran in chains.
    chains: Arc<Mutex<Vec<Vec<PackReceipt>>>>,
    /// What the workers measure.
    meters: Arc<Mutex<Vec<MetricCollector>>>,
}

impl Calls {
    /// What the Python source says.
    pub fn usual() -> Self {
        let calls = Self::default();
        calls.set("double", |x| Ok(vec![x * 2]));
        calls.set("inc", |x| Ok(vec![x + 1]));
        for same in ["picky", "slow", "total"] {
            calls.set(same, |x| Ok(vec![x]));
        }
        calls.set("count_to", |x| Ok((1..=x).collect()));
        calls
    }

    pub fn set(&self, name: &str, step: impl Fn(i64) -> Result<Vec<i64>> + Send + Sync + 'static) {
        self.steps.lock().unwrap().insert(name.into(), Arc::new(step));
    }

    /// Arguments of a function since the last question.
    pub fn take(&self, name: &str) -> Vec<i64> {
        let mut seen = self.seen.lock().unwrap().remove(name).unwrap_or_default();
        seen.sort_unstable();
        seen
    }

    /// Chains of units since the last question.
    pub fn chains(&self) -> Vec<Vec<PackReceipt>> {
        std::mem::take(&mut self.chains.lock().unwrap())
    }

    /// What the ends of loop iterations reported.
    pub fn loop_points(&self) -> Vec<LoopMetricPoint> {
        self.meters.lock().unwrap().iter().flat_map(|meter| meter.recent_loop_points(100)).collect()
    }

    pub fn hang(&self, name: &str) -> tokio::sync::mpsc::UnboundedReceiver<()> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        self.stuck.lock().unwrap().insert(name.into(), sender);
        receiver
    }

    pub fn release(&self, name: &str) {
        self.stuck.lock().unwrap().remove(name);
    }
}

struct Function {
    name: String,
    /// It gets all rows at once.
    whole: bool,
    calls: Calls,
}

#[async_trait]
impl OpProcess for Function {
    fn runtime(&self) -> Runtime {
        Runtime::Python
    }

    async fn invoke(&self, _: &WorkUnit, input: RecordBatch) -> Result<RecordBatch> {
        let stuck = self.calls.stuck.lock().unwrap().get(&self.name).cloned();
        if let Some(stuck) = stuck {
            stuck.send(()).map_err(tl_core::runtime)?;
            std::future::pending::<()>().await;
        }
        let column = input.column_by_name("pos:0").ok_or_else(|| invalid("no argument"))?;
        // An aggregate over no rows gets a column without a type.
        let column = column.as_primitive_opt::<Int64Type>();
        let mut args = column.map(|column| column.values().to_vec()).unwrap_or_default();
        if self.whole {
            args = vec![args.iter().sum()];
        }
        self.calls.seen.lock().unwrap().entry(self.name.clone()).or_default().extend(&args);
        let step = self.calls.steps.lock().unwrap().get(&self.name).cloned();
        let step = step.ok_or_else(|| invalid(format!("no body for {}", self.name)))?;
        let rows: Vec<_> = args.iter().map(|x| step(*x)).collect::<Result<_>>()?;
        let parents: Vec<_> = rows.iter().enumerate().map(|(i, r)| format!("{i}:{}", r.len())).collect();
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.into_iter().flatten()));
        let mut batch = RecordBatch::try_from_iter([("value", values)]).map_err(tl_core::runtime)?;
        batch.schema_metadata_mut().insert("tl.parents".into(), parents.join(";"));
        Ok(batch)
    }

    async fn invoke_actor(&self, _: &str, _: Option<&[u8]>, _: &str, _: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        Err(invalid("this function is no actor"))
    }
}

/// The IDs that the engine knows, as the worker asks for them.
#[derive(Debug)]
struct Labels(RowLabels);

impl RowIdentities for Labels {
    fn page(&self, rows: Range<u64>) -> Result<RecordBatch> {
        self.0.page(rows)
    }
}

fn table(input: UnitInput) -> InputTable {
    let root = Box::new(input.root);
    let (rows, origins, persist) = (input.rows, input.origins, input.persist);
    let mut table = InputTable::new(input.schema, InputSource::Table { root, rows, origins, persist });
    table.picked = input.picked;
    table.provenance = input.labels.map(|labels| InputProvenance {
        rows: labels.provenance.clone(),
        identities: Arc::new(Labels(labels)),
    });
    table
}

fn stored(port: EarlierPort) -> EarlierTable {
    EarlierTable { rows: table(port.rows), counts: port.counts.map(table) }
}

type UnitName = (String, String, u32, u32);

fn name(unit: &WorkUnit) -> UnitName {
    (unit.run_id.clone(), unit.stage.clone(), unit.partition, unit.attempt)
}

/// Hands the requests of the engine to the worker, which asks for the stage of each unit.
#[derive(Default)]
struct Requests {
    open: Mutex<Map<UnitName, UnitRequest>>,
    calls: Calls,
    /// Where the Python source is.
    code: PathBuf,
}

#[async_trait]
impl StageResolver for Requests {
    async fn resolve(&self, unit: &WorkUnit) -> Result<StageSpec> {
        let request = self.open.lock().unwrap().get(&name(unit)).cloned();
        let request = request.ok_or_else(|| invalid("unknown unit"))?;
        let mut spec = StageSpec::new(request.operation.clone(), request.work, request.scope);
        for (target, input) in request.inputs {
            spec.inputs.insert(target, table(input));
        }
        spec.earlier = request.earlier.map(|earlier| EarlierResult {
            inputs: earlier.inputs.into_iter().map(|(target, input)| (target, table(input))).collect(),
            ports: earlier.ports.into_iter().map(|(name, port)| (name, stored(port))).collect(),
        });
        spec.file_version = request.file_version;
        spec.actor_state = request.actor_state;
        spec.resources = AdmissionBudget { cpu_millis: 100, ram_bytes: 1 << 20, ..Default::default() };
        if let OpKind::Compute { call, .. } = &request.operation.kind {
            spec.operator = Some(if matches!(call.symbol.as_str(), "strict" | "tally" | "repeat") {
                Operator::Process(Arc::new(SubprocessOp::new(ProcessConfig {
                    launch: Launch::python(PYTHON, &self.code),
                    operation: request.operation.clone(),
                    secrets: Map::new(),
                    memory_bytes: 512 << 20,
                    scratch_bytes: 4 << 30,
                    timeout: Some(Duration::from_secs(60)),
                    frames: FrameMode::default(),
                    logs: false,
                })?))
            } else {
                let whole = call.scope != tl_graph::InvocationScope::Row;
                let function = Function { name: call.symbol.clone(), whole, calls: self.calls.clone() };
                Operator::Local(Arc::new(function))
            });
        }
        Ok(spec)
    }
}

pub struct Worker {
    requests: Arc<Requests>,
    worker: LocalWorker,
}

impl Worker {
    pub fn new(peer: &str, stores: &EngineStores, calls: &Calls, dir: &Path) -> Self {
        let requests =
            Arc::new(Requests { calls: calls.clone(), code: dir.join("code"), ..Requests::default() });
        let budget = AdmissionBudget {
            cpu_millis: 8000,
            ram_bytes: 1 << 30,
            disk_bytes: 1 << 30,
            ..Default::default()
        };
        let scratch = dir.join("worker");
        std::fs::create_dir_all(&scratch).unwrap();
        let config = WorkerConfig::new(peer, budget);
        let worker = LocalWorker::new(config, stores.tables(), requests.clone(), scratch).unwrap();
        calls.meters.lock().unwrap().push(worker.collector().clone());
        Self { requests, worker }
    }
}

#[async_trait]
impl UnitExecutor for Worker {
    async fn execute(&self, request: UnitRequest) -> Result<PackReceipt> {
        let mut receipts = self.execute_fused(vec![request]).await?;
        receipts.pop().ok_or_else(|| invalid("the worker returned nothing"))
    }

    fn fuses(&self) -> bool {
        true
    }

    async fn execute_fused(&self, chain: Vec<UnitRequest>) -> Result<Vec<PackReceipt>> {
        let units: Vec<_> = chain.iter().map(|request| request.unit.clone()).collect();
        let requests = chain.into_iter().map(|request| (name(&request.unit), request));
        self.requests.open.lock().unwrap().extend(requests);
        let reports = match units.as_slice() {
            [unit] => self.worker.run_unit(unit.clone()).await.map(|report| vec![report]),
            _ => {
                let limits = (4096, 1 << 20);
                let fused = FusedStage {
                    stages: units.clone(),
                    micro_batch_rows: limits.0,
                    micro_batch_bytes: limits.1,
                };
                self.worker.run_fused(fused).await
            }
        };
        self.requests.open.lock().unwrap().retain(|open, _| units.iter().all(|unit| name(unit) != *open));
        let receipts: Vec<_> = reports?.into_iter().map(UnitReport::into_receipt).collect();
        if receipts.len() > 1 {
            self.requests.calls.chains.lock().unwrap().push(receipts.clone());
        }
        Ok(receipts)
    }

    /// A counter: every call adds its payload to the state.
    async fn invoke_actor(&self, turn: ActorTurn) -> Result<ActorOutcome> {
        let number = |data: &[u8]| std::str::from_utf8(data).ok()?.parse::<i64>().ok();
        let state = turn.state.as_deref().map_or(Some(0), number).ok_or_else(|| invalid("bad state"))?;
        let step = number(&turn.payload).ok_or_else(|| Error::Call("not a number".into()))?;
        let next = (state + step).to_string().into_bytes();
        Ok(ActorOutcome { state: next.clone(), reply: next })
    }

    /// The same counter, which adds each value and yields its new state.
    async fn feed_actor(&self, turn: ActorTurn, mut feed: Feed) -> Result<ActorOutcome> {
        let mut last = self.invoke_actor(turn.clone()).await?;
        while let Some(value) = feed.values.next().await {
            let turn = ActorTurn { state: Some(last.state.into()), payload: value?, ..turn.clone() };
            last = self.invoke_actor(turn).await?;
            (feed.yields)(last.reply.clone()).await?;
        }
        Ok(last)
    }

    async fn cancel_run(&self, run_id: &str) -> u64 {
        self.worker.cancel_run(run_id).await
    }
}
