//! What each unit computes, as the worker asks for it.
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_core::{Map, Result, invalid};
use tl_engine::{EarlierPort, RowLabels, UnitInput, UnitRequest};
use tl_graph::OpKind;
use tl_types::WorkUnit;
use tl_worker::{
    AdmissionBudget, EarlierResult, EarlierTable, InputProvenance, InputSource, InputTable, Operator,
    RowIdentities, StageResolver, StageSpec,
};

use super::capacity::needs;
use super::operators::Operators;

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

/// The requests that run right now.
pub struct Stages {
    open: Mutex<Map<UnitName, UnitRequest>>,
    operators: Arc<Operators>,
    total: AdmissionBudget,
}

/// Requests that are forgotten when this is dropped.
pub struct Open<'a> {
    stages: &'a Stages,
    names: Vec<UnitName>,
}

impl Drop for Open<'_> {
    fn drop(&mut self) {
        let mut open = self.stages.open.lock().unwrap_or_else(PoisonError::into_inner);
        for name in &self.names {
            open.remove(name);
        }
    }
}

impl Stages {
    pub fn new(operators: Arc<Operators>, total: AdmissionBudget) -> Self {
        Self { open: Mutex::default(), operators, total }
    }

    pub fn open(&self, requests: Vec<UnitRequest>) -> Open<'_> {
        let names = requests.iter().map(|request| name(&request.unit)).collect();
        let requests = requests.into_iter().map(|request| (name(&request.unit), request));
        self.open.lock().unwrap_or_else(PoisonError::into_inner).extend(requests);
        Open { stages: self, names }
    }
}

#[async_trait]
impl StageResolver for Stages {
    async fn resolve(&self, unit: &WorkUnit) -> Result<StageSpec> {
        let request = self.open.lock().unwrap_or_else(PoisonError::into_inner).get(&name(unit)).cloned();
        let request = request.ok_or_else(|| invalid("the engine asked for no such unit"))?;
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
        spec.logs = request.logs;
        spec.evidence = request.evidence;
        spec.resources = needs(&request.operation.kind, &request.operation.hints, &self.total)?;
        if let OpKind::Compute { .. } = &request.operation.kind {
            let operator = self.operators.get(&unit.run_id, request.operation, &request.secrets).await?;
            spec.operator = Some(Operator::Process(operator));
        }
        Ok(spec)
    }
}
