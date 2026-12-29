//! What a unit computes. A `WorkUnit` only names its stage, so the host of the run resolves the rest.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_core::{Map, Result, invalid};
use tl_exec::{AssignedUnit, BucketKey, CheckpointRef, UnitRef};
use tl_graph::{CallSpec, InvocationScope, NodeId, OpKind, OpNode, PersistMode, PortId, Schema};
use tl_sql::RowProvenance;
use tl_types::{
    BlobKey, CasToken, Extent, OriginId, RowFilter, StageId, StageWork, TableRoot, TargetKey, WorkKind,
    WorkUnit, WorkVolume,
};

use crate::process::{SubprocessOp, UnitEvidence, UnitLogs};
use crate::{AdmissionBudget, OpProcess};

/// Looks up the stages of the runs that this worker serves.
#[async_trait]
pub trait StageResolver: Send + Sync {
    async fn resolve(&self, unit: &WorkUnit) -> Result<StageSpec>;
}

/// The user code of a compute stage.
#[derive(Clone)]
pub enum Operator {
    /// Runs in this process, one batch at a time.
    Local(Arc<dyn OpProcess>),
    /// Runs in a worker process, which can also stream iterators, keep an actor and name failed rows.
    Process(Arc<SubprocessOp>),
}

/// Where the rows of one input table are.
#[derive(Clone, Debug)]
pub enum InputSource {
    /// A sealed table. The origins are those of the commit that lists it, and empty means the local store.
    /// `persist` is that of the table, and decides which local cache its data belongs to.
    Table { root: Box<TableRoot>, rows: Option<Range<u64>>, origins: Vec<OriginId>, persist: PersistMode },
    /// The chunks in `WorkUnit::inputs`, block by block and with the columns in order, as in the receipt of
    /// a stage with one port. Only one input of a unit can use them.
    Extents { first_row: u64 },
    /// The partition of this unit in a shuffled stage of the same run.
    Shuffle { stage: StageId },
}

/// Names the rows of an input, whose IDs only the owner of the table knows.
pub trait RowIdentities: std::fmt::Debug + Send + Sync {
    /// The columns `_pos` and `_id` of these table rows, as `tl_graph::ROW_COLUMNS` declares them.
    fn page(&self, rows: Range<u64>) -> Result<RecordBatch>;
}

/// Where the rows of an input come from.
#[derive(Clone, Debug)]
pub struct InputProvenance {
    pub identities: Arc<dyn RowIdentities>,
    pub rows: Arc<RowProvenance>,
}

#[derive(Clone, Debug)]
pub struct InputTable {
    pub schema: Schema,
    pub source: InputSource,
    /// Required if a query reads `_id`, `_source` or another system column of this input.
    pub provenance: Option<InputProvenance>,
    /// Places of the blobs in rows that come from `Extents` or a `Shuffle`. A table knows its own.
    pub blobs: Arc<Map<BlobKey, Extent>>,
    /// Table rows that belong to the driving rows, in order, if those are not the rows of this table. Arguments
    /// that all calls share still get the others too.
    pub picked: Option<Vec<Range<u64>>>,
}

impl InputTable {
    /// A table without blobs or provenance.
    pub fn new(schema: Schema, source: InputSource) -> Self {
        Self { schema, source, provenance: None, blobs: Arc::default(), picked: None }
    }

    /// Table row of the first row that this input delivers, if its rows have a fixed place.
    pub(crate) fn first_row(&self) -> Option<u64> {
        match &self.source {
            InputSource::Table { rows, .. } => Some(rows.as_ref().map_or(0, |rows| rows.start)),
            InputSource::Extents { first_row } => Some(*first_row),
            InputSource::Shuffle { .. } => None,
        }
    }
}

/// What a grouped stage replaces, and the versions of its inputs that this was computed from. The caller has to
/// know that all inputs whose rows are not grouped are still the same.
#[derive(Clone, Debug)]
pub struct EarlierResult {
    pub inputs: Map<TargetKey, InputTable>,
    pub ports: Map<PortId, EarlierTable>,
}

#[derive(Clone, Debug)]
pub struct EarlierTable {
    pub rows: InputTable,
    /// A single column with the number of rows of each group, unless each has one.
    pub counts: Option<InputTable>,
}

/// Send the output to other peers by key. Every peer has at most one producing unit per stage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShuffleOutput {
    pub partitions: u32,
    /// Columns of the key. Without any, all rows go to the partition with the number of the unit.
    pub keys: Vec<usize>,
}

/// The slot whose rows are the parents of the output. Filters and projections that read system columns have them
/// too, although they cannot follow another stage.
pub(crate) fn parents(op: &OpNode) -> Option<&'static str> {
    op.stream_driver().or(match &op.kind {
        OpKind::Sql(spec) if spec.filtered() || spec.aligned => Some("$in0"),
        _ => None,
    })
}

/// Everything about a stage that is not in the unit itself.
pub struct StageSpec {
    pub operation: Arc<OpNode>,
    pub work: StageWork,
    /// Scope of the packs, which limits who may read them.
    pub scope: String,
    /// Tables that the operation reads. In a chain, the output of the previous stage is left out.
    pub inputs: Map<TargetKey, InputTable>,
    /// Reserved while the stage runs, by each of its worker processes, and never exceeded by what this process keeps for it. A stage that names
    /// no RAM gets a small default. The disk holds output that waits for the store, arguments that wait for
    /// each other, spilled queries and blobs. Without any, output and queries stay in RAM, and for the others a
    /// part of the node's disk is reserved.
    pub resources: AdmissionBudget,
    /// Required for compute stages.
    pub operator: Option<Operator>,
    /// Version of the file that the stage reads, if it is one.
    pub file_version: Option<CasToken>,
    /// State of an actor before this unit.
    pub actor_state: Option<Vec<u8>>,
    /// Checkpoints that the driver may continue from.
    pub checkpoints: Map<BucketKey, CheckpointRef>,
    /// The order in which the rows of a collected input became ready, by the name of the input. Only calls
    /// that ask for `InputOrder::Ready` see it.
    pub delivery: Map<String, Vec<u32>>,
    pub shuffle: Option<ShuffleOutput>,
    /// The earlier result of a grouped stage, of which unchanged groups are kept.
    pub earlier: Option<EarlierResult>,
    /// Gets what the worker processes of the stage write to stdout and stderr.
    pub logs: UnitLogs,
    /// What earlier runs left of the only call of the unit, which has to repeat it. Gets its own if it fails.
    pub evidence: Option<UnitEvidence>,
    /// Output of the previous stage in a chain.
    pub(crate) upstream_schema: Option<Schema>,
}

impl StageSpec {
    /// A stage without inputs, operator or reservation. The caller fills in what it has.
    pub fn new(operation: Arc<OpNode>, work: StageWork, scope: impl Into<String>) -> Self {
        Self {
            operation,
            work,
            scope: scope.into(),
            inputs: Map::new(),
            resources: AdmissionBudget::default(),
            operator: None,
            file_version: None,
            actor_state: None,
            checkpoints: Map::new(),
            delivery: Map::new(),
            shuffle: None,
            earlier: None,
            logs: UnitLogs::default(),
            evidence: None,
            upstream_schema: None,
        }
    }

    pub(crate) fn call(&self) -> Option<&CallSpec> {
        match &self.operation.kind {
            OpKind::Compute { call, .. } => Some(call),
            _ => None,
        }
    }

    /// Table row of the first driving row.
    pub(crate) fn first_row(&self) -> u64 {
        let driver = parents(&self.operation).and_then(|slot| self.operation.inputs.get(slot));
        let table = driver.and_then(|input| self.inputs.get(&TargetKey::from(input.target())));
        table.and_then(InputTable::first_row).unwrap_or(0)
    }

    /// Read the driving rows from the stage before this one.
    pub(crate) fn follow(&mut self, previous: &NodeId) -> Result<()> {
        let op = &self.operation;
        let upstream = vec![previous.clone()];
        let sides = op.inputs.iter().any(|(slot, input)| input.node == *previous && op.side_slot(slot));
        let filtered = !matches!(self.work.row_filter, RowFilter::All);
        if op.stream_driver().is_none() || !op.pulls_from(&upstream) || sides || filtered {
            return Err(invalid(format!("{} does not stream the rows of {previous}", op.id)));
        }
        self.work.work = WorkKind::Dynamic;
        self.work.volume = WorkVolume::Dynamic { blocked_by: upstream };
        Ok(())
    }

    /// Compute only `rows` of the driving rows.
    pub(crate) fn select(&mut self, rows: u64) -> Result<()> {
        match &mut self.work.work {
            WorkKind::Chunk { rows: all, .. } if rows <= *all => *all = rows,
            WorkKind::Dynamic => {}
            _ => return Err(invalid("only stages over single rows can compute a part of them")),
        }
        Ok(())
    }

    /// The logical unit that the driver of `tl-exec` expects for this work.
    pub(crate) fn assigned(&self, unit: &WorkUnit) -> Result<AssignedUnit> {
        let scope = self.call().map(|call| call.scope);
        let rows = |volume: &WorkVolume| match volume {
            WorkVolume::Exact { rows_upper_bound, .. } => Some(*rows_upper_bound),
            WorkVolume::Dynamic { .. } => None,
        };
        let (name, rows) = match &self.work.work {
            WorkKind::Chunk { key, rows } => (UnitRef::Chunk(key.clone()), Some(*rows)),
            WorkKind::Dynamic => (UnitRef::Chunk(unit.unit_key.0.clone()), None),
            WorkKind::Source if scope.is_some() => (UnitRef::Global, None),
            WorkKind::Source => (UnitRef::Chunk(self.operation.id.0.clone()), None),
            WorkKind::Bucketed if scope == Some(InvocationScope::Global) => {
                (UnitRef::Global, rows(&self.work.volume))
            }
            WorkKind::Bucketed => (UnitRef::Bucket(unit.partition.to_string()), rows(&self.work.volume)),
            WorkKind::Blocks(_) | WorkKind::Loop | WorkKind::Actor(_) => {
                return Err(invalid("the run owner has to divide this work into single units"));
            }
        };
        Ok(AssignedUnit { unit: name, rows })
    }
}
