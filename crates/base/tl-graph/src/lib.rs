//! Checked computations, schemas, anonymous identities and source names.
//! Data only. Compilation keeps the serializable graph separate from local names.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, digest};
mod bindings;
pub use bindings::OpSource;
mod iteration;
pub use iteration::{Iteration, LoopStage, UNTIL_COLUMN, iteration, last_calls, until_hash};
mod schema;
pub use schema::{
    ROW_COLUMNS, SYSTEM_COLUMNS, TENSOR_ELEMENTS, TensorLayout, can_widen, check_stored, schema_hash,
    system_type, tensor_element, tensor_layout,
};
/// A checked graph and its local names. Only the graph crosses the persistence boundary.
#[derive(Clone, Debug)]
pub struct Compilation {
    pub graph: DesiredGraph,
    pub names: SourceMap,
}

pub type NodeId = LineageId;
pub type ActorId = Hash;
pub type PortId = String;
pub type SlotKey = String;
/// A logical ordering edge. Its value is the preceding actor execution,
/// never a row domain or argument in the current call.
pub const ACTOR_STATE: &str = "$actor";

/// A loop may import the state of several independent declarations.
pub fn is_actor_slot(slot: &str) -> bool {
    slot == ACTOR_STATE || slot.starts_with("$actor:")
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LineageId(pub Hash);

impl std::fmt::Display for LineageId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetPort {
    pub node: NodeId,
    pub port: Option<PortId>,
}

impl TargetPort {
    pub fn version_hash(&self, reference: &str) -> Hash {
        digest("version", [self.node.0.as_str(), reference].into_iter().chain(self.port.as_deref()))
    }
}

/// Columns are ordinal within the port. No dependence on source spelling.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputRef {
    pub node: NodeId,
    pub port: Option<PortId>,
    pub column: Option<usize>,
}
impl InputRef {
    pub fn target(&self) -> TargetPort {
        TargetPort { node: self.node.clone(), port: self.port.clone() }
    }
    pub fn at(&self, index: usize) -> Self {
        Self { column: Some(index), ..self.clone() }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PortRef {
    /// Source origins belong to occurrences. Equal lineages can have different store policies.
    pub origins: Set<String>,
    pub column_origins: Map<String, Set<String>>,
    pub row: InputRef,
    pub columns: Map<String, InputRef>,
    pub schema: Schema,
    pub temp: Set<String>,
    pub ephemeral: bool,
}
impl PortRef {
    /// The table without its temporary columns, of which nothing is kept.
    pub fn stored(mut self) -> Self {
        for name in std::mem::take(&mut self.temp) {
            self.schema.retain(|field| field.name != name);
            self.columns.remove(&name);
            self.column_origins.remove(&name);
        }
        self
    }
}

/// Deliberately non-serializable. Display names never become catalog keys.
#[derive(Clone, Debug, Default)]
pub struct SourceMap {
    /// Only a declaration can authorize edits. Aliases never enter this set.
    pub editable: Set<String>,
    /// Declarations without a `tl.lock` root ID. They compile for checks and
    /// the editor under a provisional identity that a run refuses to store.
    pub unlocked: Set<String>,
    pub actors: Map<String, ActorId>,
    /// An unselected historical occurrence cannot label a resolved result
    /// merely because the same two names are aliases in today's source.
    pub unresolved: Set<String>,
    /// Local binding names for resolving historical references in archived source.
    pub historical: Map<NodeId, Set<String>>,
    pub tables: Map<String, PortRef>,
    pub ops: Map<String, Set<NodeId>>,
    /// The nodes that each file creates, not those it only names.
    pub sources: Map<String, Set<NodeId>>,
    /// A row-local call over a spread runs once per writer. Its binding names
    /// the spread of the results: this maps that node to the calls in writer
    /// order, so a cache program on the binding reaches the calls.
    pub spreads: Map<NodeId, Vec<NodeId>>,
    /// Implementation details follow the executable hash across KEEP remaps.
    pub implementations: Map<Hash, OpSource>,
    pub definitions: Map<String, (String, usize)>,
    /// Fn calls that produced a node, outermost first. Presentation only:
    /// spans never enter an op hash, call key or other fingerprint. A node
    /// shared by several identical calls keeps the first chain recorded.
    pub expansions: Map<NodeId, Vec<ExpansionFrame>>,
    /// The chain of each module-level output bound from a fn call.
    pub table_expansions: Map<String, Vec<ExpansionFrame>>,
}

/// A byte range in one source file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceSpan {
    pub file: String,
    pub start: usize,
    pub end: usize,
}

/// One fn call: the call statement in its caller and the statement in the
/// fn body that produced the value at this level.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpansionFrame {
    pub function: String,
    pub call: SourceSpan,
    pub body: SourceSpan,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DesiredGraph {
    pub nodes: Map<NodeId, OpNode>,
    pub actors: Map<ActorId, ActorSpec>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum PersistMode {
    Ephemeral,
    Auto,
    Stored,
    Disk,
}

impl PersistMode {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "temp" => Some(Self::Ephemeral),
            "auto" => Some(Self::Auto),
            "store" => Some(Self::Stored),
            "disk" => Some(Self::Disk),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ephemeral => "temp",
            Self::Auto => "auto",
            Self::Stored => "store",
            Self::Disk => "disk",
        }
    }

    pub fn durable(self) -> bool {
        !matches!(self, Self::Ephemeral)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Runtime {
    Python,
    Rust,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ComputeShape {
    Once,
    Map1To1,
    Expand1ToN,
    Reduce,
    ManyToMany,
    Source,
}

pub type TuneHints = Map<String, String>;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorSpec {
    pub call: CallSpec,
    pub deterministic: bool,
    pub hints: TuneHints,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum InputSpec {
    Editable,
    Inline(std::sync::Arc<Vec<Vec<String>>>),
    External {
        format: String,
        uri: String,
    },
    Version {
        source: TargetPort,
        reference: String,
    },
    /// The archived port is already in its own KEEP namespace. A current
    /// branch-local KEEP cannot rewrite this producer.
    PinnedVersion {
        source: TargetPort,
        commit: String,
        reference: String,
        sites: Set<u64>,
    },
    Feedback(usize),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlSpec {
    pub query: String,
    pub incremental: bool,
    /// Query-scoped and volatile functions need fresh execution on each run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub volatile: bool,
    /// A filtered direct column projection.
    pub mask: bool,
    /// Row-local expressions with a WHERE clause retain membership,
    /// but their output values cannot be read from the parent columns.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub computed_filter: bool,
    /// Simple column projection with exactly one output per input in input order.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub aligned: bool,
    pub columns: Vec<Vec<String>>,
    /// Source slots whose system fields contribute observable provenance.
    #[serde(default, skip_serializing_if = "Set::is_empty")]
    pub system_inputs: Set<SlotKey>,
    /// Slots requiring writer history. True additionally requests parent proofs.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub provenance: Map<SlotKey, bool>,
}
impl SqlSpec {
    pub fn observes_runtime(name: &str) -> bool {
        matches!(
            name.to_ascii_lowercase().as_str(),
            "now"
                | "current_timestamp"
                | "current_date"
                | "today"
                | "current_time"
                | "clock_timestamp"
                | "statement_timestamp"
                | "transaction_timestamp"
                | "localtime"
                | "localtimestamp"
                | "timeofday"
                | "random"
                | "rand"
                | "uuid"
                | "gen_random_uuid"
                | "uuid_generate_v4"
                | "version"
                | "file_row_index"
                | "input_file_name"
        )
    }

    pub fn filtered(&self) -> bool {
        self.mask || self.computed_filter
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum OpKind {
    Input(InputSpec),
    Sql(SqlSpec),
    Union,
    Compute {
        shape: ComputeShape,
        runtime: Runtime,
        call: Box<CallSpec>,
    },
    Loop {
        body: Box<DesiredGraph>,
        stop_cond: Option<String>,
        max_iters: Option<u32>,
        bindings: LoopBindings,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpNode {
    pub id: NodeId,
    pub kind: OpKind,
    pub inputs: Map<SlotKey, InputRef>,
    pub actors: Vec<ActorId>,
    pub outputs: Map<PortId, Schema>,
    pub op_hash: Hash,
    pub persist: PersistMode,
    pub hints: TuneHints,
}
/// Hash operation semantics and the ordered, projected dependencies.
pub fn lineage(op: &str, inputs: &Map<SlotKey, InputRef>) -> LineageId {
    bindings::lineage(op, inputs)
}
impl DesiredGraph {
    pub fn insert(&mut self, mut node: OpNode) -> Result<NodeId> {
        let id = lineage(&node.op_hash, &node.inputs);
        if let Some(prior) = self.nodes.get_mut(&id) {
            if !same_outputs(&prior.outputs, &node.outputs) {
                return Err(Error::Schema("conflicting output types for the same operation".into()));
            }
            prior.persist = prior.persist.max(node.persist);
        } else {
            node.id = id.clone();
            self.nodes.insert(id.clone(), node);
        }
        Ok(id)
    }
}

/// Display names are local projections of the same ordered physical fields.
pub fn same_outputs(left: &Map<PortId, Schema>, right: &Map<PortId, Schema>) -> bool {
    left.keys().eq(right.keys())
        && left
            .values()
            .zip(right.values())
            .all(|(a, b)| a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.key == y.key && x.ty == y.ty))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopExport {
    pub row: InputRef,
    pub columns: Vec<InputRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopBindings {
    pub exports: Map<PortId, LoopExport>,
    pub stop_inputs: Map<SlotKey, InputRef>,
    /// The output port of each state, by placeholder index. Two tables can
    /// hold the same rows, so the rows do not name the state.
    pub feedback: Vec<PortId>,
}

mod call;
pub use call::{
    Arg, CallSpec, Delivery, InputOrder, InvocationScope, OutputDelivery, Projection, RankAssignment,
};
mod delivery;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TypeSpec {
    Str,
    Int,
    Float,
    Bool,
    Bytes,
    Blob,
    Timestamp,
    Tensor(Vec<String>),
    List(Box<TypeSpec>),
    Nullable(Box<TypeSpec>),
    Named(String),
    /// A bound list element retains its exported name and declaration order.
    Record(String, Schema),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub name: String,
    pub ty: TypeSpec,
    pub key: bool,
}
pub type Schema = Vec<Field>;
impl Field {
    pub fn new(name: impl Into<String>, ty: TypeSpec) -> Self {
        Self { name: name.into(), ty, key: false }
    }
}
