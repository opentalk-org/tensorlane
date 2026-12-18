//! Checked computations, schemas, anonymous identities and source names.
//! Data only. Compilation keeps the serializable graph separate from local names.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, digest};

mod bindings;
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
    pub row: InputRef,
    pub columns: Map<String, InputRef>,
    pub schema: Schema,
    pub temp: Set<String>,
    pub ephemeral: bool,
}
/// Deliberately non-serializable. Display names never become catalog keys.
#[derive(Clone, Debug, Default)]
pub struct SourceMap {
    /// Local binding names for resolving historical references in archived source.
    pub historical: Map<NodeId, Set<String>>,
    pub tables: Map<String, PortRef>,
    pub ops: Map<String, Set<NodeId>>,
    pub definitions: Map<String, (String, usize)>,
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
    Inline(Vec<Vec<String>>),
    External { format: String, uri: String },
    Version { source: TargetPort, reference: String },
    Feedback(usize),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlSpec {
    pub query: String,
    pub incremental: bool,
    pub mask: bool,
    pub columns: Vec<Vec<String>>,
    /// Source slots whose system fields contribute observable provenance.
    #[serde(default, skip_serializing_if = "Set::is_empty")]
    pub system_inputs: Set<SlotKey>,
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
    pub feedback: Vec<InputRef>,
}
impl LoopBindings {
    pub fn hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash {
        self.binding_hash(max, stop)
    }
    pub fn captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef> {
        self.outer_inputs(body)
    }
    pub fn inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef> {
        self.exports
            .values_mut()
            .flat_map(|out| std::iter::once(&mut out.row).chain(&mut out.columns))
            .chain(self.stop_inputs.values_mut())
            .chain(&mut self.feedback)
    }
}

// Invocation domains refer to slots in OpNode.inputs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum InvocationScope {
    Once,
    #[default]
    Row,
    Global,
    Keyed {
        keys: u32,
    },
    Window {
        keys: u32,
        count: u32,
    },
    Ranks {
        count: u32,
        assignment: RankAssignment,
    },
}

/// Membership affects logical results and cache identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RankAssignment {
    /// Assign zero-based input position i to rank i % count.
    RoundRobinV1,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputOrder {
    #[default]
    Input,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Delivery {
    Row,
    Batch,
    List,
    Iterator,
    Broadcast,
    Latest,
    Value,
}

/// After removing the physical batch envelope, interpret the outer type once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputDelivery {
    #[default]
    Single,
    List,
    Iterator,
    /// A positional tuple of independently sized lists.
    Independent,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallSpec {
    pub file: String,
    pub symbol: String,
    pub constructor: Map<String, Arg>,
    pub args: Map<String, Arg>,
    pub scope: InvocationScope,
    pub order: InputOrder,
    pub output: OutputDelivery,
    pub key: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Arg {
    Literal(String),
    Secret(String),
    List(Vec<Arg>),
    Tuple(Vec<Arg>),
    Record(String, Map<String, Arg>),
    Input { value: Projection, domain: SlotKey, delivery: Delivery },
}

/// Only an input with an explicit domain and delivery can read Arrow columns.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Projection {
    Slot(SlotKey),
    Record(String, Map<String, SlotKey>),
}

impl CallSpec {
    pub fn vectorized(&self) -> bool {
        self.args.values().any(|arg| matches!(arg, Arg::Input { delivery: Delivery::Batch, .. }))
    }

    /// Aligned columns share a domain. A cogroup supplies one domain per
    /// independent input and uses the union of their ordered key tuples.
    pub fn participants(&self) -> impl Iterator<Item = &SlotKey> {
        self.args.values().filter_map(|arg| match arg {
            Arg::Input { domain, delivery: Delivery::List | Delivery::Iterator, .. } => Some(domain),
            _ => None,
        })
    }

    pub fn group_slot(domain: &str, position: usize) -> SlotKey {
        format!("{domain}.by:{position}")
    }
}

impl OpNode {
    /// Named alternatives filter rows by record type. Numeric ports of a
    /// positional tuple preserve alignment unless delivery is Independent.
    pub fn routes_alternatives(&self) -> bool {
        matches!(self.kind, OpKind::Compute { .. })
            && self.outputs.len() > 1
            && !self.outputs.contains_key("0")
    }

    pub fn has_side_inputs(&self) -> bool {
        self.inputs.keys().any(|slot| slot.starts_with("side:"))
    }

    /// Domain and key slots drive the call. A side input and its projections
    /// are dependencies outside the driving domain.
    pub fn input_delivery(&self, slot: &str) -> Option<Delivery> {
        let OpKind::Compute { call, .. } = &self.kind else { return None };
        let mut path = slot.strip_prefix("side:").unwrap_or(slot).split('.');
        let mut arg = call.args.get(path.next()?)?;
        loop {
            arg = match arg {
                Arg::Input { delivery, .. } => return Some(*delivery),
                Arg::Record(_, fields) => fields.get(path.next()?)?,
                Arg::List(items) | Arg::Tuple(items) => items.get(path.next()?.parse::<usize>().ok()?)?,
                _ => return None,
            };
        }
    }
}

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
impl TypeSpec {
    pub fn accepts(&self, source: &Self) -> bool {
        if self == source {
            return true;
        }
        match (self, source) {
            (Self::Float, Self::Int) => true,
            (Self::List(a), Self::List(b)) | (Self::Nullable(a), Self::Nullable(b)) => a.accepts(b),
            (Self::Nullable(a), b) => a.accepts(b),
            _ => false,
        }
    }
}
