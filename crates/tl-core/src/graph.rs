use super::*;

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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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
    pub tables: Map<String, PortRef>,
    pub ops: Map<String, Set<NodeId>>,
    pub definitions: Map<String, (String, usize)>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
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
    Map1To1,
    Expand1ToN,
    Reduce,
    ManyToMany,
    Source,
}

pub type TuneHints = Map<String, String>;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActorSpec {
    pub call: CallSpec,
    pub deterministic: bool,
    pub hints: TuneHints,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CallSpec {
    pub file: String,
    pub symbol: String,
    pub constructor: Map<String, Arg>,
    pub args: Map<String, Arg>,
    pub key: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Arg {
    Literal(String),
    Secret(String),
    Slot(SlotKey),
    List(Vec<Arg>),
    Record(String, Map<String, Arg>),
    Stream(Box<Arg>, Map<String, String>),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum InputSpec {
    Editable,
    Inline(Vec<Vec<String>>),
    External { format: String, uri: String },
    Version { source: TargetPort, reference: String },
    Feedback(usize),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SqlSpec {
    pub query: String,
    pub incremental: bool,
    pub mask: bool,
    pub columns: Vec<Vec<String>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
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
pub fn lineage(op: &str, inputs: &Map<SlotKey, InputRef>) -> LineageId {
    let mut parts = vec![op.to_owned()];
    for (slot, input) in inputs {
        parts.extend([
            slot.clone(),
            input.node.0.clone(),
            input.port.clone().unwrap_or_default(),
            input.column.map(|n| n.to_string()).unwrap_or_default(),
        ]);
    }
    LineageId(digest("lineage", parts))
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
pub struct LoopExport {
    pub row: InputRef,
    pub columns: Vec<InputRef>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LoopBindings {
    pub exports: Map<PortId, LoopExport>,
    pub stop_inputs: Map<SlotKey, InputRef>,
    pub feedback: Vec<InputRef>,
}
impl LoopBindings {
    pub fn hash(&self, max: Option<u32>, stop: Option<&str>) -> Hash {
        let mut slots = Map::new();
        for (port, output) in &self.exports {
            slots.insert(format!("row:{port}"), output.row.clone());
            for (i, column) in output.columns.iter().enumerate() {
                slots.insert(format!("col:{port}:{i}"), column.clone());
            }
        }
        for (i, r) in self.feedback.iter().enumerate() {
            slots.insert(format!("feedback:{i}"), r.clone());
        }
        for (key, r) in &self.stop_inputs {
            slots.insert(format!("stop:{key}"), r.clone());
        }
        let limit = max.map(|n| n.to_string()).unwrap_or_default();
        digest("loop", [limit.as_str(), stop.unwrap_or_default(), &lineage("bindings", &slots).0])
    }
    pub fn captures(&self, body: &DesiredGraph) -> Map<SlotKey, InputRef> {
        let inputs = body.nodes.values().flat_map(|node| node.inputs.values());
        let exports = self.exports.values().flat_map(|out| std::iter::once(&out.row).chain(&out.columns));
        let mut unique = Map::new();
        for r in inputs.chain(exports).chain(self.stop_inputs.values()).chain(&self.feedback) {
            if !body.nodes.contains_key(&r.node) {
                unique.insert((&r.node, &r.port, r.column), r);
            }
        }
        unique.into_values().enumerate().map(|(i, r)| (i.to_string(), r.clone())).collect()
    }
    pub fn inputs_mut(&mut self) -> impl Iterator<Item = &mut InputRef> {
        self.exports
            .values_mut()
            .flat_map(|out| std::iter::once(&mut out.row).chain(&mut out.columns))
            .chain(self.stop_inputs.values_mut())
            .chain(&mut self.feedback)
    }
}
