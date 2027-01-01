//! Local names and source positions of a compiled graph. Never persisted.
use super::{ActorId, Hash, InputRef, Map, NodeId, OpSource, PortRef, Set};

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
    /// The call that each of these spreads was written as, under the same keys
    /// as `spreads`. Calls over different spreads of the same writers share
    /// their results, so there is one entry per distinct call, in the order of
    /// emission. Presentation only, like `expansions`.
    pub spread_sources: Map<NodeId, Vec<SpreadSource>>,
    /// Implementation details follow the executable hash across KEEP remaps.
    pub implementations: Map<Hash, OpSource>,
    pub definitions: Map<String, (String, usize)>,
    /// Fn calls that produced a node, outermost first. Presentation only:
    /// spans never enter an op hash, call key or other fingerprint. A node
    /// shared by several identical calls keeps the first chain recorded.
    pub expansions: Map<NodeId, Vec<ExpansionFrame>>,
    /// The chain of each module-level output bound from a fn call.
    pub table_expansions: Map<String, Vec<ExpansionFrame>>,
    /// The statement that emitted each node, in the module or loop body that
    /// owns the node: for a node of an expanded fn, the outermost call. It
    /// locates nodes without a table. Presentation only and kept from the
    /// first emission, like `expansions`. An `external` has no entry: its
    /// declaration names it.
    pub spans: Map<NodeId, SourceSpan>,
    /// Scalar bindings constant-folded into a SQL query (`WHERE x >= ${min_duty}`),
    /// in the order of their first use. Presentation only: never enters
    /// `op_hash`, call keys or execution.
    pub sql_scalars: Map<NodeId, Vec<SqlScalar>>,
    /// The one name that the bodies of expanded fns give to an operation: of a
    /// `let` with its rows or of the `extend` column it computes. An operation
    /// with several names has none. Presentation only.
    pub bindings: Map<NodeId, String>,
}

/// A call over a spread before it was split into one call per writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpreadSource {
    /// The loop whose body has the call, or none at module level. Equal calls
    /// of two loops can read different spreads.
    pub owner: Option<NodeId>,
    /// The call's inputs as written, which read the spread itself.
    pub inputs: Map<String, InputRef>,
    /// The views that supply the per-writer calls with a column that their
    /// writer lacks or stores with another type, each once.
    pub views: Vec<NodeId>,
}

/// A scalar binding as one query was written over it. Equal queries of other
/// loops and files share the node, but can have a literal in its place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlScalar {
    /// The loop whose body has the query, or none at module level.
    pub owner: Option<NodeId>,
    /// The file of the query, or of the outermost fn call that expanded to it.
    pub file: String,
    pub input: InputRef,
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
