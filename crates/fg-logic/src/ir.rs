//! The graph IR: what a client submits (`Rpc::Run`), as canonical bytes (target selection: `view.rs`).
//! Python's `bind.graph_ir` writes the same bytes (golden: `tests/testdata/ir.json`).

use fg_model::ids::Key;
use fg_model::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct OpSpec {
    pub name: String,
    pub op_key: Key,
    /// The launcher's language tag.
    pub lang: String,
    /// The symbol in the bundle.
    pub entry: String,
    pub exec: Exec,
    /// A class op's init arguments, sent once per process as `Init`; empty for a function. An
    /// actor's are its node's `params`. Keyed through `op_key`; omitted when empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub init: BTreeMap<String, Param>,
}

impl OpSpec {
    /// An op with default `Exec`.
    pub fn new(name: &str, op_key: Key, lang: &str, entry: &str) -> OpSpec {
        let (name, lang, entry, exec) = (name.into(), lang.into(), entry.into(), Exec::default());
        OpSpec { name, op_key, lang, entry, exec, init: BTreeMap::new() }
    }
}

/// How an op runs; never keyed.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Exec {
    pub retries: u32,
    pub timeout_ms: Option<u64>,
    pub concurrency: u32,
    pub batch: Option<BatchSpec>,
    /// A `profile=` budget profile name.
    pub profile: Option<String>,
}

/// `fg.op`'s defaults: 3 attempts, one call in flight.
impl Default for Exec {
    fn default() -> Exec {
        Exec { retries: 3, timeout_ms: None, concurrency: 1, batch: None, profile: None }
    }
}

/// `cost` names the unstored column a callable `cost=` was rewritten to (K12).
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct BatchSpec {
    pub max_items: u32,
    pub max_cost: Option<f64>,
    pub cost: Option<String>,
    pub max_wait_ms: u32,
}

/// A node's output.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub enum Name {
    Column {
        table: String,
        column: String,
    },
    /// One writer of `table`, copying the rows of `source`.
    Writer {
        table: String,
        source: String,
    },
    View(String),
    Value(String),
    /// The output table of a row-producing op.
    Rows(String),
    Actor(String),
}

/// A bound parameter of a call.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Param {
    /// A column of the call's table, or a field path into it.
    Column { column: String, fields: Vec<String> },
    /// A value, or a field path into it.
    Value { value: String, fields: Vec<String> },
    /// A list or tuple holding columns.
    List(Vec<Param>),
    /// A dict holding columns.
    Map(BTreeMap<String, Param>),
    /// Anything else: its digest, and the codec's IPC encoding of a one-row column in hex (K11),
    /// which never enters a key.
    Constant { hash: Key, value: String },
    /// A whole table (or one column of it) the call iterates.
    Stream { table: String, column: Option<String>, fields: Vec<String> },
    /// `Table.result()`.
    Result { table: String, fields: Vec<String> },
    /// `fg.secret(name)`.
    Secret(String),
}

impl Param {
    fn stream_table(&self) -> Option<&str> {
        match self {
            Param::Stream { table, .. } | Param::Result { table, .. } => Some(table),
            _ => None,
        }
    }

    /// The columns and values read, in order: the order of a call's argument hashes.
    pub(crate) fn leaves<'a>(&'a self, out: &mut Vec<&'a Param>) {
        match self {
            Param::Column { .. } | Param::Value { .. } => out.push(self),
            Param::List(ps) => ps.iter().for_each(|p| p.leaves(out)),
            Param::Map(ps) => ps.values().for_each(|p| p.leaves(out)),
            Param::Constant { .. } | Param::Stream { .. } | Param::Result { .. } | Param::Secret(_) => {}
        }
    }
}

/// An unstored column is an unnamed prerequisite: it runs inside its consumers.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Store {
    Stored,
    Unstored,
}

#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Node {
    /// A per-row op over its table's columns and values: its parameters by name and its call-site
    /// constants digest, which `cell_key` takes.
    Column { op: OpSpec, params: BTreeMap<String, Param>, constants: Key, store: Store },
    /// A writer of its table; `column` for a column writer. The coordinator sets its `rank`.
    Writer {
        column: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rank: Option<i64>,
    },
    /// `params`: canonical JSON.
    View { sql: String, params: String },
    /// One call over whole tables (its `Stream` params).
    Value { op: OpSpec, params: BTreeMap<String, Param>, constants: Key },
    /// A row-producing op: `over` drives its row params, `id_field` is `key=`, `by` buckets.
    Rows {
        op: OpSpec,
        params: BTreeMap<String, Param>,
        constants: Key,
        over: Option<String>,
        id_field: String,
        by: Option<String>,
    },
    /// An actor; `params` are its init arguments.
    Actor { op: OpSpec, params: BTreeMap<String, Param>, constants: Key },
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub enum Target {
    Column {
        table: String,
        column: String,
    },
    /// Its writers, view and current computed columns.
    Table(String),
    Value(String),
    /// A single writer of `table` from `source`, excluding sibling writers.
    Writer {
        table: String,
        source: String,
    },
}

#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct GraphSpec {
    #[serde(with = "pairs")]
    pub nodes: BTreeMap<Name, Node>,
    pub targets: BTreeSet<Target>,
    /// `fg.graph` groups: name → the nodes its wiring defined; omitted when empty. Not keyed.
    #[serde(with = "pairs", default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, BTreeSet<Name>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub edge_hashes: BTreeMap<String, Key>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ve_tables: BTreeMap<String, fg_model::edge::VeTableDef>,
}

/// What one lease runs and reads: the job's graph and node names. `wire::Work::Graph` carries
/// it as canonical bytes.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct LeaseIr {
    pub graph: GraphSpec,
    pub run: Vec<Name>,
    pub read: Vec<Name>,
}

impl LeaseIr {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("the IR serializes")
    }
    pub fn decode(bytes: &[u8]) -> Result<LeaseIr> {
        canonical(bytes, "lease IR")
    }
}

/// Refuses bytes that are not the canonical encoding.
fn canonical<T: Serialize + serde::de::DeserializeOwned>(bytes: &[u8], what: &str) -> Result<T> {
    let bad = |why: &dyn std::fmt::Display| Error::Invalid(format!("{what}: {why}"));
    let v: T = serde_json::from_slice(bytes).map_err(|e| bad(&e))?;
    let same = serde_json::to_vec(&v).expect("the IR serializes") == bytes;
    same.then_some(v).ok_or_else(|| bad(&"not canonical"))
}

/// What a job runs, and the stored outputs of unlisted producers it reads instead of running.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Selection {
    pub run: BTreeSet<Name>,
    pub read: BTreeSet<Name>,
}

impl Node {
    /// The columns and values an op reads, parameters in name order.
    pub fn leaves(&self) -> Vec<&Param> {
        let mut out = vec![];
        self.params().values().for_each(|p| p.leaves(&mut out));
        if let Node::Column { op, .. }
        | Node::Value { op, .. }
        | Node::Rows { op, .. }
        | Node::Actor { op, .. } = self
        {
            op.init.values().for_each(|p| p.leaves(&mut out));
        }
        out
    }

    /// The whole tables an op streams over, parameters in name order.
    pub fn streams(&self) -> Vec<&str> {
        self.params().values().filter_map(Param::stream_table).collect()
    }

    /// An op node's parameters; none for writers and views.
    pub fn params(&self) -> &BTreeMap<String, Param> {
        static NONE: BTreeMap<String, Param> = BTreeMap::new();
        match self {
            Node::Column { params, .. } | Node::Value { params, .. } => params,
            Node::Rows { params, .. } | Node::Actor { params, .. } => params,
            Node::Writer { .. } | Node::View { .. } => &NONE,
        }
    }

    /// The columns a column op reads, each once, in leaf order.
    pub fn columns(&self) -> Vec<&str> {
        let mut out: Vec<&str> = vec![];
        for p in self.leaves() {
            if let Param::Column { column, .. } = p
                && !out.contains(&column.as_str())
            {
                out.push(column);
            }
        }
        out
    }
}

impl Name {
    /// The table whose rows or cells this node writes.
    pub fn table(&self) -> Option<&str> {
        match self {
            Name::Column { table, .. } | Name::Writer { table, .. } | Name::View(table) => Some(table),
            Name::Rows(table) | Name::Actor(table) => Some(table), // an actor's table is its call log
            Name::Value(_) => None,
        }
    }
}

impl GraphSpec {
    /// Lists a stored column `table.column = op(args)`, each argument a parameter of its name,
    /// with no constants.
    pub fn column(&mut self, table: &str, column: &str, op: &OpSpec, args: &[&str]) {
        let (table, column) = (table.to_owned(), column.to_owned());
        let param = |a: &&str| (a.to_string(), Param::Column { column: a.to_string(), fields: vec![] });
        let (params, constants) = (args.iter().map(param).collect(), Key::default());
        let node = Node::Column { op: op.clone(), params, constants, store: Store::Stored };
        let target = Target::Column { table: table.clone(), column: column.clone() };
        self.list(Name::Column { table, column }, node, target);
    }
    /// Lists a stored view.
    pub fn view(&mut self, name: &str, sql: &str) {
        let node = Node::View { sql: sql.into(), params: "null".into() };
        self.list(Name::View(name.into()), node, Target::Table(name.into()));
    }
    /// Lists a writer of `table` copying `source`.
    pub fn write(&mut self, table: &str, source: &str) {
        let name = Name::Writer { table: table.into(), source: source.into() };
        self.list(name, Node::Writer { column: None, rank: None }, Target::Table(table.into()));
    }
    /// Lists a value `name = op(reads)` over whole tables, each a stream parameter of its name.
    pub fn value(&mut self, name: &str, op: &OpSpec, reads: &[&str]) {
        let stream =
            |t: &&str| (t.to_string(), Param::Stream { table: t.to_string(), column: None, fields: vec![] });
        let params = reads.iter().map(stream).collect();
        let node = Node::Value { op: op.clone(), params, constants: Key::default() };
        self.list(Name::Value(name.into()), node, Target::Value(name.into()));
    }
    fn list(&mut self, name: Name, node: Node, target: Target) {
        self.nodes.insert(name, node);
        self.targets.insert(target);
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("the IR serializes")
    }
    pub fn decode(bytes: &[u8]) -> Result<GraphSpec> {
        canonical(bytes, "graph IR")
    }

    /// The stored nodes reading `table` reads: its writers, view and stored columns.
    pub(crate) fn rows_of<'a>(&'a self, table: &'a str) -> impl Iterator<Item = &'a Name> {
        let unstored = |node: &Node| matches!(node, Node::Column { store: Store::Unstored, .. });
        self.nodes.iter().filter(move |(n, node)| n.table() == Some(table) && !unstored(node)).map(|n| n.0)
    }

    /// The nodes of this graph that `name` reads. A view's inputs come from SQL planning. A column
    /// reads the columns and values it names; an expansion also the rows of its `over` table.
    pub fn deps(&self, name: &Name) -> Vec<Name> {
        let node = self.nodes.get(name);
        let (tables, over): (Vec<&str>, Option<&String>) = match (name, node) {
            (Name::Column { table, .. }, Some(_)) => (vec![], Some(table)),
            (Name::Writer { source, .. }, _) => (vec![source], None),
            (_, Some(n @ Node::Rows { over: Some(t), .. })) => (n.streams(), Some(t)),
            (_, Some(n)) => (n.streams(), None),
            _ => (vec![], None),
        };
        // A stream of one column reads that one of its table's computed columns; a writer, all.
        let ps = node.map(Node::params).filter(|ps| !ps.is_empty());
        let reads = |t: &str, c: &String| {
            ps.is_none_or(|ps| {
                ps.values().any(|p| match p {
                    Param::Stream { table, column: Some(x), .. } => table == t && x == c,
                    p => p.stream_table() == Some(t),
                })
            })
        };
        let read = move |t: &str, n: &&Name| !matches!(n, Name::Column { column, .. } if !reads(t, column));
        let mut deps: Vec<Name> =
            tables.into_iter().flat_map(|t| self.rows_of(t).filter(move |n| read(t, n))).cloned().collect();
        let Some(node) = node else { return deps };
        let mut extra = vec![];
        if let Some(table) = over {
            if !matches!(name, Name::Column { .. }) {
                deps.extend(self.rows_of(table).filter(|n| !matches!(n, Name::Column { .. })).cloned());
            }
            // A batch's cost column is computed before the op that packs by it.
            if let Node::Column { op, .. } = node
                && let Some(c) = op.exec.batch.as_ref().and_then(|b| b.cost.as_ref())
            {
                extra.push(Name::Column { table: table.clone(), column: c.clone() });
            }
        }
        let leaf = |p: &Param| match p {
            Param::Value { value, .. } => Some(Name::Value(value.clone())),
            Param::Column { column, .. } => {
                over.map(|table| Name::Column { table: table.clone(), column: column.clone() })
            }
            _ => unreachable!("leaves are columns and values"),
        };
        for n in node.leaves().into_iter().filter_map(leaf).chain(extra) {
            if self.nodes.contains_key(&n) && !deps.contains(&n) {
                deps.push(n);
            }
        }
        deps
    }
}

/// A map as a sequence of pairs, since JSON keys are strings.
mod pairs {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer, K: Serialize, V: Serialize>(
        m: &BTreeMap<K, V>,
        s: S,
    ) -> Result<S::Ok, S::Error> {
        s.collect_seq(m)
    }

    pub fn deserialize<'de, D: Deserializer<'de>, K: Deserialize<'de> + Ord, V: Deserialize<'de>>(
        d: D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        Ok(Vec::<(K, V)>::deserialize(d)?.into_iter().collect())
    }
}

#[cfg(test)]
#[path = "tests/ir.rs"]
mod tests;
