//! The graph IR: what a client submits (`Rpc::Run`), as canonical bytes, and target selection.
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
    fn leaves<'a>(&'a self, out: &mut Vec<&'a Param>) {
        match self {
            Param::Column { .. } | Param::Value { .. } => out.push(self),
            Param::List(ps) => ps.iter().for_each(|p| p.leaves(out)),
            Param::Map(ps) => ps.values().for_each(|p| p.leaves(out)),
            Param::Constant { .. } | Param::Stream { .. } | Param::Result { .. } | Param::Secret(_) => {}
        }
    }
}

/// Which columns and values a call binds where, as bytes for `keys::recipe_key`: each leaf of
/// `params` (in name order), with its field path.
pub fn binding<'a>(params: impl IntoIterator<Item = &'a Param>) -> Vec<u8> {
    let mut leaves = vec![];
    params.into_iter().for_each(|p| p.leaves(&mut leaves));
    let mut out = vec![];
    for leaf in leaves {
        let (kind, name, fields) = match leaf {
            Param::Column { column, fields } => ("c", column, fields),
            Param::Value { value, fields } => ("v", value, fields),
            _ => continue,
        };
        for part in [kind, name.as_str()].into_iter().chain(fields.iter().map(String::as_str)) {
            out.extend((part.len() as u32).to_le_bytes());
            out.extend(part.as_bytes());
        }
        out.push(0xff);
    }
    out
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
}

#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct GraphSpec {
    #[serde(with = "pairs")]
    pub nodes: BTreeMap<Name, Node>,
    pub targets: BTreeSet<Target>,
    /// `fg.graph` groups: name → the nodes its wiring defined; omitted when empty. Not keyed.
    #[serde(with = "pairs", default, skip_serializing_if = "BTreeMap::is_empty")]
    pub groups: BTreeMap<String, BTreeSet<Name>>,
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
    /// Refuses bytes that are not the canonical encoding.
    pub fn decode(bytes: &[u8]) -> Result<LeaseIr> {
        let bad = |why: &dyn std::fmt::Display| Error::Invalid(format!("lease IR: {why}"));
        let l: LeaseIr = serde_json::from_slice(bytes).map_err(|e| bad(&e))?;
        match l.encode() == bytes {
            true => Ok(l),
            false => Err(bad(&"not canonical")),
        }
    }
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
        let node = Node::Value {
            op: op.clone(),
            params: reads.iter().map(stream).collect(),
            constants: Key::default(),
        };
        self.list(Name::Value(name.into()), node, Target::Value(name.into()));
    }
    fn list(&mut self, name: Name, node: Node, target: Target) {
        self.nodes.insert(name, node);
        self.targets.insert(target);
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("the IR serializes")
    }
    /// Refuses bytes that are not the canonical encoding.
    pub fn decode(bytes: &[u8]) -> Result<GraphSpec> {
        let bad = |why: &dyn std::fmt::Display| Error::Invalid(format!("graph IR: {why}"));
        let g: GraphSpec = serde_json::from_slice(bytes).map_err(|e| bad(&e))?;
        (g.encode() == bytes).then_some(g).ok_or_else(|| bad(&"not canonical"))
    }

    /// The stored nodes reading `table` reads: its writers, view and stored columns.
    fn rows_of<'a>(&'a self, table: &'a str) -> impl Iterator<Item = &'a Name> {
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
        let mut deps: Vec<Name> = tables.into_iter().flat_map(|t| self.rows_of(t)).cloned().collect();
        let (Some(table), Some(node)) = (over, node) else { return deps };
        if !matches!(name, Name::Column { .. }) {
            deps.extend(self.rows_of(table).filter(|n| !matches!(n, Name::Column { .. })).cloned());
        }
        for leaf in node.leaves() {
            let n = match leaf {
                Param::Value { value, .. } => Name::Value(value.clone()),
                Param::Column { column, .. } => Name::Column { table: table.clone(), column: column.clone() },
                _ => unreachable!("leaves are columns and values"),
            };
            if self.nodes.contains_key(&n) && !deps.contains(&n) {
                deps.push(n);
            }
        }
        // A batch's cost column is computed before the op that packs by it.
        if let Node::Column { op, .. } = node
            && let Some(cost) = op.exec.batch.as_ref().and_then(|b| b.cost.clone())
        {
            let n = Name::Column { table: table.clone(), column: cost };
            if self.nodes.contains_key(&n) && !deps.contains(&n) {
                deps.push(n);
            }
        }
        deps
    }

    /// Targets run with their unstored, unnamed and never `stored` prerequisites (a never stored
    /// table's writers and rows too); stored producers are read, except inside a listed member's group.
    pub fn select_stored(&self, stored: impl Fn(&str) -> bool) -> Selection {
        let names = |t: &Target| match t {
            Target::Column { table, column } => {
                vec![Name::Column { table: table.clone(), column: column.clone() }]
            }
            Target::Table(t) => self.nodes.keys().filter(|n| n.table() == Some(t)).cloned().collect(),
            Target::Value(v) => vec![Name::Value(v.clone())],
        };
        let listed: BTreeSet<Name> = self.targets.iter().flat_map(names).collect();
        let mut sel = Selection::default();
        let mut stack: Vec<Name> = listed.iter().cloned().collect();
        while let Some(name) = stack.pop() {
            let unstored = match &name {
                Name::Rows(t) | Name::View(t) => t.starts_with('_') || !stored(t),
                Name::Writer { table, .. } => !stored(table),
                _ => matches!(self.nodes.get(&name), Some(Node::Column { store: Store::Unstored, .. })),
            };
            if !(listed.contains(&name) || unstored) {
                sel.read.insert(name);
            } else if sel.run.insert(name.clone()) {
                let never = matches!(&name, Name::Column { table, .. } if !stored(table));
                let rows = self.rows_of(name.table().unwrap_or_default());
                let rows = rows.filter(|n| never && !matches!(n, Name::Column { .. })).cloned();
                stack.extend(self.deps(&name).into_iter().chain(rows));
            }
        }
        crate::view::expand_groups(self, &self.groups, &mut sel);
        sel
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
