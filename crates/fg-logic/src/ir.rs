//! The graph IR: what a client submits (`Rpc::Run`), as canonical bytes, and target selection.
//! Python's `bind.graph_ir` writes the same bytes (golden: `tests/testdata/ir.json`).

use fg_model::ids::Key;
use fg_model::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct OpSpec {
    pub name: String,
    pub op_key: Key,
    /// The launcher's language tag.
    pub lang: String,
    /// The symbol in the bundle.
    pub entry: String,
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
    /// Anything else, by its digest.
    Constant(Key),
}

impl Param {
    /// The columns and values read, in order: the order of a call's argument hashes.
    fn leaves<'a>(&'a self, out: &mut Vec<&'a Param>) {
        match self {
            Param::Column { .. } | Param::Value { .. } => out.push(self),
            Param::List(ps) => ps.iter().for_each(|p| p.leaves(out)),
            Param::Map(ps) => ps.values().for_each(|p| p.leaves(out)),
            Param::Constant(_) => {}
        }
    }
}

/// An unstored column is an unnamed prerequisite: it runs inside its consumers.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Store {
    Stored,
    Unstored,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Node {
    /// A per-row op over its table's columns and values: its parameters by name and its call-site
    /// constants digest, which `cell_key` takes.
    Column {
        op: OpSpec,
        params: BTreeMap<String, Param>,
        constants: Key,
        store: Store,
    },
    Writer,
    View {
        sql: String,
    },
    /// One call over whole tables.
    Value {
        op: OpSpec,
        reads: Vec<String>,
    },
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

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct GraphSpec {
    #[serde(with = "pairs")]
    pub nodes: BTreeMap<Name, Node>,
    pub targets: BTreeSet<Target>,
}

/// What one lease runs: the job's graph and the names of its nodes. `wire::Lease` carries it as
/// canonical bytes.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct LeaseSpec {
    pub graph: GraphSpec,
    pub names: Vec<Name>,
}

impl LeaseSpec {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("the IR serializes")
    }
    /// Refuses bytes that are not the canonical encoding.
    pub fn decode(bytes: &[u8]) -> Result<LeaseSpec> {
        let bad = |why: &dyn std::fmt::Display| Error::Invalid(format!("lease IR: {why}"));
        let l: LeaseSpec = serde_json::from_slice(bytes).map_err(|e| bad(&e))?;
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
    /// The columns and values a column op reads, parameters in name order.
    pub fn leaves(&self) -> Vec<&Param> {
        let mut out = vec![];
        if let Node::Column { params, .. } = self {
            params.values().for_each(|p| p.leaves(&mut out));
        }
        out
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
        let node = Node::View { sql: sql.into() };
        self.list(Name::View(name.into()), node, Target::Table(name.into()));
    }
    /// Lists a writer of `table` copying `source`.
    pub fn write(&mut self, table: &str, source: &str) {
        let name = Name::Writer { table: table.into(), source: source.into() };
        self.list(name, Node::Writer, Target::Table(table.into()));
    }
    /// Lists a value `name = op(reads)` over whole tables.
    pub fn value(&mut self, name: &str, op: &OpSpec, reads: &[&str]) {
        let reads = reads.iter().map(|t| t.to_string()).collect();
        let node = Node::Value { op: op.clone(), reads };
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
        match g.encode() == bytes {
            true => Ok(g),
            false => Err(bad(&"not canonical")),
        }
    }

    /// The stored nodes reading `table` reads: its writers, view and stored columns.
    fn rows_of<'a>(&'a self, table: &'a str) -> impl Iterator<Item = &'a Name> {
        let unstored = |node: &Node| matches!(node, Node::Column { store: Store::Unstored, .. });
        let stored = self.nodes.iter().filter(move |(n, node)| n.table() == Some(table) && !unstored(node));
        stored.map(|(n, _)| n)
    }

    /// The nodes of this graph that `name` reads. A view's inputs come from SQL planning.
    pub fn deps(&self, name: &Name) -> Vec<Name> {
        let tables: Vec<&str> = match (name, self.nodes.get(name)) {
            (Name::Column { table, .. }, Some(node)) => {
                let arg = |a: &Param| match a {
                    Param::Value { value, .. } => Name::Value(value.clone()),
                    Param::Column { column, .. } => {
                        Name::Column { table: table.clone(), column: column.clone() }
                    }
                    _ => unreachable!("leaves are columns and values"),
                };
                let mut deps: Vec<Name> = vec![];
                for n in node.leaves().into_iter().map(arg) {
                    if self.nodes.contains_key(&n) && !deps.contains(&n) {
                        deps.push(n);
                    }
                }
                return deps;
            }
            (Name::Writer { source, .. }, _) => vec![source],
            (_, Some(Node::Value { reads, .. })) => reads.iter().map(String::as_str).collect(),
            _ => vec![],
        };
        tables.into_iter().flat_map(|t| self.rows_of(t)).cloned().collect()
    }

    /// Targets run; unstored prerequisites run inside their consumers; unlisted stored producers
    /// are read, not run.
    pub fn select(&self) -> Selection {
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
            let node = self.nodes.get(&name);
            let unstored = matches!(node, Some(Node::Column { store: Store::Unstored, .. }));
            if !(listed.contains(&name) || unstored) {
                sel.read.insert(name);
            } else if sel.run.insert(name.clone()) {
                stack.extend(self.deps(&name));
            }
        }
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
