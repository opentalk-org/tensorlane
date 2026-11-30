//! The graph IR: what a client submits (`Rpc::Run`), as canonical bytes, and target selection;
//! op keys, cell keys and call seeds.
//!
//! Python computes the same keys (golden: `tests/testdata/keys.jsonl`):
//! - `op_key = Key::derive(Op, [code, lock, shape])`: the walker's code digest (reached code,
//!   constants, init arguments), the worker lockfile digest and the op shape metadata, each opaque
//!   bytes from the client. Placement options never enter.
//! - `cell_key = Key::derive(Cell, [op_key, constants, arg_0, …, arg_n])`: the call-site constants
//!   and argument kinds as one opaque digest, then the hash of each argument value read.
//! - `seed(key)`: the first 8 bytes, little-endian, of `BLAKE3("fg-seed" ‖ key)`, unframed. A row
//!   call is seeded by its cell key, a chain by its call key and then by each closed link's key.

use fg_model::ids::{Domain, Key};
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

/// An argument of a column op: a column of its own table, or a value.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Arg {
    Column(String),
    Value(String),
}

/// An unstored column is an unnamed prerequisite: it runs inside its consumers.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Store {
    Stored,
    Unstored,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Node {
    /// A per-row op over its table's columns and values.
    Column {
        op: OpSpec,
        args: Vec<Arg>,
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

/// What a job runs, and the stored outputs of unlisted producers it reads instead of running.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Selection {
    pub run: BTreeSet<Name>,
    pub read: BTreeSet<Name>,
}

impl Name {
    /// The table whose rows or cells this node writes.
    pub fn table(&self) -> Option<&str> {
        match self {
            Name::Column { table, .. } | Name::Writer { table, .. } | Name::View(table) => {
                Some(table)
            }
            Name::Value(_) => None,
        }
    }
}

impl GraphSpec {
    /// Lists a stored column `table.column = op(args)`.
    pub fn column(&mut self, table: &str, column: &str, op: &OpSpec, args: &[&str]) {
        let (table, column) = (table.to_owned(), column.to_owned());
        let args = args.iter().map(|a| Arg::Column(a.to_string())).collect();
        let node = Node::Column {
            op: op.clone(),
            args,
            store: Store::Stored,
        };
        let target = Target::Column {
            table: table.clone(),
            column: column.clone(),
        };
        self.list(Name::Column { table, column }, node, target);
    }
    /// Lists a stored view.
    pub fn view(&mut self, name: &str, sql: &str) {
        let node = Node::View { sql: sql.into() };
        self.list(Name::View(name.into()), node, Target::Table(name.into()));
    }
    /// Lists a writer of `table` copying `source`.
    pub fn write(&mut self, table: &str, source: &str) {
        let name = Name::Writer {
            table: table.into(),
            source: source.into(),
        };
        self.list(name, Node::Writer, Target::Table(table.into()));
    }
    /// Lists a value `name = op(reads)` over whole tables.
    pub fn value(&mut self, name: &str, op: &OpSpec, reads: &[&str]) {
        let reads = reads.iter().map(|t| t.to_string()).collect();
        let node = Node::Value {
            op: op.clone(),
            reads,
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
        match g.encode() == bytes {
            true => Ok(g),
            false => Err(bad(&"not canonical")),
        }
    }

    /// The stored nodes reading `table` reads: its writers, view and stored columns.
    fn rows_of<'a>(&'a self, table: &'a str) -> impl Iterator<Item = &'a Name> {
        let unstored = |node: &Node| {
            matches!(
                node,
                Node::Column {
                    store: Store::Unstored,
                    ..
                }
            )
        };
        let stored = self
            .nodes
            .iter()
            .filter(move |(n, node)| n.table() == Some(table) && !unstored(node));
        stored.map(|(n, _)| n)
    }

    /// The nodes of this graph that `name` reads. A view's inputs come from SQL planning.
    pub fn deps(&self, name: &Name) -> Vec<Name> {
        let tables: Vec<&str> = match (name, self.nodes.get(name)) {
            (Name::Column { table, .. }, Some(Node::Column { args, .. })) => {
                let arg = |a: &Arg| match a {
                    Arg::Column(c) => Name::Column {
                        table: table.clone(),
                        column: c.clone(),
                    },
                    Arg::Value(v) => Name::Value(v.clone()),
                };
                let args = args.iter().map(arg);
                return args.filter(|n| self.nodes.contains_key(n)).collect();
            }
            (Name::Writer { source, .. }, _) => vec![source],
            (_, Some(Node::Value { reads, .. })) => reads.iter().map(String::as_str).collect(),
            _ => vec![],
        };
        tables
            .into_iter()
            .flat_map(|t| self.rows_of(t))
            .cloned()
            .collect()
    }

    /// Targets run; unstored prerequisites run inside their consumers; unlisted stored producers
    /// are read, not run.
    pub fn select(&self) -> Selection {
        let names = |t: &Target| match t {
            Target::Column { table, column } => {
                vec![Name::Column {
                    table: table.clone(),
                    column: column.clone(),
                }]
            }
            Target::Table(t) => self
                .nodes
                .keys()
                .filter(|n| n.table() == Some(t))
                .cloned()
                .collect(),
            Target::Value(v) => vec![Name::Value(v.clone())],
        };
        let listed: BTreeSet<Name> = self.targets.iter().flat_map(names).collect();
        let mut sel = Selection::default();
        let mut stack: Vec<Name> = listed.iter().cloned().collect();
        while let Some(name) = stack.pop() {
            let node = self.nodes.get(&name);
            let unstored = matches!(
                node,
                Some(Node::Column {
                    store: Store::Unstored,
                    ..
                })
            );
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

    pub fn deserialize<
        'de,
        D: Deserializer<'de>,
        K: Deserialize<'de> + Ord,
        V: Deserialize<'de>,
    >(
        d: D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        Ok(Vec::<(K, V)>::deserialize(d)?.into_iter().collect())
    }
}

pub fn op_key(code: &[u8], lock: &[u8], shape: &[u8]) -> Key {
    Key::derive(Domain::Op, &[code, lock, shape])
}

pub fn cell_key(op_key: &Key, constants: &[u8], args: &[Key]) -> Key {
    let parts = [&op_key.0[..], constants].into_iter();
    let parts: Vec<&[u8]> = parts.chain(args.iter().map(|a| &a.0[..])).collect();
    Key::derive(Domain::Cell, &parts)
}

pub fn seed(key: &Key) -> u64 {
    let hash = blake3::Hasher::new()
        .update(b"fg-seed")
        .update(&key.0)
        .finalize();
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
}

#[cfg(test)]
#[path = "tests/ir.rs"]
mod tests;
