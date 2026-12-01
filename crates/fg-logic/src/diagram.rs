//! `p.diagram` (core-model §6): boxes, edges with shape labels, and graph groups; no layout.
//! The coordinator adds preview rows to the boxes it can read.
//!
//! One box per step and view the selection runs or reads, and one per input table a step reads
//! that nothing in the graph writes. A name a view reads that is no known table (a CTE) gets no
//! box. Edges go from producer to consumer, labelled by how the consumer reads: `1→1`, `1→N`,
//! `by=<col>`, `stream`, `copy`, `sql` or `init`.

use crate::ir::{GraphSpec, Name, Node, Selection};
use crate::loops::{self, ViewReads};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
pub struct Diagram {
    pub boxes: Vec<Box>,
    pub edges: Vec<Edge>,
    pub groups: Vec<Group>,
}

/// `id` is `table.column`, a table, view or value name, or `table<source` for a writer.
#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
pub struct Box {
    pub id: String,
    /// `column`, `rows`, `value`, `actor`, `writer`, `view` or `table`.
    pub kind: String,
    /// The op name, or the view's SQL.
    pub label: String,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
pub struct Edge {
    pub from: String,
    pub to: String,
    pub label: String,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize)]
pub struct Group {
    pub name: String,
    pub members: Vec<String>,
}

/// `tables` are the catalog's tables; `groups` the `fg.graph` groups by name.
pub fn diagram(
    g: &GraphSpec,
    sel: &Selection,
    views: &ViewReads,
    tables: &BTreeSet<String>,
    groups: &BTreeMap<String, BTreeSet<Name>>,
) -> Diagram {
    let shown = |n: &&Name| sel.run.contains(n) || sel.read.contains(n);
    let names: Vec<&Name> = g.nodes.keys().filter(shown).collect();
    let rows_of = |t: &str| g.nodes.keys().any(|n| n.table() == Some(t) && !matches!(n, Name::Column { .. }));
    let mut d = Diagram { boxes: vec![], edges: vec![], groups: vec![] };
    let mut inputs = BTreeSet::new();
    for name in &names {
        let node = &g.nodes[name];
        let (kind, label) = kind(node);
        d.boxes.push(Box { id: id(name), kind: kind.into(), label });
        let edge = |from: String| Edge { from, to: id(name), label: edge(node) };
        let read = loops::reads(g, name, views).into_iter().filter(|n| g.nodes.contains_key(n));
        d.edges.extend(read.map(|n| edge(id(&n))));
        let own: Vec<&str> = match (name, node) {
            (Name::Column { table, .. } | Name::Writer { source: table, .. }, _) => vec![table],
            (Name::View(v), _) => views.get(v).into_iter().flatten().map(String::as_str).collect(),
            (_, Node::Rows { over: Some(t), .. }) => [t.as_str()].into_iter().chain(node.streams()).collect(),
            _ => node.streams(),
        };
        for t in own.into_iter().filter(|t| tables.contains(*t) && !rows_of(t)) {
            inputs.insert(t.to_string());
            d.edges.push(edge(t.into()));
        }
    }
    d.boxes.extend(inputs.into_iter().map(|id| Box { id, kind: "table".into(), label: String::new() }));
    for (name, members) in groups {
        let members = members.iter().filter(|m| names.contains(m)).map(id).collect();
        d.groups.push(Group { name: name.clone(), members });
    }
    d
}

pub fn id(name: &Name) -> String {
    match name {
        Name::Column { table, column } => format!("{table}.{column}"),
        Name::Writer { table, source } => format!("{table}<{source}"),
        Name::View(n) | Name::Value(n) | Name::Rows(n) | Name::Actor(n) => n.clone(),
    }
}

fn kind(node: &Node) -> (&'static str, String) {
    match node {
        Node::Column { op, .. } => ("column", op.name.clone()),
        Node::Rows { op, .. } => ("rows", op.name.clone()),
        Node::Value { op, .. } => ("value", op.name.clone()),
        Node::Actor { op, .. } => ("actor", op.name.clone()),
        Node::Writer { column, .. } => ("writer", column.clone().unwrap_or_default()),
        Node::View { sql, .. } => ("view", sql.clone()),
    }
}

/// How a consumer reads its inputs.
fn edge(node: &Node) -> String {
    match node {
        Node::Column { .. } => "1→1".into(),
        Node::Rows { by: Some(by), .. } => format!("by={by}"),
        Node::Rows { over: Some(_), .. } => "1→N".into(),
        Node::Rows { .. } | Node::Value { .. } => "stream".into(),
        Node::Actor { .. } => "init".into(),
        Node::Writer { .. } => "copy".into(),
        Node::View { .. } => "sql".into(),
    }
}

impl Diagram {
    /// `Reply::Diagram`'s text.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("a diagram serializes")
    }
}

#[cfg(test)]
#[path = "tests/diagram.rs"]
mod tests;
