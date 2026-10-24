use std::collections::{BTreeSet, HashMap};

use fg_core::{Error, Result};
use fg_protocol::{
    ArgValue, GraphSpec, NodeKind, NodeSpec, OpSpec, Shape, TableSource, TableSpec, Target,
};

/// How a node reads one of its inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputKind {
    /// Per-row columns of the table it iterates.
    Rows,
    /// A stream parameter: rows in table order.
    Stream,
    /// A SQL input.
    Sql,
    /// The base table of `of(T)`.
    Of,
    /// A single value (`.result`, N→1).
    Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Input {
    pub table: String,
    pub kind: InputKind,
    /// Columns read (per-row inputs, and streams of one column).
    pub columns: Vec<String>,
}

/// Tables a call reads as whole rows: `Iterable[dict]` and table arguments.
fn whole_rows(node: &NodeSpec) -> Vec<&str> {
    let NodeKind::Call { args, .. } = &node.kind else {
        return Vec::new();
    };
    args.iter()
        .filter_map(|a| match &a.value {
            ArgValue::Rows { table }
            | ArgValue::Stream {
                table,
                column: None,
                ..
            } => Some(table.as_str()),
            _ => None,
        })
        .collect()
}

/// The stored outputs of `disk_cache=True` ops (design §7): the tables they yield (and the
/// `of` tables over them), the columns they compute, and their op caches (`cache:<op>`).
#[derive(Clone, Debug, Default)]
pub struct DiskCached {
    tables: BTreeSet<String>,
    columns: BTreeSet<(String, String)>,
}

/// Which columns of a table a node keeps in its disk cache.
pub enum Kept<'a> {
    All,
    Columns(Vec<&'a str>),
    None,
}

impl DiskCached {
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty() && self.columns.is_empty()
    }

    /// Every table holding outputs of `disk_cache=True` ops.
    pub fn tables(&self) -> BTreeSet<&str> {
        self.tables
            .iter()
            .map(String::as_str)
            .chain(self.columns.iter().map(|(t, _)| t.as_str()))
            .collect()
    }

    pub fn of(&self, table: &str) -> Kept<'_> {
        if self.tables.contains(table) {
            return Kept::All;
        }
        let cols: Vec<&str> = self
            .columns
            .iter()
            .filter(|(t, _)| t == table)
            .map(|(_, c)| c.as_str())
            .collect();
        if cols.is_empty() {
            Kept::None
        } else {
            Kept::Columns(cols)
        }
    }
}

/// A validated `GraphSpec` with lookups used by planning and execution.
pub struct GraphIndex<'a> {
    pub spec: &'a GraphSpec,
    nodes: HashMap<&'a str, &'a NodeSpec>,
    tables: HashMap<&'a str, &'a TableSpec>,
    ops: HashMap<&'a str, &'a OpSpec>,
    /// node id → (table, column) it computes.
    column_of: HashMap<&'a str, (&'a str, &'a str)>,
    /// node id → the table it produces.
    table_of: HashMap<&'a str, &'a str>,
    /// node id → the graph nodes containing it.
    graphs_of: HashMap<&'a str, Vec<&'a str>>,
}

impl<'a> GraphIndex<'a> {
    pub fn new(spec: &'a GraphSpec) -> Result<GraphIndex<'a>> {
        let mut nodes = HashMap::new();
        for n in &spec.nodes {
            if nodes.insert(n.id.as_str(), n).is_some() {
                return Err(Error::Definition(format!("duplicate node id {}", n.id)));
            }
        }
        let mut ops = HashMap::new();
        for o in &spec.ops {
            if let Some(prev) = ops.insert(o.name.as_str(), o)
                && prev.op_key != o.op_key
            {
                return Err(Error::Definition(format!(
                    "two different ops are named {:?}; give one a distinct name=",
                    o.name
                )));
            }
        }
        let mut tables = HashMap::new();
        let mut column_of = HashMap::new();
        let mut table_of = HashMap::new();
        for t in &spec.tables {
            if tables.insert(t.name.as_str(), t).is_some() {
                return Err(Error::Definition(format!(
                    "table {:?} is defined twice",
                    t.name
                )));
            }
            if let TableSource::Node { node } = &t.source {
                if !nodes.contains_key(node.as_str()) {
                    return Err(Error::Definition(format!(
                        "table {:?} names unknown node {node}",
                        t.name
                    )));
                }
                table_of.insert(node.as_str(), t.name.as_str());
            }
            for c in &t.columns {
                if !nodes.contains_key(c.node.as_str()) {
                    return Err(Error::Definition(format!(
                        "column {}.{} names unknown node {}",
                        t.name, c.name, c.node
                    )));
                }
                column_of.insert(c.node.as_str(), (t.name.as_str(), c.name.as_str()));
            }
        }
        let mut graphs_of: HashMap<&str, Vec<&str>> = HashMap::new();
        for n in &spec.nodes {
            match &n.kind {
                NodeKind::Call {
                    op,
                    args,
                    row_table,
                    ..
                } => {
                    if !ops.contains_key(op.as_str()) {
                        return Err(Error::Definition(format!(
                            "node {} calls unknown op {op}",
                            n.id
                        )));
                    }
                    for a in args {
                        if let ArgValue::Column { table, .. }
                        | ArgValue::Rows { table }
                        | ArgValue::Stream { table, .. } = &a.value
                            && !tables.contains_key(table.as_str())
                        {
                            return Err(Error::Definition(format!(
                                "node {} reads unknown table {table}",
                                n.id
                            )));
                        }
                    }
                    if let Some(t) = row_table
                        && !tables.contains_key(t.as_str())
                    {
                        return Err(Error::Definition(format!(
                            "node {} iterates unknown table {t}",
                            n.id
                        )));
                    }
                }
                NodeKind::Graph { inner, .. } => {
                    for i in inner {
                        graphs_of.entry(i.as_str()).or_default().push(n.id.as_str());
                    }
                }
                _ => {}
            }
        }
        Ok(GraphIndex {
            spec,
            nodes,
            tables,
            ops,
            column_of,
            table_of,
            graphs_of,
        })
    }

    pub fn node(&self, id: &str) -> Result<&'a NodeSpec> {
        self.nodes
            .get(id)
            .copied()
            .ok_or_else(|| Error::NotFound(format!("node {id}")))
    }

    pub fn table(&self, name: &str) -> Result<&'a TableSpec> {
        self.tables
            .get(name)
            .copied()
            .ok_or_else(|| Error::NotFound(format!("table {name}")))
    }

    pub fn has_table(&self, name: &str) -> bool {
        self.tables.contains_key(name)
    }

    pub fn op(&self, name: &str) -> Result<&'a OpSpec> {
        self.ops
            .get(name)
            .copied()
            .ok_or_else(|| Error::NotFound(format!("op {name}")))
    }

    /// The op of a call node.
    pub fn op_of(&self, node: &NodeSpec) -> Option<&'a OpSpec> {
        match &node.kind {
            NodeKind::Call { op, .. } => self.ops.get(op.as_str()).copied(),
            _ => None,
        }
    }

    /// `(table, column)` a per-row call computes.
    pub fn column_of(&self, node: &str) -> Option<(&'a str, &'a str)> {
        self.column_of.get(node).copied()
    }

    /// The stored outputs of this graph's `disk_cache=True` ops.
    pub fn disk_cached(&self) -> DiskCached {
        let mut out = DiskCached::default();
        for n in &self.spec.nodes {
            let Some(op) = self.op_of(n).filter(|o| o.options.disk_cache) else {
                continue;
            };
            out.tables.insert(format!("cache:{}", op.name));
            if let Some((t, c)) = self.column_of(&n.id) {
                out.columns.insert((t.to_string(), c.to_string()));
            }
            if let Some(t) = self.table_of(&n.id) {
                out.tables.insert(t.to_string());
            }
        }
        for n in &self.spec.nodes {
            if let NodeKind::Of { table, .. } = &n.kind
                && out.tables.contains(table)
                && let Some(t) = self.table_of(&n.id)
            {
                out.tables.insert(t.to_string());
            }
        }
        out
    }

    /// The table a yielding call, view or `of` produces.
    pub fn table_of(&self, node: &str) -> Option<&'a str> {
        self.table_of.get(node).copied()
    }

    /// The node producing a table's rows (`None` for editable tables).
    pub fn producer(&self, table: &str) -> Option<&'a NodeSpec> {
        match &self.tables.get(table)?.source {
            TableSource::Node { node } => self.nodes.get(node.as_str()).copied(),
            TableSource::Editable | TableSource::Existing => None,
        }
    }

    /// Whether `table`'s rows are produced, through any chain of nodes, from `ancestor`'s.
    pub fn derives_from(&self, table: &str, ancestor: &str) -> bool {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut todo = vec![table.to_string()];
        while let Some(t) = todo.pop() {
            let Some(p) = self.producer(&t) else { continue };
            if !seen.insert(p.id.as_str()) {
                continue;
            }
            for i in self.inputs(p) {
                if i.table == ancestor {
                    return true;
                }
                todo.push(i.table);
            }
        }
        false
    }

    /// The node computing `table.column`, if it is a computed column.
    pub fn column_node(&self, table: &str, column: &str) -> Option<&'a NodeSpec> {
        let t = self.tables.get(table)?;
        let c = t.columns.iter().find(|c| c.name == column)?;
        self.nodes.get(c.node.as_str()).copied()
    }

    /// Tables a node reads, and how.
    pub fn inputs(&self, node: &NodeSpec) -> Vec<Input> {
        let mut out: Vec<Input> = Vec::new();
        let mut push = |table: &str, kind: InputKind, column: Option<&str>| {
            if let Some(i) = out.iter_mut().find(|i| i.table == table && i.kind == kind) {
                if let Some(c) = column
                    && !i.columns.iter().any(|x| x == c)
                {
                    i.columns.push(c.to_string());
                }
            } else {
                out.push(Input {
                    table: table.to_string(),
                    kind,
                    columns: column.map(|c| vec![c.to_string()]).unwrap_or_default(),
                });
            }
        };
        match &node.kind {
            NodeKind::Call {
                args, row_table, ..
            } => {
                if let Some(t) = row_table {
                    push(t, InputKind::Rows, None);
                }
                for a in args {
                    match &a.value {
                        ArgValue::Column { table, column, .. } => {
                            push(table, InputKind::Rows, Some(column))
                        }
                        ArgValue::Rows { table } => push(table, InputKind::Rows, None),
                        ArgValue::Stream { table, column, .. } => {
                            push(table, InputKind::Stream, column.as_deref())
                        }
                        ArgValue::Value { node } => {
                            if let Some(t) = self.table_of(node) {
                                push(t, InputKind::Value, None);
                            }
                        }
                        ArgValue::Const { .. } | ArgValue::Secret { .. } => {}
                    }
                }
            }
            NodeKind::View { inputs, .. } => {
                for t in inputs {
                    if !t.starts_with("fg.") {
                        push(t, InputKind::Sql, None);
                    }
                }
            }
            NodeKind::Of { table, .. } => push(table, InputKind::Of, None),
            NodeKind::Graph { .. } => {}
        }
        out
    }

    /// The nodes whose outputs are the targets, expanded under the run rule: a graph output
    /// lists every node of that graph; nodes that have no committed version (unnamed
    /// columns, `store=False` ops) run inside the listed nodes that read them.
    pub fn listed(&self, targets: &[Target]) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        let mut listed = BTreeSet::new();
        let mut live_tables = BTreeSet::new();
        for t in targets {
            match t {
                Target::Table { table } => match self.producer(table) {
                    Some(n) => {
                        listed.insert(n.id.clone());
                    }
                    None => {
                        if !matches!(self.table(table)?.source, TableSource::Editable) {
                            return Err(Error::Planning(format!(
                                "{table} is not defined here, so it cannot be run"
                            )));
                        }
                        live_tables.insert(table.clone());
                    }
                },
                Target::Column { table, column } => {
                    let n = self.column_node(table, column).ok_or_else(|| {
                        Error::Planning(format!("{table}.{column} is not a computed column"))
                    })?;
                    listed.insert(n.id.clone());
                }
                Target::Node { node } => {
                    self.node(node)?;
                    listed.insert(node.clone());
                }
            }
        }
        let loops = self.loops();
        let mut frontier: Vec<String> = listed.iter().cloned().collect();
        while let Some(id) = frontier.pop() {
            // Listing any node of a feedback loop runs the whole loop (design §3.10).
            for l in loops.iter().filter(|l| l.contains(&id)) {
                for m in l {
                    if listed.insert(m.clone()) {
                        frontier.push(m.clone());
                    }
                }
            }
            if let Some(graphs) = self.graphs_of.get(id.as_str()) {
                for g in graphs {
                    if let NodeKind::Graph { inner, .. } = &self.node(g)?.kind {
                        for i in inner {
                            if listed.insert(i.clone()) {
                                frontier.push(i.clone());
                            }
                        }
                    }
                }
            }
            let node = self.node(&id)?;
            if let NodeKind::Graph { inner, .. } = &node.kind {
                for i in inner {
                    if listed.insert(i.clone()) {
                        frontier.push(i.clone());
                    }
                }
            }
            // `t.of(T)` tables are projections of a call's yields: running the call fills them.
            if let NodeKind::Call { .. } = &node.kind
                && let Some(out) = self.table_of(&id)
            {
                for n in self.nodes.values() {
                    if matches!(&n.kind, NodeKind::Of { table, .. } if table == out)
                        && listed.insert(n.id.clone())
                    {
                        frontier.push(n.id.clone());
                    }
                }
            }
            // Listing a `t.of(T)` table runs the call whose yields it projects.
            if let NodeKind::Of { table, .. } = &node.kind
                && let Some(p) = self.producer(table)
                && listed.insert(p.id.clone())
            {
                frontier.push(p.id.clone());
            }
            // A function reading whole rows reads every named column, those without a
            // committed version included.
            for t in whole_rows(node) {
                for cn in self.unstored_columns(t) {
                    if listed.insert(cn.id.clone()) {
                        frontier.push(cn.id.clone());
                    }
                }
            }
            for input in self.inputs(node) {
                for c in &input.columns {
                    if let Some(cn) = self.column_node(&input.table, c) {
                        let stored = self
                            .table(&input.table)?
                            .columns
                            .iter()
                            .any(|x| x.name == *c && x.stored);
                        if (!stored || !self.stores(cn)) && listed.insert(cn.id.clone()) {
                            frontier.push(cn.id.clone());
                        }
                    }
                }
                if let Some(p) = self.producer(&input.table)
                    && (!self.stores(p) || self.projects_unstored(p))
                    && listed.insert(p.id.clone())
                {
                    frontier.push(p.id.clone());
                }
            }
        }
        listed.retain(|id| !matches!(self.nodes[id.as_str()].kind, NodeKind::Graph { .. }));
        Ok((listed, live_tables))
    }

    /// The nodes of `table`'s named columns that have no committed version: columns of a
    /// view that stores no rows, and of `store=False` ops.
    pub fn unstored_columns(&self, table: &str) -> Vec<&'a NodeSpec> {
        let Some(spec) = self.tables.get(table) else {
            return Vec::new();
        };
        spec.columns
            .iter()
            .filter(|c| !c.name.starts_with('~'))
            .filter_map(|c| {
                let n = *self.nodes.get(c.node.as_str())?;
                (!c.stored || !self.stores(n)).then_some(n)
            })
            .collect()
    }

    /// A `t.of(T)` over the yields of a `store=False` call: those yields exist only while
    /// the call runs, so a reader of the projection runs it too.
    pub fn projects_unstored(&self, node: &NodeSpec) -> bool {
        matches!(&node.kind, NodeKind::Of { table, .. }
            if self.producer(table).is_some_and(|p| !self.stores(p)))
    }

    /// Whether a node's output is stored (has a committed version).
    pub fn stores(&self, node: &NodeSpec) -> bool {
        match &node.kind {
            NodeKind::Call { op, .. } => self.ops.get(op.as_str()).is_none_or(|o| o.options.store),
            NodeKind::View { store, .. } => *store,
            NodeKind::Of { .. } | NodeKind::Graph { .. } => true,
        }
    }

    pub fn shape(&self, node: &NodeSpec) -> Option<Shape> {
        match &node.kind {
            NodeKind::Call { shape, .. } => Some(*shape),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> GraphSpec {
        serde_json::from_value(serde_json::json!({
            "ops": [{"name": "count", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                      "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "text", "stream": false}],
                      "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}],
            "nodes": [
                {"id": "n1", "kind": "call", "op": "count", "shape": "row", "key_base": "1".repeat(64), "row_table": "docs",
                 "args": [{"param": "text", "arg": "column", "table": "docs", "column": "text", "fields": []}]},
                {"id": "g", "kind": "graph", "name": "stage", "key": "2".repeat(64), "inner": ["n1"]}
            ],
            "tables": [{"name": "docs", "source": "editable", "named": true, "columns": [{"name": "words", "node": "n1", "stored": true}]}]
        }))
        .unwrap()
    }

    #[test]
    fn run_rule_lists_column_producers() {
        let s = spec();
        let g = GraphIndex::new(&s).unwrap();
        let (listed, live) = g
            .listed(&[Target::Column {
                table: "docs".into(),
                column: "words".into(),
            }])
            .unwrap();
        assert_eq!(listed.into_iter().collect::<Vec<_>>(), vec!["n1"]);
        assert!(live.is_empty());
        let (_, live) = g
            .listed(&[Target::Table {
                table: "docs".into(),
            }])
            .unwrap();
        assert!(live.contains("docs"));
        assert_eq!(g.inputs(g.node("n1").unwrap())[0].columns, vec!["text"]);
    }

    #[test]
    fn listing_a_projection_of_yields_runs_their_call() {
        let s: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [{"name": "budget", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                      "is_class": false, "is_async": false, "is_generator": true, "params": [{"name": "xs", "stream": true}],
                      "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}],
            "nodes": [
                {"id": "c", "kind": "call", "op": "budget", "shape": "stream", "key_base": "1".repeat(64), "row_table": null,
                 "args": [{"param": "xs", "arg": "stream", "table": "docs"}]},
                {"id": "o", "kind": "of", "table": "run", "type_name": "dict", "fields": null}
            ],
            "tables": [
                {"name": "docs", "source": "editable", "named": true, "columns": []},
                {"name": "run", "source": "node", "node": "c", "named": false, "columns": []},
                {"name": "adm", "source": "node", "node": "o", "named": true, "columns": []}
            ]
        }))
        .unwrap();
        let g = GraphIndex::new(&s).unwrap();
        let (listed, _) = g
            .listed(&[Target::Table {
                table: "adm".into(),
            }])
            .unwrap();
        assert_eq!(listed.into_iter().collect::<Vec<_>>(), vec!["c", "o"]);
    }
}
