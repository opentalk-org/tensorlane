use std::collections::{BTreeSet, HashMap, HashSet};

use fg_core::{Error, Result};
use fg_protocol::{
    ArgValue, GraphSpec, NodeKind, NodeSpec, OpSpec, Shape, TableSource, TableSpec, Target,
    WriterRows,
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

/// The tables named with `disk_cache=True` (design §7), and the op caches (`cache:<op>`)
/// of the ops that compute their rows and columns.
#[derive(Clone, Debug, Default)]
pub struct DiskCached {
    tables: BTreeSet<String>,
}

impl DiskCached {
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    pub fn tables(&self) -> impl Iterator<Item = &str> {
        self.tables.iter().map(String::as_str)
    }

    pub fn contains(&self, table: &str) -> bool {
        self.tables.contains(table)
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
    /// node id → (name, rank) of the writer it is, for a table with writers.
    writer_of: HashMap<&'a str, (&'a str, u64)>,
    /// node id → the outermost graph calls containing it.
    stages_of: HashMap<&'a str, Vec<&'a NodeSpec>>,
    /// outermost graph call id → its nodes, nested graphs' included.
    members: HashMap<&'a str, HashSet<&'a str>>,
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
        let mut writer_of = HashMap::new();
        for t in &spec.tables {
            if tables.insert(t.name.as_str(), t).is_some() {
                return Err(Error::Definition(format!(
                    "table {:?} is defined twice",
                    t.name
                )));
            }
            let produced: Vec<&str> = match &t.source {
                TableSource::Node { node } => vec![node.as_str()],
                TableSource::Writers { writers } => {
                    let mut out = Vec::new();
                    for w in writers {
                        let (WriterRows::Node { node }, Some(rank)) = (&w.rows, w.rank) else {
                            return Err(Error::Definition(format!(
                                "table {:?}: writer {:?} is resolved before the job is planned",
                                t.name, w.name
                            )));
                        };
                        let copies = spec.nodes.iter().any(|n| {
                            n.id == *node
                                && matches!(&n.kind, NodeKind::View { sources, .. } if !sources.is_empty())
                        });
                        if !copies {
                            writer_of.insert(node.as_str(), (w.name.as_str(), rank));
                        }
                        if !out.contains(&node.as_str()) {
                            out.push(node.as_str());
                        }
                    }
                    out
                }
                TableSource::Editable | TableSource::Existing => Vec::new(),
            };
            for node in produced {
                if !nodes.contains_key(node) {
                    return Err(Error::Definition(format!(
                        "table {:?} names unknown node {node}",
                        t.name
                    )));
                }
                if let Some(other) = table_of.insert(node, t.name.as_str()) {
                    return Err(Error::Definition(format!(
                        "node {node} produces both {other:?} and {:?}",
                        t.name
                    )));
                }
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
        let mut nested = HashSet::new();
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
                        nested.insert(i.as_str());
                    }
                }
                _ => {}
            }
        }
        let mut stages_of: HashMap<&str, Vec<&NodeSpec>> = HashMap::new();
        let mut members = HashMap::new();
        for n in &spec.nodes {
            if let NodeKind::Graph { inner, .. } = &n.kind
                && !nested.contains(n.id.as_str())
            {
                for i in inner {
                    stages_of.entry(i.as_str()).or_default().push(n);
                }
                members.insert(n.id.as_str(), inner.iter().map(String::as_str).collect());
            }
        }
        Ok(GraphIndex {
            spec,
            nodes,
            tables,
            ops,
            column_of,
            table_of,
            writer_of,
            stages_of,
            members,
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

    /// The tables of this graph named with `disk_cache=True`, with their ops' caches.
    pub fn disk_cached(&self) -> DiskCached {
        let mut out = DiskCached::default();
        for t in self.spec.tables.iter().filter(|t| t.disk_cache) {
            out.tables.insert(t.name.clone());
            let mut producers = self.producers(&t.name);
            while let Some(i) = producers
                .iter()
                .position(|n| matches!(n.kind, NodeKind::Of { .. }))
            {
                let NodeKind::Of { table, .. } = &producers.remove(i).kind else {
                    unreachable!()
                };
                producers.extend(self.producers(table));
            }
            let ops = producers
                .into_iter()
                .chain(
                    t.columns
                        .iter()
                        .filter_map(|c| self.nodes.get(c.node.as_str()).copied()),
                )
                .filter_map(|n| self.op_of(n));
            for op in ops {
                out.tables.insert(format!("cache:{}", op.name));
            }
        }
        out
    }

    /// The table a yielding call, view or `of` produces.
    pub fn table_of(&self, node: &str) -> Option<&'a str> {
        self.table_of.get(node).copied()
    }

    /// The nodes producing a table's rows: one, or one per writer this graph defines; none
    /// for editable tables and tables read as committed.
    pub fn producers(&self, table: &str) -> Vec<&'a NodeSpec> {
        let Some(spec) = self.tables.get(table) else {
            return Vec::new();
        };
        let ids: Vec<&str> = match &spec.source {
            TableSource::Node { node } => vec![node],
            TableSource::Writers { writers } => {
                let mut ids = Vec::new();
                for w in writers {
                    if let WriterRows::Node { node } = &w.rows
                        && !ids.contains(&node.as_str())
                    {
                        ids.push(node.as_str());
                    }
                }
                ids
            }
            TableSource::Editable | TableSource::Existing => Vec::new(),
        };
        ids.iter()
            .filter_map(|id| self.nodes.get(id).copied())
            .collect()
    }

    /// Whether `table` has a producing node in this graph.
    pub fn produced(&self, table: &str) -> bool {
        !self.producers(table).is_empty()
    }

    /// `(name, rank)` of the writer `node` is, when it writes a table with writers.
    pub fn writer_of(&self, node: &str) -> Option<(&'a str, u64)> {
        self.writer_of.get(node).copied()
    }

    /// Whether `table`'s rows are produced, through any chain of nodes, from `ancestor`'s.
    pub fn derives_from(&self, table: &str, ancestor: &str) -> bool {
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut todo = vec![table.to_string()];
        while let Some(t) = todo.pop() {
            for p in self.producers(&t) {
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
            NodeKind::View {
                inputs, sources, ..
            } => {
                for t in inputs {
                    if !t.starts_with("fg.") {
                        push(t, InputKind::Sql, None);
                    }
                }
                for a in sources {
                    if let Some(c) = &a.column {
                        push(&a.table, InputKind::Sql, Some(c));
                    }
                }
            }
            NodeKind::Of { table, .. } => push(table, InputKind::Of, None),
            NodeKind::Graph { .. } => {}
        }
        out
    }

    /// The nodes whose outputs are the targets, expanded under the run rule: a node inside a
    /// graph call lists the nodes of its outermost call that it reads, transitively; nodes
    /// that have no committed version (unnamed columns, `store=False` ops) run inside the
    /// listed nodes that read them.
    /// A table target is the whole dataset: its rows (from every writer the script defines)
    /// and every named column.
    fn list_table(
        &self,
        table: &str,
        listed: &mut BTreeSet<String>,
        live_tables: &mut BTreeSet<String>,
    ) -> Result<()> {
        let spec = self.table(table)?;
        let columns: Vec<&str> = spec
            .columns
            .iter()
            .filter(|c| !c.name.starts_with('~'))
            .map(|c| c.node.as_str())
            .collect();
        let producers = self.producers(table);
        if !producers.is_empty() {
            listed.extend(producers.iter().map(|n| n.id.clone()));
        } else if matches!(spec.source, TableSource::Editable) {
            live_tables.insert(table.to_string());
        } else if columns.is_empty() {
            return Err(Error::Planning(format!(
                "{table} is not defined here, so it cannot be run"
            )));
        }
        listed.extend(columns.into_iter().map(str::to_string));
        Ok(())
    }

    pub fn listed(&self, targets: &[Target]) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        let mut listed = BTreeSet::new();
        let mut live_tables = BTreeSet::new();
        for t in targets {
            match t {
                Target::Table { table } => {
                    self.list_table(table, &mut listed, &mut live_tables)?;
                }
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
            let node = self.node(&id)?;
            // Inside a graph call, a node lists what it reads from the same outermost call,
            // stored or not.
            let stages = self
                .stages_of
                .get(id.as_str())
                .map_or(&[][..], Vec::as_slice);
            if !stages.is_empty() {
                let in_stage = |n: &str| {
                    stages
                        .iter()
                        .any(|g| self.members[g.id.as_str()].contains(n))
                };
                let init = self.op_of(node).into_iter().flat_map(|o| &o.init_values);
                let deps = self.deps(node);
                for n in deps.into_iter().chain(init.map(|v| v.node.as_str())) {
                    if in_stage(n) && listed.insert(n.to_string()) {
                        frontier.push(n.to_string());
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
            if let NodeKind::Of { table, .. } = &node.kind {
                for p in self.producers(table) {
                    if listed.insert(p.id.clone()) {
                        frontier.push(p.id.clone());
                    }
                }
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
                for p in self.producers(&input.table) {
                    if (!self.stores(p) || self.projects_unstored(p)) && listed.insert(p.id.clone())
                    {
                        frontier.push(p.id.clone());
                    }
                }
            }
        }
        listed.retain(|id| !matches!(self.nodes[id.as_str()].kind, NodeKind::Graph { .. }));
        Ok((listed, live_tables))
    }

    /// The editable tables that `listed` nodes read (rule 3 of design §3.4: roots, read at
    /// their latest version).
    pub fn editable_reads(&self, listed: &BTreeSet<String>) -> BTreeSet<String> {
        listed
            .iter()
            .filter_map(|id| self.nodes.get(id.as_str()))
            .flat_map(|n| self.reads(n))
            .filter(|(t, _)| {
                self.tables
                    .get(t)
                    .is_some_and(|s| matches!(s.source, TableSource::Editable))
            })
            .map(|(t, _)| t.to_string())
            .collect()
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
            if self.producers(table).iter().any(|p| !self.stores(p)))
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
        let (listed, live) = g
            .listed(&[Target::Table {
                table: "docs".into(),
            }])
            .unwrap();
        assert_eq!(
            listed.into_iter().collect::<Vec<_>>(),
            vec!["n1"],
            "a table target runs its columns"
        );
        assert!(live.contains("docs"));
        assert_eq!(g.inputs(g.node("n1").unwrap())[0].columns, vec!["text"]);
    }

    #[test]
    fn a_graph_output_lists_only_the_inner_nodes_it_reads() {
        let op = |name: &str| {
            serde_json::json!({"name": name, "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}})
        };
        let call = |id: &str, op: &str, column: &str| {
            serde_json::json!({"id": id, "kind": "call", "op": op, "shape": "row", "key_base": "1".repeat(64), "row_table": "docs",
                "args": [{"param": "x", "arg": "column", "table": "docs", "column": column, "fields": []}]})
        };
        let s: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [op("a"), op("b"), op("c")],
            "nodes": [
                call("na", "a", "x"), call("nb", "b", "a"), call("nc", "c", "x"),
                {"id": "v", "kind": "view", "sql": "SELECT * FROM docs JOIN other.events USING (_id)", "params": {}, "store": true, "inputs": ["docs", "other.events"]},
                {"id": "inner", "kind": "graph", "name": "inner", "key": "2".repeat(64), "inner": ["na"]},
                {"id": "g", "kind": "graph", "name": "stage", "key": "3".repeat(64), "inner": ["na", "inner", "nb", "nc", "v"]}
            ],
            "tables": [
                {"name": "docs", "source": "editable", "named": true, "columns": [
                    {"name": "a", "node": "na", "stored": true}, {"name": "b", "node": "nb", "stored": true},
                    {"name": "c", "node": "nc", "stored": true}]},
                {"name": "joined", "source": "node", "node": "v", "named": true, "columns": []},
                {"name": "notes", "source": "editable", "named": true, "columns": []}
            ]
        }))
        .unwrap();
        let g = GraphIndex::new(&s).unwrap();
        let listed = |column: &str| {
            let (listed, live) = g
                .listed(&[Target::Column {
                    table: "docs".into(),
                    column: column.into(),
                }])
                .unwrap();
            assert!(live.is_empty(), "an unlisted editable table is no target");
            assert_eq!(
                g.editable_reads(&listed).into_iter().collect::<Vec<_>>(),
                vec!["docs"],
                "notes is not read"
            );
            listed.into_iter().collect::<Vec<_>>()
        };
        assert_eq!(listed("b"), vec!["na", "nb"]);
        assert_eq!(listed("c"), vec!["nc"]);
        let (listed, _) = g
            .listed(&[Target::Table {
                table: "joined".into(),
            }])
            .unwrap();
        assert_eq!(
            listed.into_iter().collect::<Vec<_>>(),
            vec!["na", "nb", "nc", "v"],
            "SQL reads every named column"
        );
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
