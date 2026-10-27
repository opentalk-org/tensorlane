//! What `fg diagram` draws from a `GraphSpec`: one box per table, view, value and external
//! input, and one edge per input of a node, labelled with its shape, call and placement.
//! Boxes are keyed by table and op names (node ids differ between client processes), so
//! the same definitions give the same diagram.

use std::collections::{BTreeMap, BTreeSet};

use fg_core::Result;
use fg_protocol::{ArgSpec, ArgValue, GraphSpec, NodeKind, NodeSpec, Shape, TableSource};

use crate::index::GraphIndex;
use crate::layout::{Diagram, Edge, NodeBox};

/// Rows done and cached per op (and per view), from a job's progress.
pub type Counts = BTreeMap<String, (u64, u64)>;

/// What the caller fills into a box from storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sample {
    /// Columns and the first rows of a stored table; `yields`: an op's yields table, whose
    /// `type` column names the type of each yield.
    Rows {
        table: String,
        yields: bool,
    },
    /// Columns only: a `store=False` view keeps no rows.
    Columns {
        table: String,
    },
    None,
}

/// A diagram with, per box, what to read from storage.
#[derive(Clone, Debug, Default)]
pub struct Described {
    pub diagram: Diagram,
    pub samples: BTreeMap<String, Sample>,
    /// The rows of `fg.edges`: every edge of the diagram, then the ones it draws inside a box.
    pub flows: Vec<Flow>,
}

/// One input of a node (a row of `fg.edges`). Besides the diagram's edges, a column computed
/// from its own table has `upstream` equal to `downstream`, and a box nothing flows into (an
/// editable or external table, a source or value call) has one flow without `upstream`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Flow {
    pub upstream: Option<String>,
    pub downstream: String,
    /// The op or view whose counters it carries.
    pub op: Option<String>,
    pub label: Vec<String>,
}

/// A call's shape in the API's terms; `+ .result` when something reads its return value.
fn shape_label(shape: Shape, result_read: bool) -> String {
    let base = match shape {
        Shape::Row => "1→1 (return)",
        Shape::Expand => "1→N (yield)",
        Shape::Source => "0→N (yield)",
        Shape::Stream => "N→M (yield)",
        Shape::Reduce => "N→1 (return)",
        Shape::RowStream => "1→1 (return) + stream in",
        Shape::ExpandStream => "1→N (yield) + stream in",
        Shape::Value => "0→1 (return)",
        Shape::Actor => "actor (method calls)",
    };
    match result_read && shape.yields_rows() {
        true => format!("{base} + .result"),
        false => base.to_string(),
    }
}

fn external_title(table: &str) -> String {
    match table.split_once('.') {
        Some(("fg", _)) => format!("table `{table}`"),
        Some((format @ ("parquet" | "delta" | "iceberg"), rest)) => {
            format!("external {format} `{}`", rest.trim_matches('"'))
        }
        _ => format!("table `{table}`"),
    }
}

fn short_type(t: &str) -> &str {
    t.rsplit([':', '.']).next().unwrap_or(t)
}

struct Builder<'a> {
    ix: GraphIndex<'a>,
    spec: &'a GraphSpec,
    counts: &'a Counts,
    current: Option<&'a BTreeSet<String>>,
    set_based: &'a SetBased,
    /// Calls whose return value something reads (`.result`, `init=`).
    result_read: BTreeSet<String>,
    /// Box key → its markers (`store=False`, `by=`, `count=`, `@graph`), the box's second line.
    markers: BTreeMap<String, Vec<String>>,
    /// Box key → the graphs whose calls made it: (inner nodes, name).
    graphs: BTreeMap<String, Vec<(usize, String)>>,
    boxes: Vec<NodeBox>,
    by_key: BTreeMap<String, usize>,
    edges: Vec<Edge>,
    flows: Vec<Flow>,
    samples: BTreeMap<String, Sample>,
    /// Table name → box key.
    table_box: BTreeMap<String, String>,
    /// Node id of an N→1 or value call → box key.
    value_box: BTreeMap<String, String>,
    /// Titles of anonymous boxes, to number repeats.
    seen: BTreeMap<String, usize>,
}

impl<'a> Builder<'a> {
    fn add(&mut self, key: String, title: String, sample: Sample) -> String {
        if !self.by_key.contains_key(&key) {
            self.by_key.insert(key.clone(), self.boxes.len());
            self.boxes.push(NodeBox {
                key: key.clone(),
                title,
                ..NodeBox::default()
            });
            self.samples.insert(key.clone(), sample);
        }
        key
    }

    fn anonymous(&mut self, title: String) -> String {
        let n = self.seen.entry(title.clone()).or_default();
        *n += 1;
        format!("{title}#{n}")
    }

    fn note(&mut self, key: &str, note: String) {
        self.boxes[self.by_key[key]].notes.push(note);
    }

    fn mark(&mut self, key: &str, marker: String) {
        let m = self.markers.entry(key.to_string()).or_default();
        if !m.contains(&marker) {
            m.push(marker);
        }
    }

    /// The markers an op's options put on the box of its output.
    fn mark_op(&mut self, key: &str, op: &str) {
        if let Ok(spec) = self.ix.op(op) {
            if !spec.options.store {
                self.mark(key, "store=False".into());
            }
            if let Some(by) = &spec.options.by {
                self.mark(key, format!("by={by}"));
            }
        }
        if let Some(w) = self.worker(op)
            && w.count > 1
        {
            self.mark(key, format!("count={}", w.count));
        }
    }

    fn worker(&self, op: &str) -> Option<&'a fg_protocol::WorkerSpec> {
        self.spec
            .workers
            .iter()
            .find(|w| w.ops.iter().any(|o| o == op))
    }

    fn edge(&mut self, from: Option<&str>, to: &str, op: Option<&str>, label: Vec<String>) {
        let flow = Flow {
            upstream: from.map(str::to_string),
            downstream: to.into(),
            op: op.map(str::to_string),
            label,
        };
        if self.flows.contains(&flow) {
            return;
        }
        if let Some(from) = from
            && from != to
        {
            self.edges.push(Edge {
                from: from.into(),
                to: to.into(),
                label: flow.label.clone(),
            });
        }
        self.flows.push(flow);
    }

    fn op_name(&self, node: &str) -> &'a str {
        match self.ix.node(node).map(|n| &n.kind) {
            Ok(NodeKind::Call { op, .. }) => op,
            _ => "?",
        }
    }

    /// The readable name of a column: computed columns without a name show their op.
    fn column(&self, column: &str) -> String {
        match column.strip_prefix('~') {
            Some(node) => format!("~{}", self.op_name(node)),
            None => column.to_string(),
        }
    }

    fn table_name(&self, t: &str) -> String {
        match self.ix.table(t) {
            Ok(spec) if spec.named => t.to_string(),
            _ => match self.ix.producer(t).map(|n| &n.kind) {
                Some(NodeKind::Call { op, .. }) => format!("{op}(…)"),
                Some(NodeKind::Of { type_name, .. }) => format!(".of({})", short_type(type_name)),
                _ => t.to_string(),
            },
        }
    }

    /// The box holding a Value: an N→1 or value call's own box, or the table of the
    /// generator call whose `.result` it is.
    fn value_source(&self, node: &str) -> Option<String> {
        self.value_box.get(node).cloned().or_else(|| {
            self.ix
                .table_of(node)
                .and_then(|t| self.table_box.get(t).cloned())
        })
    }

    fn value_name(&self, node: &str) -> String {
        if self.value_box.contains_key(node) {
            self.op_name(node).to_string()
        } else {
            format!("{}.result", self.op_name(node))
        }
    }

    fn arg(&self, a: &ArgSpec) -> String {
        match &a.value {
            ArgValue::Const { repr, .. } => format!("{}={repr}", a.param),
            ArgValue::Column { column, fields, .. } => std::iter::once(self.column(column))
                .chain(fields.iter().cloned())
                .collect::<Vec<_>>()
                .join("."),
            ArgValue::Rows { table } => self.table_name(table),
            ArgValue::Stream { table, column, .. } => match column {
                Some(c) => format!("{}.{}", self.table_name(table), self.column(c)),
                None => self.table_name(table),
            },
            ArgValue::Value { node } => format!("{}={}", a.param, self.value_name(node)),
            ArgValue::Secret { name } => format!("{}=secret({name})", a.param),
        }
    }

    /// The worker line: `on <worker>`.
    fn placement(&self, op: &str) -> String {
        format!(
            "on {}",
            self.worker(op).map_or("default", |w| w.name.as_str())
        )
    }

    /// `done N cached M` of a job's op or view, if any.
    fn counted(&self, name: &str) -> Option<String> {
        self.counts
            .get(name)
            .map(|(done, cached)| format!("done {done} · cached {cached}"))
    }

    fn tables(&mut self) {
        for t in &self.spec.tables {
            let producer = self.ix.producer(&t.name).map(|n| &n.kind);
            let rows = Sample::Rows {
                table: t.name.clone(),
                yields: false,
            };
            let mut marks: Vec<String> = vec![];
            let (title, sample) = match (&t.source, producer) {
                (TableSource::Editable, _) => (format!("editable table `{}`", t.name), rows),
                (TableSource::Existing, _) => (format!("table `{}`", t.name), rows),
                (
                    _,
                    Some(NodeKind::View {
                        sql, inputs, store, ..
                    }),
                ) => {
                    let live: BTreeSet<String> = inputs
                        .iter()
                        .filter(|i| self.ix.producer(i).is_some())
                        .cloned()
                        .collect();
                    marks.push(
                        match (self.set_based)(sql, &live, &|a, b| self.ix.derives_from(a, b)) {
                            true => "set-based".to_string(),
                            false => "row-local".to_string(),
                        },
                    );
                    let sample = match store {
                        true => rows,
                        false => {
                            marks.push("store=False".into());
                            Sample::Columns {
                                table: t.name.clone(),
                            }
                        }
                    };
                    (format!("view `{}`", t.name), sample)
                }
                (_, Some(NodeKind::Call { op, shape, .. })) => {
                    let name = if t.named {
                        t.name.as_str()
                    } else {
                        op.as_str()
                    };
                    let kind = match shape {
                        Shape::Stream | Shape::Source => "streaming call",
                        _ => "table",
                    };
                    let sample = match self.ix.op(op).is_ok_and(|o| o.options.store) {
                        true => Sample::Rows {
                            table: t.name.clone(),
                            yields: true,
                        },
                        false => Sample::None,
                    };
                    (format!("{kind} `{name}`"), sample)
                }
                (_, Some(NodeKind::Of { type_name, .. })) => {
                    let name = match t.named {
                        true => t.name.clone(),
                        false => format!(".of({})", short_type(type_name)),
                    };
                    (format!("table `{name}`"), rows)
                }
                _ => (format!("table `{}`", t.name), rows),
            };
            let key = match t.named {
                true => t.name.clone(),
                false => self.anonymous(title.clone()),
            };
            let key = self.add(key, title, sample);
            for m in marks {
                self.mark(&key, m);
            }
            let columns: Vec<String> = t
                .columns
                .iter()
                .filter(|c| c.stored)
                .filter(|c| {
                    self.current
                        .is_none_or(|r| r.contains(&format!("{}.{}", t.name, c.name)))
                })
                .map(|c| c.name.clone())
                .chain(["_id".to_string()])
                .collect();
            self.boxes[self.by_key[&key]].columns = columns;
            self.table_box.insert(t.name.clone(), key);
        }
        for n in &self.spec.nodes {
            if let NodeKind::Call {
                op,
                shape: Shape::Reduce | Shape::Value,
                ..
            } = &n.kind
            {
                let title = format!("value `{op}`");
                let key = self.anonymous(title.clone());
                let key = self.add(key, title, Sample::None);
                self.value_box.insert(n.id.clone(), key);
            }
        }
    }

    fn input_box(&mut self, table: &str) -> String {
        if let Some(k) = self.table_box.get(table) {
            return k.clone();
        }
        let title = external_title(table);
        let key = self.add(table.to_string(), title, Sample::None);
        self.table_box.insert(table.to_string(), key.clone());
        key
    }

    fn call(&mut self, n: &NodeSpec) {
        let NodeKind::Call {
            op,
            shape,
            args,
            row_table,
            ..
        } = &n.kind
        else {
            return;
        };
        let call = format!(
            "{op}({})",
            args.iter()
                .map(|a| self.arg(a))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let placement = self.placement(op);
        let (target, column) = match shape {
            Shape::Row | Shape::RowStream => {
                let Some((t, c)) = self.ix.column_of(&n.id) else {
                    return;
                };
                if !c.starts_with('~')
                    && self
                        .current
                        .is_some_and(|r| !r.contains(&format!("{t}.{c}")))
                {
                    return;
                }
                (self.table_box[t].clone(), Some(self.column(c)))
            }
            Shape::Reduce | Shape::Value => (self.value_box[&n.id].clone(), None),
            _ => match self.ix.table_of(&n.id) {
                Some(t) => (self.table_box[t].clone(), None),
                None => return,
            },
        };
        let counted = self.counted(op);
        let shape_line = shape_label(*shape, self.result_read.contains(&n.id));
        let mut label = vec![shape_line.clone(), call.clone(), placement.clone()];
        label.extend(counted.clone());
        if column.is_none() {
            self.mark_op(&target, op);
        }
        let mut sources: Vec<String> = vec![];
        if let Some(t) = row_table {
            sources.push(self.input_box(t));
        }
        for a in args {
            match &a.value {
                ArgValue::Stream { table, .. } | ArgValue::Rows { table } => {
                    sources.push(self.input_box(table));
                }
                ArgValue::Column { table, .. } => sources.push(self.input_box(table)),
                _ => {}
            }
        }
        let mut drawn = false;
        let mut uniq = BTreeSet::new();
        if sources.is_empty() {
            self.edge(None, &target, Some(op), label.clone());
        }
        for s in sources {
            if uniq.insert(s.clone()) {
                self.edge(Some(&s), &target, Some(op), label.clone());
                drawn |= s != target;
            }
        }
        // A column, or a call with no input drawn as an edge: two lines in its box.
        let head = match &column {
            Some(c) => Some(format!("{c} = {call}")),
            None if !drawn => Some(call.clone()),
            None => None,
        };
        if let Some(head) = head {
            self.note(&target, head);
            self.note(&target, format!("  {shape_line} · {placement}"));
            if let Some(c) = counted {
                self.note(&target, format!("  {c}"));
            }
        }
        for a in args {
            if let ArgValue::Value { node } = &a.value
                && let Some(from) = self.value_source(node)
            {
                self.edge(
                    Some(&from),
                    &target,
                    Some(op),
                    vec![
                        format!("value in ({}=)", a.param),
                        call.clone(),
                        placement.clone(),
                    ],
                );
            }
        }
        if let Ok(o) = self.ix.op(op) {
            for iv in &o.init_values {
                if let Some(from) = self.value_source(&iv.node) {
                    self.edge(
                        Some(&from),
                        &target,
                        Some(op),
                        vec![
                            format!("value in (init {}=)", iv.param),
                            call.clone(),
                            placement.clone(),
                        ],
                    );
                }
            }
        }
    }

    fn view(&mut self, n: &NodeSpec) {
        let NodeKind::View { inputs, .. } = &n.kind else {
            return;
        };
        let Some(name) = self.ix.table_of(&n.id).map(str::to_string) else {
            return;
        };
        let Some(target) = self.table_box.get(&name).cloned() else {
            return;
        };
        if let Some(c) = self.counted(&name) {
            self.note(&target, c);
        }
        for t in inputs {
            let from = self.input_box(t);
            self.edge(Some(&from), &target, Some(&name), vec!["SQL".into()]);
        }
    }

    fn of(&mut self, n: &NodeSpec) {
        let NodeKind::Of {
            table, type_name, ..
        } = &n.kind
        else {
            return;
        };
        let Some(target) = self
            .ix
            .table_of(&n.id)
            .and_then(|t| self.table_box.get(t).cloned())
        else {
            return;
        };
        let from = self.input_box(table);
        self.edge(
            Some(&from),
            &target,
            None,
            vec![format!(".of({})", short_type(type_name))],
        );
    }

    fn graph(&mut self, n: &NodeSpec) {
        let NodeKind::Graph { name, inner, .. } = &n.kind else {
            return;
        };
        for i in inner {
            let target = self.value_box.get(i).cloned().or_else(|| {
                self.ix
                    .table_of(i)
                    .or_else(|| self.ix.column_of(i).map(|(t, _)| t))
                    .and_then(|t| self.table_box.get(t).cloned())
            });
            if let Some(t) = target {
                // A graph defined in a function is named `f.<locals>.g`: the box shows `g`.
                let short = name.rsplit('.').next().unwrap_or(name);
                self.graphs
                    .entry(t)
                    .or_default()
                    .push((inner.len(), short.to_string()));
            }
        }
    }
}

/// Whether a view waits for complete inputs: `(sql, live inputs, upstream(a, b))`, as
/// `fg_sql::classify` decides.
pub type SetBased = dyn Fn(&str, &BTreeSet<String>, &dyn Fn(&str, &str) -> bool) -> bool;

/// The diagram of one job's definitions. `set_based(sql, live inputs, upstream)` says whether a view
/// waits for complete inputs; `counts` adds per-op progress; `current` (`table.column`),
/// if given, keeps only the named columns whose recipes are current.
pub fn describe(
    spec: &GraphSpec,
    set_based: &SetBased,
    counts: &Counts,
    current: Option<&BTreeSet<String>>,
) -> Result<Described> {
    let mut b = Builder {
        ix: GraphIndex::new(spec)?,
        spec,
        counts,
        current,
        set_based,
        result_read: spec
            .nodes
            .iter()
            .flat_map(|n| match &n.kind {
                NodeKind::Call { args, .. } => args
                    .iter()
                    .filter_map(|a| match &a.value {
                        ArgValue::Value { node } => Some(node.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => vec![],
            })
            .chain(
                spec.ops
                    .iter()
                    .flat_map(|o| o.init_values.iter().map(|v| v.node.clone())),
            )
            .collect(),
        markers: BTreeMap::new(),
        graphs: BTreeMap::new(),
        boxes: vec![],
        by_key: BTreeMap::new(),
        edges: vec![],
        flows: vec![],
        samples: BTreeMap::new(),
        table_box: BTreeMap::new(),
        value_box: BTreeMap::new(),
        seen: BTreeMap::new(),
    };
    b.tables();
    for n in &spec.nodes {
        match &n.kind {
            NodeKind::Call { .. } => b.call(n),
            NodeKind::View { .. } => b.view(n),
            NodeKind::Of { .. } => b.of(n),
            NodeKind::Graph { .. } => {}
        }
    }
    for n in &spec.nodes {
        b.graph(n);
    }
    // Nested graphs are one marker, the outermost first: a graph holds every node of the
    // graphs it calls, so it has more inner nodes.
    for (key, mut graphs) in std::mem::take(&mut b.graphs) {
        graphs.sort_by(|x, y| y.0.cmp(&x.0).then_with(|| x.1.cmp(&y.1)));
        graphs.dedup_by(|x, y| x.1 == y.1);
        let names: Vec<String> = graphs.into_iter().map(|(_, n)| n).collect();
        b.mark(&key, format!("@graph {}", names.join(" › ")));
    }
    for bx in &mut b.boxes {
        if let Some(m) = b.markers.get(&bx.key) {
            bx.notes.insert(0, m.join(" · "));
        }
    }
    let unfed: Vec<String> = b
        .boxes
        .iter()
        .filter(|bx| !b.flows.iter().any(|f| f.downstream == bx.key))
        .map(|bx| bx.key.clone())
        .collect();
    for key in unfed {
        b.edge(None, &key, None, vec![]);
    }
    // The diagram's edges first, in its order.
    b.flows
        .sort_by_key(|f| f.upstream.is_none() || f.upstream.as_ref() == Some(&f.downstream));
    Ok(Described {
        diagram: Diagram {
            boxes: b.boxes,
            edges: b.edges,
        },
        samples: b.samples,
        flows: b.flows,
    })
}

/// Definitions of several jobs, in submit order: a later job's box replaces an earlier
/// one with the same key, together with the edges into it.
pub fn merge(jobs: Vec<Described>) -> Described {
    let mut out = Described::default();
    for d in jobs {
        let keys: BTreeSet<&str> = d.diagram.boxes.iter().map(|b| b.key.as_str()).collect();
        out.diagram.edges.retain(|e| !keys.contains(e.to.as_str()));
        out.flows.retain(|f| !keys.contains(f.downstream.as_str()));
        out.flows.extend(d.flows);
        for b in d.diagram.boxes {
            match out.diagram.boxes.iter_mut().find(|o| o.key == b.key) {
                Some(o) => *o = b,
                None => out.diagram.boxes.push(b),
            }
        }
        for e in d.diagram.edges {
            if !out.diagram.edges.contains(&e) {
                out.diagram.edges.push(e);
            }
        }
        out.samples.extend(d.samples);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn described(boxes: &[(&str, &str)], edges: &[(&str, &str)]) -> Described {
        Described {
            diagram: Diagram {
                boxes: boxes
                    .iter()
                    .map(|(key, title)| NodeBox {
                        key: key.to_string(),
                        title: title.to_string(),
                        ..NodeBox::default()
                    })
                    .collect(),
                edges: edges
                    .iter()
                    .map(|(from, to)| Edge {
                        from: from.to_string(),
                        to: to.to_string(),
                        label: vec![],
                    })
                    .collect(),
            },
            samples: BTreeMap::new(),
            flows: vec![],
        }
    }

    #[test]
    fn flows_are_the_drawn_edges_then_columns_and_unfed_boxes() {
        let op = |name: &str, generator: bool| {
            serde_json::json!({"name": name, "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                "is_class": false, "is_async": false, "is_generator": generator, "params": [{"name": "text", "stream": false}],
                "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}})
        };
        let spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [op("words", false), op("split", true)],
            "nodes": [
                {"id": "w", "kind": "call", "op": "words", "shape": "row", "key_base": "1".repeat(64), "row_table": "docs",
                 "args": [{"param": "text", "arg": "column", "table": "docs", "column": "text", "fields": []}]},
                {"id": "s", "kind": "call", "op": "split", "shape": "expand", "key_base": "2".repeat(64), "row_table": "docs",
                 "args": [{"param": "text", "arg": "column", "table": "docs", "column": "text", "fields": []}]},
                {"id": "v", "kind": "view", "sql": "SELECT _id, text FROM parts", "params": {}, "store": true, "inputs": ["parts"]}
            ],
            "tables": [
                {"name": "docs", "source": "editable", "named": true, "columns": [{"name": "words", "node": "w", "stored": true}]},
                {"name": "parts", "source": "node", "node": "s", "named": true, "columns": []},
                {"name": "long", "source": "node", "node": "v", "named": true, "columns": []},
                {"name": "notes", "source": "editable", "named": true, "columns": []}
            ]
        }))
        .unwrap();
        let d = describe(&spec, &|_, _, _| false, &Counts::new(), None).unwrap();
        let flow = |up: Option<&str>, down: &str, op: Option<&str>, label: &[&str]| Flow {
            upstream: up.map(str::to_string),
            downstream: down.into(),
            op: op.map(str::to_string),
            label: label.iter().map(|l| l.to_string()).collect(),
        };
        assert_eq!(
            d.flows,
            [
                flow(
                    Some("docs"),
                    "parts",
                    Some("split"),
                    &["1→N (yield)", "split(text)", "on default"]
                ),
                flow(Some("parts"), "long", Some("long"), &["SQL"]),
                flow(
                    Some("docs"),
                    "docs",
                    Some("words"),
                    &["1→1 (return)", "words(text)", "on default"]
                ),
                flow(None, "notes", None, &[]),
            ]
        );
        let drawn: Vec<Edge> = d
            .flows
            .iter()
            .filter_map(|f| {
                let from = f.upstream.clone().filter(|u| *u != f.downstream)?;
                Some(Edge {
                    from,
                    to: f.downstream.clone(),
                    label: f.label.clone(),
                })
            })
            .collect();
        assert_eq!(
            drawn, d.diagram.edges,
            "the edges fg diagram draws, in its order"
        );
    }

    #[test]
    fn a_later_job_replaces_a_box_and_the_edges_into_it() {
        let older = described(&[("a", "old a"), ("b", "old b")], &[("a", "b")]);
        let newer = described(&[("c", "c"), ("b", "new b")], &[("c", "b")]);
        let merged = merge(vec![older, newer]).diagram;
        let titles: Vec<&str> = merged.boxes.iter().map(|b| b.title.as_str()).collect();
        assert_eq!(titles, ["old a", "new b", "c"]);
        let edges: Vec<(&str, &str)> = merged
            .edges
            .iter()
            .map(|e| (e.from.as_str(), e.to.as_str()))
            .collect();
        assert_eq!(edges, [("c", "b")]);
    }
}
