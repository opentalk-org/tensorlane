//! The graph `fg graph` prints from a `GraphSpec`: one box per table, view and external input,
//! one box per call (its op, call, shape, placement and output), and one edge per real
//! dependency: from the op computing a column to each call and view reading it. Boxes are
//! keyed by table names and by what each call writes (node ids differ between client
//! processes), so the same definitions give the same diagram.

use std::collections::{BTreeMap, BTreeSet};

use fg_core::Result;
use fg_protocol::{ArgSpec, ArgValue, GraphSpec, NodeKind, NodeSpec, Shape, TableSource};

use crate::index::{GraphIndex, ViewFacts};

/// Boxes and the edges between them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Diagram {
    pub boxes: Vec<NodeBox>,
    pub edges: Vec<Edge>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeBox {
    pub key: String,
    pub kind: BoxKind,
    pub title: String,
    pub notes: Vec<String>,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    /// Step status of an op box (spec 4.7): `describe` leaves None; the coordinator fills it
    /// from coverage and `PlanError::Stale`.
    pub status: Option<StepStatus>,
    pub doc: Option<String>,
    pub sql: Option<String>,
}

/// "current" | "data behind" (coverage has uncovered rows) | "code behind" (in
/// `PlanError::Stale`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepStatus {
    Current,
    DataBehind,
    CodeBehind,
}

impl StepStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            StepStatus::Current => "current",
            StepStatus::DataBehind => "data behind",
            StepStatus::CodeBehind => "code behind",
        }
    }
}

/// A table box (inputs, views, yields tables) or an op's box.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BoxKind {
    #[default]
    Table,
    Op,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub from: String,
    pub to: String,
    pub label: Vec<String>,
}

/// What the caller fills into a box from storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sample {
    /// Columns and the first rows of a stored table but its `computed` columns, which their
    /// ops' boxes show; `yields`: an op's yields table, whose `type` column names the type of
    /// each yield.
    Rows {
        table: String,
        yields: bool,
        computed: Vec<String>,
    },
    /// The first rows of one computed column, in its op's box.
    Column {
        table: String,
        column: String,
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
    /// The rows of `fg.edges`: the inputs of each table and value box.
    pub flows: Vec<Flow>,
    /// Box key → the op or view whose counters it shows (`fg ui`).
    pub counters: BTreeMap<String, String>,
    pub groups: Vec<GraphGroup>,
}

/// A graph invocation, identified by its node rather than its display name.
#[derive(Clone, Debug)]
pub struct GraphGroup {
    pub id: String,
    pub name: String,
    pub parent: Option<String>,
    pub members: Vec<String>,
}

/// One input of a table or value box (a row of `fg.edges`): a column computed from its own
/// table has `upstream` equal to `downstream`, and a box nothing flows into (an editable or
/// external table, a source or value call) has one flow without `upstream`.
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
    if result_read && shape.yields_rows() {
        format!("{base} + .result")
    } else {
        base.to_string()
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
    current: Option<&'a BTreeSet<String>>,
    /// Calls whose return value something reads (`.result`, `init=`).
    result_read: BTreeSet<String>,
    /// Box key → its markers (`not stored`, `by=`, `count=`, `@graph`), the box's second line.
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
    /// Node id of a call → its op's box key (a value call's is its value box).
    op_box: BTreeMap<String, String>,
    /// Titles of anonymous boxes, to number repeats.
    seen: BTreeMap<String, usize>,
    counters: BTreeMap<String, String>,
}

impl<'a> Builder<'a> {
    fn add(&mut self, key: String, kind: BoxKind, title: String, sample: Sample) -> String {
        if !self.by_key.contains_key(&key) {
            self.by_key.insert(key.clone(), self.boxes.len());
            self.boxes.push(NodeBox {
                key: key.clone(),
                kind,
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

    /// The markers an op's options put on its box.
    fn mark_op(&mut self, key: &str, op: &str) {
        if let Ok(spec) = self.ix.op(op) {
            if !spec.options.store {
                self.mark(key, "not stored".into());
            }
            if let Some(by) = &spec.options.by {
                self.mark(key, format!("by={by}"));
            }
        }
        if let Some(w) = self.worker(op).filter(|w| w.count > 1) {
            self.mark(key, format!("count={}", w.count));
        }
    }

    fn worker(&self, op: &str) -> Option<&'a fg_protocol::WorkerSpec> {
        self.spec
            .workers
            .iter()
            .find(|w| w.ops.iter().any(|o| o == op))
    }

    /// A row of `fg.edges`.
    fn flow(&mut self, from: Option<&str>, to: &str, op: Option<&str>, label: Vec<String>) {
        let upstream = from.map(str::to_string);
        let flow = Flow {
            upstream,
            downstream: to.into(),
            op: op.map(str::to_string),
            label,
        };
        if !self.flows.contains(&flow) {
            self.flows.push(flow);
        }
    }

    /// An arrow of the diagram.
    fn link(&mut self, from: &str, to: &str, label: Vec<String>) {
        let edge = Edge {
            from: from.into(),
            to: to.into(),
            label,
        };
        if from != to && !self.edges.contains(&edge) {
            self.edges.push(edge);
        }
    }

    fn op_name(&self, node: &str) -> &'a str {
        match self.ix.try_node(node).map(|n| &n.kind) {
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
            _ => match self.ix.producers(t).first().map(|n| &self.ix.node(n).kind) {
                Some(NodeKind::Call { op, .. }) => format!("{op}(…)"),
                Some(NodeKind::Of { type_name, .. }) => format!(".of({})", short_type(type_name)),
                _ => t.to_string(),
            },
        }
    }

    /// The box holding a Value: an N→1 or value call's own box, or the table of the
    /// generator call whose `.result` it is.
    fn value_source(&self, node: &str) -> Option<String> {
        self.value_box
            .get(node)
            .cloned()
            .or_else(|| self.table_box_of(node))
    }

    /// The box of the table node `id` writes.
    fn table_box_of(&self, id: &str) -> Option<String> {
        self.table_box.get(self.ix.table_of(id)?).cloned()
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
            ArgValue::Const { text, .. } => format!("{}={text}", a.param),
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

    fn tables(&mut self) {
        for t in &self.spec.tables {
            let node_source = matches!(t.source, TableSource::Node { .. });
            let producer_id = self.ix.producers(&t.name).first().filter(|_| node_source);
            let producer = producer_id.map(|n| &self.ix.node(n).kind);
            let computed: Vec<String> = t.columns.iter().map(|c| c.name.clone()).collect();
            let yields = !t.source.nodes().is_empty() && producer.is_none();
            let rows = Sample::Rows {
                table: t.name.clone(),
                yields,
                computed: computed.clone(),
            };
            let mut marks: Vec<String> = vec![];
            if let TableSource::Writers { writers } = &t.source
                && writers.len() > 1
            {
                let names: Vec<&str> = writers.iter().map(|w| w.name.as_str()).collect();
                marks.push(format!("writers {}", names.join(", ")));
            }
            let mut view_sql: Option<String> = None;
            let box_doc = t.doc.clone().filter(|s| !s.trim().is_empty());
            let (title, sample) = match (&t.source, producer) {
                (TableSource::Editable, _) => (format!("editable table `{}`", t.name), rows),
                (TableSource::Existing, _) => (format!("table `{}`", t.name), rows),
                (_, Some(NodeKind::View { store, sql, .. })) => {
                    let set_based =
                        producer_id.is_some_and(|id| self.ix.view(id).set_based.is_some());
                    marks.push(if set_based { "set-based" } else { "row-local" }.to_string());
                    if !store {
                        marks.push("not stored".into());
                    }
                    view_sql = Some(sql.clone());
                    let sample = if *store {
                        rows
                    } else {
                        Sample::Columns {
                            table: t.name.clone(),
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
                            computed,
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
            let key = self.add(key, BoxKind::Table, title, sample);
            for m in marks {
                self.mark(&key, m);
            }
            let bx = &mut self.boxes[self.by_key[&key]];
            bx.columns = vec!["_id".into()];
            bx.doc = box_doc;
            bx.sql = view_sql;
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
                let key = self.add(key, BoxKind::Op, title, Sample::None);
                self.boxes[self.by_key[&key]].doc = self
                    .ix
                    .op(op)
                    .ok()
                    .and_then(|o| o.doc.clone())
                    .filter(|s| !s.trim().is_empty());
                self.counters.insert(key.clone(), op.clone());
                self.value_box.insert(n.id.clone(), key);
            }
        }
    }

    fn input_box(&mut self, table: &str) -> String {
        if let Some(k) = self.table_box.get(table) {
            return k.clone();
        }
        let title = external_title(table);
        let key = self.add(table.to_string(), BoxKind::Table, title, Sample::None);
        self.table_box.insert(table.to_string(), key.clone());
        key
    }

    /// What a call writes, `None` for a column whose recipe is not current.
    fn output(&self, n: &NodeSpec, shape: Shape) -> Option<Output> {
        match shape {
            Shape::Row | Shape::RowStream => {
                let (t, c) = self.ix.column_of(&n.id)?;
                if !c.starts_with('~')
                    && self
                        .current
                        .is_some_and(|r| !r.contains(&format!("{t}.{c}")))
                {
                    return None;
                }
                let column = self.column(c);
                let sample = match self.ix.op_of(&n.id).is_some_and(|o| o.options.store) {
                    true => Sample::Column {
                        table: t.into(),
                        column: c.into(),
                    },
                    false => Sample::None,
                };
                let table = &self.table_box[t];
                let written = format!("→ {}.{column}", name_in(table));
                Some(Output {
                    written,
                    key: format!("op:{table}.{column}"),
                    sample,
                    yields: None,
                })
            }
            Shape::Reduce | Shape::Value => {
                let key = self.value_box[&n.id].clone();
                Some(Output {
                    written: "→ value".into(),
                    key,
                    sample: Sample::None,
                    yields: None,
                })
            }
            _ => {
                let table = self.table_box_of(&n.id)?;
                let written = format!("→ {}", name_in(&table));
                Some(Output {
                    written,
                    key: format!("op:{table}"),
                    sample: Sample::None,
                    yields: Some(table),
                })
            }
        }
    }

    /// One box per call, before any edge: an edge may come from a call defined later.
    fn op_boxes(&mut self) {
        for n in &self.spec.nodes {
            let NodeKind::Call { op, shape, .. } = &n.kind else {
                continue;
            };
            let Some(Output {
                written,
                key,
                sample,
                ..
            }) = self.output(n, *shape)
            else {
                continue;
            };
            let key = self.add(key, BoxKind::Op, format!("op `{op}`"), sample);
            self.boxes[self.by_key[&key]].doc = self
                .ix
                .op(op)
                .ok()
                .and_then(|o| o.doc.clone())
                .filter(|s| !s.trim().is_empty());
            let shape_line = shape_label(*shape, self.result_read.contains(&n.id));
            for l in [
                self.call_text(n),
                format!("{shape_line} · {}", self.placement(op)),
                written,
            ] {
                self.note(&key, l);
            }
            self.mark_op(&key, op);
            self.counters.insert(key.clone(), op.clone());
            self.op_box.insert(n.id.clone(), key);
        }
    }

    fn call_text(&self, n: &NodeSpec) -> String {
        let NodeKind::Call { op, args, .. } = &n.kind else {
            return String::new();
        };
        format!(
            "{op}({})",
            args.iter()
                .map(|a| self.arg(a))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// The op box computing a column, if it has one.
    fn column_op(&self, table: &str, column: &str) -> Option<String> {
        let node = match column.strip_prefix('~') {
            Some(id) => Some(id.to_string()),
            None => self.ix.column_node(table, column).map(|n| n.id.clone()),
        };
        node.and_then(|id| self.op_box.get(&id).cloned())
    }

    /// The box of the table an unnamed column is written into (`p.table(name, column)`).
    fn column_writer(&self, table: &str, column: &str) -> Option<String> {
        if !column.starts_with('~') {
            return None;
        }
        let writes =
            |a: &fg_protocol::SourceArm| a.table == table && a.column.as_deref() == Some(column);
        self.spec.nodes.iter().find_map(|n| match &n.kind {
            NodeKind::View { sources, .. } if sources.iter().any(writes) => {
                self.table_box_of(&n.id)
            }
            _ => None,
        })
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
        let Some(Output {
            key: me, yields, ..
        }) = self.output(n, *shape)
        else {
            return;
        };
        let call = self.call_text(n);
        let placement = self.placement(op);
        let target = match shape {
            Shape::Row | Shape::RowStream => {
                let (t, c) = self.ix.column_of(&n.id).expect("an op box has a column");
                self.column_writer(t, c)
                    .unwrap_or_else(|| self.table_box[t].clone())
            }
            Shape::Reduce | Shape::Value => me.clone(),
            _ => yields.clone().expect("a yielding call has a table"),
        };
        let label = vec![
            shape_label(*shape, self.result_read.contains(&n.id)),
            call.clone(),
            placement.clone(),
        ];
        let mut sources: Vec<String> = row_table.iter().map(|t| self.input_box(t)).collect();
        // Tables read, with the op boxes of the computed columns read from them: a table's
        // arrow is drawn only when none of its computed columns is read, as for a view.
        let mut reads: Vec<(String, Option<String>)> = vec![];
        for a in args {
            let (table, column) = match &a.value {
                ArgValue::Stream { table, column, .. } => (table, column.as_deref()),
                ArgValue::Rows { table } => (table, None),
                ArgValue::Column { table, column, .. } => (table, Some(column.as_str())),
                _ => continue,
            };
            let from = self.input_box(table);
            sources.push(from.clone());
            reads.push((from, column.and_then(|c| self.column_op(table, c))));
        }
        let mut uniq = BTreeSet::new();
        if sources.is_empty() {
            self.flow(None, &target, Some(op), label.clone());
        }
        for s in sources {
            if uniq.insert(s.clone()) {
                self.flow(Some(&s), &target, Some(op), label.clone());
            }
        }
        if reads.is_empty()
            && let Some(t) = row_table
        {
            reads.push((self.input_box(t), None));
        }
        for (table, op) in &reads {
            match op {
                Some(op) => self.link(op, &me, vec![]),
                None if !reads.iter().any(|(t, o)| t == table && o.is_some()) => {
                    self.link(table, &me, vec![])
                }
                None => {}
            }
        }
        if let Some(t) = &yields {
            self.link(&me, t, vec![]);
        }
        let values = args.iter().filter_map(|a| match &a.value {
            ArgValue::Value { node } => Some((format!("{}=", a.param), node.clone())),
            _ => None,
        });
        let inits = self.ix.op(op).into_iter().flat_map(|o| &o.init_values);
        let values: Vec<_> = values
            .chain(inits.map(|iv| (format!("init {}=", iv.param), iv.node.clone())))
            .collect();
        for (param, node) in values {
            let line = format!("value in ({param})");
            if let Some(from) = self.value_source(&node) {
                self.flow(
                    Some(&from),
                    &target,
                    Some(op),
                    vec![line.clone(), call.clone(), placement.clone()],
                );
            }
            if let Some(from) = self.op_box.get(&node).cloned() {
                self.link(&from, &me, vec![line]);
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
        self.counters.insert(target.clone(), name.clone());
        let words = self.ix.view(&n.id).reads.clone();
        for t in inputs {
            let from = self.input_box(t);
            self.flow(Some(&from), &target, Some(&name), vec!["SQL".into()]);
            let columns = self
                .ix
                .table(t)
                .map(|spec| spec.columns.as_slice())
                .unwrap_or_default();
            let read = columns
                .iter()
                .filter(|c| words.contains("*") || words.contains(&c.name));
            let computed: Vec<String> = read
                .filter_map(|c| self.op_box.get(&c.node).cloned())
                .collect();
            if computed.is_empty() {
                self.link(&from, &target, vec![]);
            }
            for op in computed {
                self.link(&op, &target, vec![]);
            }
        }
    }

    fn of(&mut self, n: &NodeSpec) {
        let NodeKind::Of {
            table, type_name, ..
        } = &n.kind
        else {
            return;
        };
        let Some(target) = self.table_box_of(&n.id) else {
            return;
        };
        let from = self.input_box(table);
        let label = vec![format!(".of({})", short_type(type_name))];
        self.flow(Some(&from), &target, None, label.clone());
        self.link(&from, &target, label);
    }

    fn graph(&mut self, n: &NodeSpec) {
        let NodeKind::Graph { name, inner, .. } = &n.kind else {
            return;
        };
        // A graph defined in a function is named `f.<locals>.g`: the box shows `g`.
        let short = name.rsplit('.').next().unwrap_or(name);
        for t in inner
            .iter()
            .filter_map(|i| self.box_of(i))
            .collect::<Vec<_>>()
        {
            self.graphs
                .entry(t)
                .or_default()
                .push((inner.len(), short.to_string()));
        }
    }

    /// The op box of node `id`, else the box of the table it writes.
    fn box_of(&self, id: &str) -> Option<String> {
        self.op_box
            .get(id)
            .cloned()
            .or_else(|| self.table_box_of(id))
    }
}

/// What a call writes: its op box's `→` line, the box's key and sample, and the yields
/// table's box of a call that yields rows.
struct Output {
    written: String,
    key: String,
    sample: Sample,
    yields: Option<String>,
}

/// The name a box key stands for: a table's name, or `x` of an unnamed box `kind `x`#n`.
fn name_in(key: &str) -> &str {
    key.split('`').nth(1).unwrap_or(key)
}

/// The diagram of one job's definitions. `views`: the facts per view node, of which the
/// diagram reads `set_based` (a "set-based" or "row-local" marker) and `reads` (the computed
/// columns a view reads, every one for `*`); `current` (`table.column`), if given, keeps
/// only the named columns whose recipes are current. Box statuses are left None: the
/// coordinator fills them (spec 4.7).
pub fn describe(
    spec: &GraphSpec,
    views: &BTreeMap<String, ViewFacts>,
    current: Option<&BTreeSet<String>>,
) -> Result<Described> {
    let args = spec.nodes.iter().flat_map(|n| match &n.kind {
        NodeKind::Call { args, .. } => args.as_slice(),
        _ => &[],
    });
    let values = args.filter_map(|a| match &a.value {
        ArgValue::Value { node } => Some(node.clone()),
        _ => None,
    });
    let inits = spec
        .ops
        .iter()
        .flat_map(|o| o.init_values.iter().map(|v| v.node.clone()));
    let mut b = Builder {
        ix: GraphIndex::new(spec)?.with_views(views.clone()),
        spec,
        current,
        result_read: values.chain(inits).collect(),
        markers: BTreeMap::new(),
        graphs: BTreeMap::new(),
        boxes: vec![],
        by_key: BTreeMap::new(),
        edges: vec![],
        flows: vec![],
        samples: BTreeMap::new(),
        table_box: BTreeMap::new(),
        value_box: BTreeMap::new(),
        op_box: BTreeMap::new(),
        counters: BTreeMap::new(),
        seen: BTreeMap::new(),
    };
    b.tables();
    b.op_boxes();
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
    let unfed = b
        .boxes
        .iter()
        .filter(|bx| bx.kind == BoxKind::Table || b.value_box.values().any(|k| *k == bx.key));
    let unfed: Vec<String> = unfed
        .filter(|bx| !b.flows.iter().any(|f| f.downstream == bx.key))
        .map(|bx| bx.key.clone())
        .collect();
    for key in unfed {
        b.flow(None, &key, None, vec![]);
    }
    // The inputs from other boxes first.
    b.flows
        .sort_by_key(|f| f.upstream.is_none() || f.upstream.as_ref() == Some(&f.downstream));
    let graphs = spec.nodes.iter().filter_map(|n| match &n.kind {
        NodeKind::Graph { name, inner, .. } => Some((n, name, inner)),
        _ => None,
    });
    let groups = graphs.clone().map(|(n, name, inner)| {
        let holders = graphs.clone().filter(|(_, _, outer)| outer.contains(&n.id));
        let parent = holders
            .map(|(c, _, outer)| (outer.len(), c.id.clone()))
            .min()
            .map(|(_, id)| id);
        let members: BTreeSet<String> = inner.iter().filter_map(|id| b.box_of(id)).collect();
        GraphGroup {
            id: n.id.clone(),
            name: name.clone(),
            parent,
            members: members.into_iter().collect(),
        }
    });
    let groups = groups.collect();
    let diagram = Diagram {
        boxes: b.boxes,
        edges: b.edges,
    };
    Ok(Described {
        diagram,
        samples: b.samples,
        flows: b.flows,
        counters: b.counters,
        groups,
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
        for mut b in d.diagram.boxes {
            match out.diagram.boxes.iter_mut().find(|o| o.key == b.key) {
                Some(o) => {
                    if b.doc.is_none() {
                        b.doc = o.doc.take();
                    }
                    if b.sql.is_none() && b.title.starts_with("view `") {
                        b.sql = o.sql.take();
                    }
                    *o = b;
                }
                None => out.diagram.boxes.push(b),
            }
        }
        for e in d.diagram.edges {
            if !out.diagram.edges.contains(&e) {
                out.diagram.edges.push(e);
            }
        }
        out.samples.extend(d.samples);
        out.counters.extend(d.counters);
        for mut group in d.groups {
            group
                .members
                .retain(|key| out.diagram.boxes.iter().any(|b| &b.key == key));
            out.groups.push(group);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// View facts as the coordinator gives them: the words of each view's SQL.
    fn facts(spec: &GraphSpec, set_based: bool, lower: bool) -> BTreeMap<String, ViewFacts> {
        spec.nodes
            .iter()
            .filter_map(|n| match &n.kind {
                NodeKind::View { sql, .. } => Some((
                    n.id.clone(),
                    ViewFacts {
                        set_based: set_based.then(|| "GROUP BY".to_string()),
                        reads: sql
                            .split(|c: char| !c.is_alphanumeric() && c != '_')
                            .map(|w| {
                                if lower {
                                    w.to_lowercase()
                                } else {
                                    w.to_string()
                                }
                            })
                            .collect(),
                        ..ViewFacts::default()
                    },
                )),
                _ => None,
            })
            .collect()
    }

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
            counters: BTreeMap::new(),
            groups: vec![],
        }
    }

    #[test]
    fn flows_are_inputs_of_tables_and_the_edges_go_through_op_boxes() {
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
        let d = describe(&spec, &facts(&spec, false, false), None).unwrap();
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
        let drawn: Vec<(&str, &str)> = d
            .diagram
            .edges
            .iter()
            .map(|e| (e.from.as_str(), e.to.as_str()))
            .collect();
        assert_eq!(
            drawn,
            [
                ("docs", "op:docs.words"),
                ("docs", "op:parts"),
                ("op:parts", "parts"),
                ("parts", "long"),
            ],
            "each call is a box between what it reads and what it writes"
        );
        let words = &d
            .diagram
            .boxes
            .iter()
            .find(|b| b.key == "op:docs.words")
            .unwrap();
        assert_eq!(
            (words.kind, words.title.as_str(), words.notes.as_slice()),
            (
                BoxKind::Op,
                "op `words`",
                &[
                    "words(text)".to_string(),
                    "1→1 (return) · on default".into(),
                    "→ docs.words".into()
                ][..]
            )
        );
    }

    /// The graph of the TTS benchmark (its own repository; `tts_benchmark/run.py`,
    /// `_reference_graph` and `_sample_graph`): the same five scorer ops run on `references`
    /// and on `samples`.
    fn benchmark() -> GraphSpec {
        use serde_json::{Value, json};
        const SCORERS: [&str; 5] = ["acoustic", "asr", "voice", "utmos", "pesq"];
        let mut ops: Vec<Value> = vec![];
        let mut nodes: Vec<Value> = vec![];
        let mut tables: Vec<Value> = vec![];
        let mut op = |name: &str| {
            if !ops.iter().any(|o| o["name"] == name) {
                ops.push(json!({"name": name, "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                    "is_class": false, "is_async": false, "is_generator": false, "params": [],
                    "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}));
            }
        };
        // `table.column = op(columns of table)`.
        let mut columns: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        let mut call = |nodes: &mut Vec<Value>,
                        table: &str,
                        column: &str,
                        name: &str,
                        args: &[&str]| {
            op(name);
            let id = format!("{table}.{column}");
            nodes.push(json!({"id": id, "kind": "call", "op": name, "shape": "row", "key_base": "1".repeat(64), "row_table": table,
                "args": args.iter().map(|a| json!({"param": a, "arg": "column", "table": table, "column": a, "fields": []})).collect::<Vec<_>>()}));
            columns
                .entry(table.into())
                .or_default()
                .push(json!({"name": column, "node": id, "stored": true}));
        };
        let view = |nodes: &mut Vec<Value>, name: &str, sql: &str, inputs: &[&str]| {
            nodes.push(json!({"id": name, "kind": "view", "sql": sql, "params": {}, "store": true, "inputs": inputs}));
        };
        for (table, generate, args, features) in [
            (
                "references",
                "reference_audio",
                &["audio", "sha256"][..],
                "reference_features",
            ),
            ("samples", "synthesize", &["task"][..], "generated_features"),
        ] {
            call(&mut nodes, table, "generated", generate, args);
            for g in SCORERS {
                call(
                    &mut nodes,
                    table,
                    g,
                    &format!("score_{g}_3f9a2c71d0"),
                    &["task", "generated"],
                );
            }
            call(
                &mut nodes,
                table,
                "features",
                features,
                &["task", "generated", "acoustic", "asr"],
            );
        }
        view(
            &mut nodes,
            "voice_calibration",
            "SELECT speaker AS _id,speaker AS voice,array_agg(acoustic ORDER BY id) AS acoustic,array_agg(asr ORDER BY id) AS asr,array_agg(voice ORDER BY id) AS identity,array_agg(utmos ORDER BY id) AS utmos,array_agg(generated ORDER BY id) AS generated,array_agg(features ORDER BY id) AS features FROM references GROUP BY speaker",
            &["references"],
        );
        call(
            &mut nodes,
            "voice_calibration",
            "thresholds",
            "calibrate_reference",
            &[
                "voice",
                "acoustic",
                "asr",
                "identity",
                "utmos",
                "generated",
                "features",
            ],
        );
        view(
            &mut nodes,
            "repeats",
            "SELECT concat(speaker, ':', case_id) AS _id, speaker, case_id, array_agg(voice.embedding ORDER BY _id) AS embeddings FROM samples GROUP BY speaker,case_id",
            &["samples"],
        );
        call(
            &mut nodes,
            "repeats",
            "similarity",
            "repeat_identity",
            &["embeddings"],
        );
        view(
            &mut nodes,
            "decisions",
            "SELECT s._id,s.task,s.generated,s.features,s.acoustic,s.asr,s.voice,s.utmos,c.thresholds AS calibration,r.similarity AS repeat_similarity FROM samples s JOIN voice_calibration c ON s.speaker=c.voice JOIN repeats r ON s.speaker=r.speaker AND s.case_id=r.case_id",
            &["samples", "voice_calibration", "repeats"],
        );
        call(
            &mut nodes,
            "decisions",
            "criteria",
            "criteria",
            &[
                "task",
                "generated",
                "features",
                "acoustic",
                "asr",
                "voice",
                "utmos",
                "calibration",
                "repeat_similarity",
            ],
        );
        view(
            &mut nodes,
            "voice_results",
            "SELECT s.speaker AS _id,s.speaker AS speaker,array_agg(s.language ORDER BY s._id) AS languages,array_agg(d.criteria ORDER BY s._id) AS criteria,array_agg(s.asr.wer ORDER BY s._id) AS wer,array_agg(s.asr.cer ORDER BY s._id) AS cer,array_agg(s.utmos.utmosv2 ORDER BY s._id) AS utmos,array_agg(s.voice.voice_similarity ORDER BY s._id) AS similarity,array_agg(s.acoustic.phonemes_per_second ORDER BY s._id) AS rate FROM samples s JOIN decisions d ON s._id=d._id GROUP BY s.speaker",
            &["samples", "decisions"],
        );
        call(
            &mut nodes,
            "voice_results",
            "summary",
            "aggregate_voice",
            &[
                "speaker",
                "languages",
                "criteria",
                "wer",
                "cer",
                "utmos",
                "similarity",
                "rate",
            ],
        );
        for t in ["references", "samples"] {
            tables.push(
                json!({"name": t, "source": "editable", "named": true, "columns": columns[t]}),
            );
        }
        for t in ["voice_calibration", "repeats", "decisions", "voice_results"] {
            tables.push(json!({"name": t, "source": "node", "node": t, "named": true, "columns": columns[t]}));
        }
        serde_json::from_value(json!({"ops": ops, "nodes": nodes, "tables": tables})).unwrap()
    }

    #[test]
    fn the_benchmark_shows_each_op_and_its_real_inputs() {
        let spec = benchmark();
        let d = describe(&spec, &facts(&spec, true, true), None).unwrap();
        let into = |to: &str| -> BTreeSet<&str> {
            d.diagram
                .edges
                .iter()
                .filter(|e| e.to == to)
                .map(|e| e.from.as_str())
                .collect()
        };
        assert_eq!(
            into("op:samples.features"),
            [
                "op:samples.generated",
                "op:samples.acoustic",
                "op:samples.asr"
            ]
            .into(),
            "a computed column read comes from its op's box"
        );
        assert_eq!(
            into("op:samples.generated"),
            ["samples"].into(),
            "a call reading only its table's own columns comes from the table"
        );
        assert_eq!(
            into("repeats"),
            ["op:samples.voice"].into(),
            "a view reads the columns it names"
        );
        assert_eq!(
            into("decisions"),
            [
                "op:samples.generated",
                "op:samples.features",
                "op:samples.acoustic",
                "op:samples.asr",
                "op:samples.voice",
                "op:samples.utmos",
                "op:voice_calibration.thresholds",
                "op:repeats.similarity",
            ]
            .into()
        );
        assert_eq!(
            into("op:references.asr"),
            ["op:references.generated"].into(),
            "one op called on two tables is two boxes"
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

    #[test]
    fn box_doc_and_view_sql_are_populated_and_preserved_across_merge() {
        use serde_json::json;
        let spec: GraphSpec = serde_json::from_value(json!({
            "ops": [{
                "name": "score",
                "op_key": "0".repeat(64),
                "code_hash": "",
                "packages": {},
                "reaches": [],
                "init": "",
                "doc": "Score each sample.",
                "is_class": false,
                "is_async": false,
                "is_generator": false,
                "params": [],
                "options": {
                    "batch": null,
                    "by": null,
                    "key": "id",
                    "store": true,
                    "concurrency": 1,
                    "retries": 3,
                    "timeout": null,
                    "resume": null
                }
            }],
            "nodes": [
                {
                    "id": "samples.score",
                    "kind": "call",
                    "op": "score",
                    "shape": "row",
                    "key_base": "1".repeat(64),
                    "row_table": "samples",
                    "args": [{"param": "text", "arg": "column", "table": "samples", "column": "text", "fields": []}]
                },
                {
                    "id": "top_samples",
                    "kind": "view",
                    "sql": "SELECT _id, score FROM samples WHERE score > 0.5",
                    "params": {},
                    "store": true,
                    "inputs": ["samples"]
                }
            ],
            "tables": [
                {
                    "name": "samples",
                    "doc": "Raw input samples.",
                    "source": "editable",
                    "named": true,
                    "columns": [{"name": "score", "node": "samples.score", "stored": true}]
                },
                {
                    "name": "top_samples",
                    "doc": "High-scoring samples.",
                    "source": "node",
                    "node": "top_samples",
                    "named": true,
                    "columns": []
                }
            ]
        }))
        .unwrap();
        let d = describe(&spec, &facts(&spec, true, true), None).unwrap();
        let by_key = |k: &str| d.diagram.boxes.iter().find(|b| b.key == k).unwrap();
        assert_eq!(by_key("samples").doc.as_deref(), Some("Raw input samples."));
        assert_eq!(by_key("samples").sql.as_deref(), None);
        assert_eq!(by_key("op:samples.score").doc.as_deref(), Some("Score each sample."));
        assert_eq!(by_key("top_samples").doc.as_deref(), Some("High-scoring samples."));
        assert_eq!(
            by_key("top_samples").sql.as_deref(),
            Some("SELECT _id, score FROM samples WHERE score > 0.5")
        );

        let newer = described(&[("top_samples", "view `top_samples`")], &[]);
        let merged = merge(vec![d, newer]).diagram;
        let top = merged.boxes.iter().find(|b| b.key == "top_samples").unwrap();
        assert_eq!(top.doc.as_deref(), Some("High-scoring samples."));
        assert_eq!(
            top.sql.as_deref(),
            Some("SELECT _id, score FROM samples WHERE score > 0.5")
        );
    }
}
