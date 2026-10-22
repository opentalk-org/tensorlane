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
    /// Columns and the first rows of a stored table.
    Rows(String),
    /// Columns only: a `store=False` view keeps no rows.
    Columns(String),
    None,
}

/// A diagram with, per box, what to read from storage.
#[derive(Clone, Debug, Default)]
pub struct Described {
    pub diagram: Diagram,
    pub samples: BTreeMap<String, Sample>,
}

fn shape_label(shape: Shape) -> &'static str {
    match shape {
        Shape::Row => "1→1 (return)",
        Shape::Expand => "1→N (yield)",
        Shape::Source => "source (yield)",
        Shape::Stream => "N→M (Iterable in, yield)",
        Shape::Reduce => "N→1 (Iterable in, return)",
        Shape::RowStream => "1→1, stream read in full",
        Shape::ExpandStream => "1→N, stream read in full",
        Shape::Value => "value call (return)",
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
    boxes: Vec<NodeBox>,
    by_key: BTreeMap<String, usize>,
    edges: Vec<Edge>,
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

    fn edge(&mut self, from: &str, to: &str, label: Vec<String>) {
        if from != to
            && !self
                .edges
                .iter()
                .any(|e| e.from == from && e.to == to && e.label == label)
        {
            self.edges.push(Edge {
                from: from.into(),
                to: to.into(),
                label,
            });
        }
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
            ArgValue::Const { repr, .. } if repr.chars().count() > 12 => {
                let repr: String = repr.chars().take(11).collect();
                format!("{}={repr}…", a.param)
            }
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

    /// Where an op runs and what changes how: worker, count, `by=`, `store=False`.
    fn placement(&self, op: &str) -> String {
        let mut parts = vec![];
        let worker = self
            .spec
            .workers
            .iter()
            .find(|w| w.ops.iter().any(|o| o == op));
        match worker {
            Some(w) if w.count > 1 => parts.push(format!("on {} ×{}", w.name, w.count)),
            Some(w) => parts.push(format!("on {}", w.name)),
            None => parts.push("on default".into()),
        }
        if let Ok(spec) = self.ix.op(op) {
            if let Some(by) = &spec.options.by {
                parts.push(format!("by={by}"));
            }
            if !spec.options.store {
                parts.push("store=False".into());
            }
        }
        parts.join(" · ")
    }

    /// `done N cached M` of a job's op or view, if any.
    fn counted(&self, name: &str) -> Option<String> {
        self.counts
            .get(name)
            .map(|(done, cached)| format!("done {done} cached {cached}"))
    }

    fn tables(&mut self) {
        for t in &self.spec.tables {
            let producer = self.ix.producer(&t.name).map(|n| &n.kind);
            let (title, sample) = match (&t.source, producer) {
                (TableSource::Editable, _) => (
                    format!("editable table `{}`", t.name),
                    Sample::Rows(t.name.clone()),
                ),
                (TableSource::Existing, _) => (
                    format!("table `{}` (existing)", t.name),
                    Sample::Rows(t.name.clone()),
                ),
                (_, Some(NodeKind::View { store, .. })) => {
                    let title = format!("view `{}`", t.name);
                    if *store {
                        (title, Sample::Rows(t.name.clone()))
                    } else {
                        (
                            format!("{title} (store=False)"),
                            Sample::Columns(t.name.clone()),
                        )
                    }
                }
                (_, Some(NodeKind::Call { op, shape, .. })) => {
                    let stored = self.ix.op(op).is_ok_and(|o| o.options.store);
                    let title = match (t.named, shape) {
                        (true, _) => format!("table `{}`", t.name),
                        (false, Shape::Stream) => format!("streaming call `{op}`"),
                        (false, Shape::Source) => format!("source `{op}`"),
                        (false, _) => format!("output of `{op}`"),
                    };
                    if stored {
                        (title, Sample::Rows(t.name.clone()))
                    } else {
                        (format!("{title} (store=False)"), Sample::None)
                    }
                }
                (_, Some(NodeKind::Of { type_name, .. })) => {
                    let title = match t.named {
                        true => format!("table `{}`", t.name),
                        false => format!("`.of({})`", short_type(type_name)),
                    };
                    (title, Sample::Rows(t.name.clone()))
                }
                _ => (format!("table `{}`", t.name), Sample::Rows(t.name.clone())),
            };
            let key = match t.named {
                true => t.name.clone(),
                false => self.anonymous(title.clone()),
            };
            let key = self.add(key, title, sample);
            let columns: Vec<String> = std::iter::once("_id".to_string())
                .chain(
                    t.columns
                        .iter()
                        .filter(|c| c.stored)
                        .filter(|c| {
                            self.current
                                .is_none_or(|r| r.contains(&format!("{}.{}", t.name, c.name)))
                        })
                        .map(|c| c.name.clone()),
                )
                .collect();
            self.boxes[self.by_key[&key]].columns = columns;
            self.table_box.insert(t.name.clone(), key);
        }
        for n in &self.spec.nodes {
            if let NodeKind::Call {
                op,
                shape: shape @ (Shape::Reduce | Shape::Value),
                ..
            } = &n.kind
            {
                let title = match shape {
                    Shape::Reduce => format!("value `{op}`"),
                    _ => format!("value call `{op}`"),
                };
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
        let title = match table.starts_with("fg.") {
            true => format!("system table `{table}`"),
            false => format!("external `{table}`"),
        };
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
        let mut label = vec![
            shape_label(*shape).to_string(),
            call.clone(),
            placement.clone(),
        ];
        label.extend(counted.clone());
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
        for s in sources {
            if s != target && uniq.insert(s.clone()) {
                self.edge(&s, &target, label.clone());
                drawn = true;
            }
        }
        match column {
            Some(c) => {
                self.note(&target, format!("{c} = {call}"));
                if !drawn {
                    self.note(&target, format!("  {} · {placement}", shape_label(*shape)));
                    if let Some(c) = counted {
                        self.note(&target, format!("  {c}"));
                    }
                }
            }
            None if !drawn => {
                self.note(&target, call.clone());
                self.note(&target, format!("{} · {placement}", shape_label(*shape)));
                if let Some(c) = counted {
                    self.note(&target, c);
                }
            }
            None => {}
        }
        for a in args {
            if let ArgValue::Value { node } = &a.value
                && let Some(from) = self.value_source(node)
            {
                self.edge(
                    &from,
                    &target,
                    vec![format!("{}= (value)", a.param), call.clone()],
                );
            }
        }
        if let Ok(o) = self.ix.op(op) {
            for iv in &o.init_values {
                if let Some(from) = self.value_source(&iv.node) {
                    self.edge(
                        &from,
                        &target,
                        vec![format!("init {}=", iv.param), call.clone()],
                    );
                }
            }
        }
    }

    fn view(&mut self, n: &NodeSpec, set_based: &dyn Fn(&str, &BTreeSet<String>) -> bool) {
        let NodeKind::View { sql, inputs, .. } = &n.kind else {
            return;
        };
        let Some(target) = self
            .ix
            .table_of(&n.id)
            .and_then(|t| self.table_box.get(t).cloned())
        else {
            return;
        };
        let live: BTreeSet<String> = inputs
            .iter()
            .filter(|t| self.ix.producer(t).is_some())
            .cloned()
            .collect();
        let kind = match set_based(sql, &live) {
            true => "SQL, set-based (waits)",
            false => "SQL, row-local (streams)",
        };
        let name = self.ix.table_of(&n.id).unwrap_or_default().to_string();
        self.note(&target, kind.to_string());
        if let Some(c) = self.counted(&name) {
            self.note(&target, c);
        }
        for t in inputs {
            let from = self.input_box(t);
            self.edge(&from, &target, vec!["SQL".into()]);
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
            &from,
            &target,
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
            let note = format!("in @graph `{name}`");
            if let Some(t) = target
                && !self.boxes[self.by_key[&t]].notes.contains(&note)
            {
                self.note(&t, note);
            }
        }
    }
}

/// The diagram of one job's definitions. `set_based(sql, live inputs)` says whether a view
/// waits for complete inputs; `counts` adds per-op progress; `current` (`table.column`),
/// if given, keeps only the named columns whose recipes are current.
pub fn describe(
    spec: &GraphSpec,
    set_based: &dyn Fn(&str, &BTreeSet<String>) -> bool,
    counts: &Counts,
    current: Option<&BTreeSet<String>>,
) -> Result<Described> {
    let mut b = Builder {
        ix: GraphIndex::new(spec)?,
        spec,
        counts,
        current,
        boxes: vec![],
        by_key: BTreeMap::new(),
        edges: vec![],
        samples: BTreeMap::new(),
        table_box: BTreeMap::new(),
        value_box: BTreeMap::new(),
        seen: BTreeMap::new(),
    };
    b.tables();
    for n in &spec.nodes {
        match &n.kind {
            NodeKind::Call { .. } => b.call(n),
            NodeKind::View { .. } => b.view(n, set_based),
            NodeKind::Of { .. } => b.of(n),
            NodeKind::Graph { .. } => {}
        }
    }
    for n in &spec.nodes {
        b.graph(n);
    }
    Ok(Described {
        diagram: Diagram {
            boxes: b.boxes,
            edges: b.edges,
        },
        samples: b.samples,
    })
}

/// Definitions of several jobs, in submit order: a later job's box replaces an earlier
/// one with the same key, together with the edges into it.
pub fn merge(jobs: Vec<Described>) -> Described {
    let mut out = Described::default();
    for d in jobs {
        let keys: BTreeSet<&str> = d.diagram.boxes.iter().map(|b| b.key.as_str()).collect();
        out.diagram.edges.retain(|e| !keys.contains(e.to.as_str()));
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
        }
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
