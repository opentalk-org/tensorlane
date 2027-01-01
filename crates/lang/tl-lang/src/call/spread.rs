//! A row-local call over a spread runs once per writer, and its result is
//! the spread of those results. Each per-writer node has the lineage the
//! same call has on that writer alone, so adding, removing or reordering a
//! writer, or editing one writer's rows, leaves the other writers' work valid.
use crate::{
    Compiler, ComputeShape, InputRef, Map, NodeId, OpKind, OpNode, PortRef, Set, lineage, new_node, split,
};
use tl_graph::{Field, InputOrder, InvocationScope, SpreadSource, TypeSpec};

/// The slot of writer `i` that supplies `input` in the union `spread`.
fn writer<'a>(spread: &'a OpNode, i: usize, input: &InputRef) -> Option<&'a InputRef> {
    if input.port.is_some() {
        return None;
    }
    spread.inputs.get(&match input.column {
        Some(j) => format!("{i}.{j}"),
        None => i.to_string(),
    })
}

impl Compiler<'_> {
    fn spread_node(&self, input: &InputRef) -> Option<(&OpNode, usize)> {
        let node = self.graph.nodes.get(&input.node).filter(|n| matches!(n.kind, OpKind::Union))?;
        Some((node, node.inputs.values().filter(|r| r.column.is_none()).count()))
    }

    /// The tables of dependencies, and the operations whose results those keep.
    fn mounted(&self) -> (Set<&NodeId>, Set<&NodeId>) {
        let (mut tables, mut stored) = (Set::new(), Set::new());
        let names = self.map.tables.range("@".to_owned()..).take_while(|(name, _)| name.starts_with('@'));
        for (_, table) in names {
            // The call behind an `extend` column of a spread is a spread too.
            tables.insert(&table.row.node);
            tables.extend(table.columns.values().map(|column| &column.node));
            if !table.ephemeral {
                stored.insert(&table.row.node);
                let kept = table.columns.iter().filter(|(name, _)| !table.temp.contains(*name));
                stored.extend(kept.map(|(_, column)| &column.node));
            }
        }
        (tables, stored)
    }

    /// The row set a one-to-one, input-ordered result shares with its source.
    fn row_set(&self, input: &InputRef) -> (NodeId, Option<String>) {
        let mut at = input;
        while let Some(node) = self.graph.nodes.get(&at.node)
            && let Some(slot) = node.projection_slot()
            && let Some(parent) = node.inputs.get(slot)
        {
            at = parent;
        }
        (at.node.clone(), at.port.clone())
    }

    /// One node per writer when `node` observes only its own row: row scope,
    /// input order, one output port, no actor state, no secret and no emitted
    /// key, which names a row among all rows of the output. Every
    /// driving input must come from a spread with the same aligned writers.
    /// A writer that lacks a column or stores another type for it supplies
    /// the call through a view of its own rows, returned as well. Shared
    /// inputs stay as they are. A spread of a dependency is split only where
    /// that project keeps every writer: a `temp` one exists nowhere else.
    pub(super) fn per_writer(&self, node: &OpNode) -> Option<PerWriter> {
        let OpKind::Compute { shape: ComputeShape::Map1To1 | ComputeShape::Expand1ToN, call, .. } =
            &node.kind
        else {
            return None;
        };
        if call.scope != InvocationScope::Row
            || call.order != InputOrder::Input
            || !call.key.is_empty()
            || !node.actors.is_empty()
            || !node.secret_names().is_empty()
            || node.outputs.len() != 1
            || !node.outputs.contains_key("")
        {
            return None;
        }
        let (_, writers) = self.spread_node(node.inputs.get("row")?)?;
        let (tables, stored) = self.mounted();
        let mut calls = Vec::with_capacity(writers);
        let mut views = Vec::new();
        for i in 0..writers {
            let mut inputs = Map::new();
            let mut adapted = Map::new();
            for (slot, input) in &node.inputs {
                if slot.starts_with("side:") || node.side_slot(slot) {
                    inputs.insert(slot.clone(), input.clone());
                    continue;
                }
                let (spread, count) = self.spread_node(input)?;
                if count != writers {
                    return None;
                }
                let source = writer(spread, i, input);
                if tables.contains(&spread.id) && source.is_some_and(|source| !stored.contains(&source.node))
                {
                    return None;
                }
                if let Some(j) = input.column {
                    let wanted = &spread.outputs.get("")?.get(j)?.ty;
                    let stored = match source {
                        Some(source) => Some(self.column_type(source)?),
                        None => None,
                    };
                    if stored != Some(wanted) {
                        adapted.insert(slot, (source.zip(stored), wanted));
                        continue;
                    }
                }
                inputs.insert(slot.clone(), source?.clone());
            }
            let rows = self.row_set(inputs.get("row")?);
            let of_rows =
                |input: &InputRef| self.row_set(&InputRef { column: None, ..input.clone() }) == rows;
            let aligned = inputs
                .iter()
                .all(|(slot, input)| slot.starts_with("side:") || node.side_slot(slot) || of_rows(input))
                && adapted.values().all(|(stored, _)| stored.is_none_or(|(input, _)| of_rows(input)));
            if !aligned {
                return None;
            }
            for (slot, (stored, wanted)) in adapted {
                let view = self.view(inputs.get("row")?, stored, wanted)?;
                let row = InputRef { node: view.id.clone(), ..Default::default() };
                inputs.insert(slot.clone(), row.at(0));
                views.push((view, self.spread_node(&node.inputs[slot])?.0.id.clone()));
            }
            let id = lineage(&node.op_hash, &inputs);
            calls.push(OpNode { id, inputs, ..node.clone() });
        }
        Some(PerWriter { calls, views })
    }

    /// Record what the call at site `k` with this result was written as. The
    /// identity of a loop is known only after its body.
    pub(super) fn record_spread(
        &mut self,
        k: &str,
        result: &NodeId,
        inputs: Map<String, InputRef>,
        views: &[(OpNode, NodeId)],
    ) {
        let mut source = SpreadSource { owner: None, inputs, views: Vec::new() };
        for (view, _) in views {
            if !source.views.contains(&view.id) {
                source.views.push(view.id.clone());
            }
        }
        let scope = split(k).0;
        if self.expansions.enclosing_loop(scope).is_some() {
            let body = self.expansions.owner(scope).to_owned();
            self.loop_spreads.entry(body).or_default().push((result.clone(), source));
        } else {
            self.add_spread_source(result.clone(), source);
        }
    }

    /// Give the calls recorded in the body `scope` their loop.
    pub(crate) fn own_spreads(&mut self, scope: &str, root: &NodeId) {
        for (result, source) in self.loop_spreads.remove(scope).unwrap_or_default() {
            self.add_spread_source(result, SpreadSource { owner: Some(root.clone()), ..source });
        }
    }

    fn add_spread_source(&mut self, result: NodeId, source: SpreadSource) {
        let sources = self.map.spread_sources.entry(result).or_default();
        if !sources.contains(&source) {
            sources.push(source);
        }
    }

    fn column_type(&self, input: &InputRef) -> Option<&TypeSpec> {
        let producer = self.graph.nodes.get(&input.node)?;
        let fields = producer.outputs.get(input.port.as_deref().unwrap_or_default())?;
        fields.get(input.column?).map(|f| &f.ty)
    }

    /// A column with one value per row of `rows`: the stored one, converted
    /// to the type the spread gives it, or null where the writer has none.
    fn view(&self, rows: &InputRef, stored: Stored<'_>, wanted: &TypeSpec) -> Option<OpNode> {
        let ty = scalar(wanted)?;
        // Read the stored column with the rows of its own producer, which
        // are the same. A temporary producer then has a single reader here.
        let row =
            stored.map_or_else(|| rows.clone(), |(input, _)| InputRef { column: None, ..input.clone() });
        let mut source = PortRef { row, ..Default::default() };
        let value = match stored {
            Some((input, own)) => {
                source.columns.insert("c".into(), input.clone());
                source.schema.push(Field::new("c", own.clone()));
                if scalar(own) == Some(ty) { "c".into() } else { format!("CAST(c AS {ty})") }
            }
            None => format!("CAST(NULL AS {ty})"),
        };
        let tables = Map::from([("writer".to_owned(), source)]);
        let query = format!("SELECT {value} AS value FROM ${{writer}}");
        let lowered =
            crate::query::lower_with(&query, &tables, &Map::new(), self.sql, &mut Set::new(), false).ok()?;
        let mut node = lowered.0;
        node.outputs.insert(String::new(), vec![Field::new("value", wanted.clone())]);
        // Two spreads can give one stored column different nullability.
        node.op_hash = tl_core::digest("spread-view", [node.op_hash.as_str(), &format!("{wanted:?}")]);
        node.id = lineage(&node.op_hash, &node.inputs);
        Some(node)
    }
}

/// What a writer stores for a column of the spread, if it has that column.
type Stored<'a> = Option<(&'a InputRef, &'a TypeSpec)>;

pub(super) struct PerWriter {
    pub(super) calls: Vec<OpNode>,
    /// Each view with the spread it stands in for.
    pub(super) views: Vec<(OpNode, NodeId)>,
}

/// The SQL type of a scalar column. Other values cannot be cast in a view.
fn scalar(ty: &TypeSpec) -> Option<&'static str> {
    match ty {
        TypeSpec::Nullable(inner) => scalar(inner),
        TypeSpec::Str => Some("VARCHAR"),
        TypeSpec::Int => Some("BIGINT"),
        TypeSpec::Float => Some("DOUBLE"),
        TypeSpec::Bool => Some("BOOLEAN"),
        _ => None,
    }
}

/// The spread of the per-writer results, in writer order.
pub(super) fn results(node: &OpNode, writers: &[OpNode]) -> OpNode {
    let mut schema = node.outputs[""].clone();
    for field in &mut schema {
        field.key = false;
    }
    let mut op = tl_core::Digest::new("union");
    op.add(b"v2");
    let mut inputs = Map::new();
    for (i, writer) in writers.iter().enumerate() {
        let row = InputRef { node: writer.id.clone(), ..Default::default() };
        for j in 0..schema.len() {
            inputs.insert(format!("{i}.{j}"), row.at(j));
        }
        inputs.insert(i.to_string(), row);
    }
    let mut union = new_node(OpKind::Union, op.finish(), schema);
    union.id = lineage(&union.op_hash, &inputs);
    union.inputs = inputs;
    union
}
