//! Give certified lineage edges public names from this snapshot. Only expose
//! inputs that could be selected independently by the ordinary table reader.
use tl_api::{PythonInputs, TraceRow};
use tl_core::Map;
use tl_graph::{
    Arg, Delivery, DesiredGraph, NodeId, OpKind, OpNode, PortRef, Projection, Runtime, SourceMap, TypeSpec,
};
use tl_store::RowLink;

pub(super) fn describe(
    graph: &DesiredGraph,
    names: &SourceMap,
    start: &NodeId,
    links: Vec<RowLink>,
) -> Vec<TraceRow> {
    let mut result = Vec::new();
    let mut node = start.clone();
    for link in links {
        let Some(op) = graph.nodes.get(&node) else { break };
        let Some((name, source)) = names
            .tables
            .iter()
            .filter(|(k, t)| {
                !names.unresolved.contains(*k)
                    && !t.ephemeral
                    && t.temp.is_empty()
                    && t.row.node == link.parent.node
                    && t.row.port == link.parent.port
            })
            .min_by_key(|(k, t)| (!names.definitions.contains_key(*k), t.columns.len()))
        else {
            break;
        };
        let relation = match &op.kind {
            OpKind::Union => {
                let Ok(index) = link.slot.parse::<usize>() else { break };
                format!("Union input {}", index + 1)
            }
            OpKind::Sql(spec) if spec.filtered() => "Filtered input".into(),
            _ if link.emission.is_some() => "Emission parent".into(),
            _ => "Aligned input".into(),
        };
        node = link.parent.node;
        result.push(TraceRow {
            table: name.clone(),
            producer: node.0.clone(),
            port: link.parent.port.unwrap_or_default(),
            position: link.position,
            id: link.id,
            relation,
            emission: link.emission,
            python: python(op, source),
        });
    }
    result
}

fn python(op: &OpNode, source: &PortRef) -> Option<PythonInputs> {
    let OpKind::Compute { runtime: Runtime::Python, call, .. } = &op.kind else { return None };
    if !op.actors.is_empty() || !call.constructor.is_empty() || call.args.is_empty() {
        return None;
    }
    let mut positional = Map::new();
    let mut named = Map::new();
    for (key, arg) in &call.args {
        let Arg::Input { value: Projection::Slot(slot), domain, delivery: Delivery::Row } = arg else {
            return None;
        };
        if domain != "row" {
            return None;
        }
        let input = op.inputs.get(slot)?;
        let field = source.schema.iter().find(|f| source.columns.get(&f.name) == Some(input))?;
        // A JSON representation of a blob, tensor or record does not restore
        // the corresponding Python object. Avoid generating an incorrect call.
        if !matches!(field.ty, TypeSpec::Str | TypeSpec::Int | TypeSpec::Float | TypeSpec::Bool) {
            return None;
        }
        if let Some(position) = key.strip_prefix("pos:") {
            positional.insert(position.parse::<usize>().ok()?, field.name.clone());
        } else {
            named.insert(key.strip_prefix("kw:")?.to_owned(), field.name.clone());
        }
    }
    if positional.keys().copied().ne(0..positional.len()) {
        return None;
    }
    Some(PythonInputs {
        file: call.file.clone(),
        symbol: call.symbol.clone(),
        positional: positional.into_values().collect(),
        named,
    })
}
