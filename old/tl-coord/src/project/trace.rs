//! Give certified lineage edges public names from this snapshot. Only expose
//! inputs that could be selected independently by the ordinary table reader.
use tl_api::{PythonInputs, TraceRow};
use tl_core::{Error, Map, Result, invalid};
use tl_graph::{
    Arg, Delivery, DesiredGraph, NodeId, OpKind, OpNode, PortRef, Projection, Runtime, SourceMap, TypeSpec,
};
use tl_store::{ReadTable, RowLink};

type Port = (NodeId, String);

/// An extended field may be computed by a different operation or tuple
/// port. Only the archived public projection can select that port.
pub(super) fn origin(
    read: &tl_api::Inspection,
    info: &mut tl_api::Snapshot,
    columns: &Map<String, tl_graph::InputRef>,
    row: &Port,
    tables: &Map<Port, ReadTable>,
) -> Result<Port> {
    let Some(column) = &read.trace_column else { return Ok(row.clone()) };
    let source = columns.get(column).ok_or_else(|| invalid("unknown trace column"))?;
    let key = (source.node.clone(), source.port.clone().unwrap_or_default());
    // The normal query binding also checks the domain, block count and
    // field ordinal before releasing any metadata or values to the client.
    let producer = tables.get(&key).ok_or(Error::PlanStale)?;
    info.traced = Some(tl_api::TracedColumn {
        name: column.clone(),
        operation: producer.operation.clone(),
        port: key.1.clone(),
    });
    Ok(key)
}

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
        let Some((name, python)) = names
            .tables
            .iter()
            .filter(|(k, t)| {
                !names.unresolved.contains(*k)
                    && !t.ephemeral
                    && t.temp.is_empty()
                    && t.row.node == link.parent.node
                    && t.row.port == link.parent.port
            })
            // A narrower pick can hide a required field. Prefer the
            // smallest public view which exposes every verified input.
            .map(|(k, t)| (k, t, python(op, t)))
            .min_by_key(|(k, t, p)| (p.is_none(), !names.definitions.contains_key(*k), t.columns.len()))
            .map(|(k, _, p)| (k, p))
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
            python,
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
        if !replayable(&field.ty) {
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

// Keep typed values that the inspector can reproduce losslessly. A JSON
// object is insufficient to reconstruct a blob, tensor or record instance.
fn replayable(ty: &TypeSpec) -> bool {
    match ty {
        TypeSpec::Str | TypeSpec::Int | TypeSpec::Float | TypeSpec::Bool | TypeSpec::Bytes => true,
        TypeSpec::List(inner) | TypeSpec::Nullable(inner) => replayable(inner),
        _ => false,
    }
}
