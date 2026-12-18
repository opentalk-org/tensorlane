//! Local presentation only. Never serialize the executable graph, credentials,
//! literal arguments, source bytes or storage locations to an editor.
use super::{Text, Value, index::Index, json};
use tl_core::{Map, Set};
use tl_graph::{Arg, Compilation, ComputeShape, InvocationScope, OpKind, OpNode};

pub(super) fn invocation(node: &OpNode) -> Option<String> {
    use ComputeShape::*;
    let OpKind::Compute { call, shape, .. } = &node.kind else { return None };
    let count = match shape {
        Once => "0 → 1",
        Source => "0 → N",
        Map1To1 => "1 → 1",
        Expand1ToN => "1 → N",
        Reduce => "N → 1",
        ManyToMany => "N → M",
    };
    let scope = match call.scope {
        InvocationScope::Once => "once".into(),
        InvocationScope::Row if call.vectorized() => "per row, vectorized".into(),
        InvocationScope::Row => "per row".into(),
        InvocationScope::Global => "global".into(),
        InvocationScope::Keyed { .. } => {
            if call.participants().collect::<Set<_>>().len() > 1 {
                "per key (cogroup)".into()
            } else {
                "per key".into()
            }
        }
        InvocationScope::Window { keys, count } => {
            format!("window of {count}{}", if keys > 0 { " per key" } else { "" })
        }
        InvocationScope::Ranks { count, .. } => format!("{count} ranks"),
    };
    Some(format!("{count} · {scope}"))
}

pub(super) fn details(c: &Compilation, path: &str, name: &str) -> Option<String> {
    let (t, column) = resolve(c, path, name)?;
    let producer = if let Some(col) = column { t.columns.get(col)? } else { &t.row };
    let n = c.graph.nodes.get(&producer.node)?;
    let OpKind::Compute { call, .. } = &n.kind else { return None };
    let mut label = format!("{} · {}", call.symbol, invocation(n)?);
    let inputs = call
        .args
        .iter()
        .filter_map(|(slot, arg)| {
            let Arg::Input { delivery, .. } = arg else { return None };
            if let Some(key) = slot.strip_prefix("kw:") {
                return Some(format!("{key} = {delivery:?}"));
            }
            let i = slot.strip_prefix("pos:")?.parse::<usize>().ok()?;
            Some(format!("input {} · {delivery:?}", i + 1))
        })
        .collect::<Vec<_>>();
    if !inputs.is_empty() {
        label.push_str(&format!("\n{}", inputs.join(", ")))
    }
    label.push_str(&format!("\nOutput · {:?}", call.output));
    Some(label)
}

fn resolve<'a, 'b>(
    c: &'a Compilation,
    path: &str,
    name: &'b str,
) -> Option<(&'a tl_graph::PortRef, Option<&'b str>)> {
    if let Some(table) = c.names.tables.get(&crate::key(path, name)) {
        return Some((table, None));
    }
    let (name, col) = name.rsplit_once('.')?;
    Some((c.names.tables.get(&crate::key(path, name))?, Some(col)))
}

/// Include every producing operation. An extend can keep its row domain
/// while changing the values of one or more computed columns.
pub(super) fn target(c: &Compilation, path: &str, name: &str) -> Value {
    let Some((t, column)) = resolve(c, path, name) else { return Value::Null };
    if t.ephemeral || !t.temp.is_empty() {
        return Value::Null;
    }
    let (key, producer) = match column {
        Some(col) => {
            let Some(input) = t.columns.get(col) else { return Value::Null };
            (crate::key(path, &name[..name.len() - col.len() - 1]), &input.node)
        }
        None => (crate::key(path, name), &t.row.node),
    };
    let mut ids = Set::from([&t.row.node]);
    ids.extend(t.columns.values().map(|col| &col.node));
    let mut ops = Map::new();
    for id in ids {
        let Some(op) = c.graph.nodes.get(id) else { return Value::Null };
        ops.insert(&id.0, &op.op_hash);
    }
    json!({"file":path,"key":key,"id":t.row.node,"producer":producer,"ops":ops,"column":column})
}

pub(super) fn lenses(c: &Compilation, path: &str, doc: &Text<'_>, index: &Index) -> Value {
    let mut result = Vec::new();
    for name in &index.bindings {
        let Some(def) = index.names.get(name).filter(|d| d.file == path) else { continue };
        let key = crate::key(path, name);
        let Some(table) = c.names.tables.get(&key) else { continue };
        let Some(node) = c.graph.nodes.get(&table.row.node) else { continue };
        let temp = table.ephemeral || !table.temp.is_empty();
        let title = invocation(node).unwrap_or_else(|| "Graph".into());
        result.push(json!({"range":doc.range(def.start,def.end),"command":{
            "command":"tensorlane.graph", "title":title,"arguments":[key,node.id,temp]}}));
    }
    Value::Array(result)
}

pub(super) fn project(c: &Compilation, path: &str, doc: &Text<'_>, index: &Index) -> Value {
    let mut tables = Vec::new();
    let mut owners = Map::new();
    let mut locations = Map::new();
    for (key, t) in &c.names.tables {
        let (file, name) = crate::split(key);
        if file != path {
            continue;
        }
        let location = index.names.get(name).filter(|d| d.file == path).map(|d| doc.range(d.start, d.end));
        let mut ids = Set::from([&t.row.node]);
        for r in t.columns.values() {
            ids.insert(&r.node);
        }
        for id in ids {
            owners.entry(id).or_insert_with(Vec::new).push(key);
            if let Some(def) = index.names.get(name).filter(|d| d.file == path) {
                locations.entry(id).or_insert_with(|| doc.range(def.start, def.end));
            }
        }
        tables.push(json!({"name":key,"schema":t.schema,"row":t.row,"columns":t.columns,
            "temp":t.ephemeral || !t.temp.is_empty(),"range":location}));
    }
    let mut active = Set::new();
    let mut pending = owners.keys().copied().collect::<Vec<_>>();
    while let Some(id) = pending.pop() {
        if active.insert(id)
            && let Some(n) = c.graph.nodes.get(id)
        {
            pending.extend(n.inputs.values().map(|r| &r.node));
        }
    }
    let mut nodes = Vec::new();
    for id in active {
        let Some(n) = c.graph.nodes.get(id) else { continue };
        let (kind, name) = match &n.kind {
            OpKind::Compute { call, .. } => ("Compute", call.symbol.as_str()),
            OpKind::Loop { .. } => ("Loop", "Loop"),
            OpKind::Union => ("Union", "Union"),
            OpKind::Sql(_) => ("Sql", "SQL"),
            OpKind::Input(_) => ("Input", "Input"),
        };
        let inputs = n
            .inputs
            .iter()
            .map(|(slot, r)| {
                let port = r.port.as_deref().unwrap_or_default();
                let col = r.column.and_then(|i| c.graph.nodes.get(&r.node)?.outputs.get(port)?.get(i));
                json!({"id":r.node,"port":port,"column":col.map(|f|&f.name),"ordinal":r.column,"slot":slot})
            })
            .collect::<Vec<_>>();
        let outputs = n.outputs.values().flatten().map(|f| &f.name).collect::<Vec<_>>();
        let mut node = json!({"id":id,"kind":kind,"name":name,"op_hash":n.op_hash,"inputs":inputs,
            "outputs":outputs,"ports":n.outputs,"persist":n.persist,"range":locations.get(id),
            "tables":owners.get(id).map(Vec::as_slice).unwrap_or_default()});
        if let OpKind::Compute { shape, runtime, call } = &n.kind {
            node["shape"] = json!(shape);
            node["runtime"] = json!(runtime);
            node["scope"] = json!(call.scope);
            node["invocation"] = json!(invocation(n));
            node["output"] = json!(call.output);
            node["order"] = json!(call.order);
        }
        nodes.push(node);
    }
    json!({"version":1,"file":path,"tables":tables,"nodes":nodes})
}
