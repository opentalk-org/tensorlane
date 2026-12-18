//! Local presentation only. Never serialize the executable graph, credentials,
//! literal arguments, source bytes or storage locations to an editor.
use super::{Text, Value, index::Index, json};
use tl_core::{Map, Set};
use tl_graph::{Arg, Compilation, ComputeShape, InvocationScope, OpKind, OpNode};

/// Keep invalid snapshots out of the graph. Use the same UTF-16 range as the
/// diagnostic provider, including when the error is in a different module.
pub(super) fn unavailable(
    vfs: &dyn super::Vfs,
    path: &str,
    diagnostics: &[crate::Diagnostic],
    params: &Value,
) -> super::Result<Value> {
    let mut count = 0;
    let issue = diagnostics
        .iter()
        .filter(|d| d.severity == crate::Severity::Error)
        .inspect(|_| count += 1)
        .min_by_key(|d| d.file != path)
        .ok_or_else(|| super::invalid("Compilation failed without a diagnostic"))?;
    if params["includeDiagnostics"] != true {
        return Err(super::invalid(format!(
            "{}:{}:{}: {}",
            issue.file, issue.line, issue.column, issue.message
        )));
    }
    let source = vfs.text(&issue.file).unwrap_or_default();
    let mut report = super::diagnostics(&source, &issue.file, std::slice::from_ref(issue));
    let mut diagnostic = report["items"][0].take();
    diagnostic["file"] = json!(issue.file);
    Ok(json!({"file":path,"diagnostic":diagnostic,"errorCount":count}))
}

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

pub(super) fn resolve<'a, 'b>(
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
            "command":"tensorlane.graph", "title":title,"tooltip":details(c,path,name),"arguments":[key,node.id,temp]}}));
    }
    Value::Array(result)
}

fn render_schema(schema: &tl_graph::Schema) -> Vec<Value> {
    schema
        .iter()
        .map(|f| json!({"name":f.name,"ty":f.ty,"key":f.key,"displayType":f.ty.to_string()}))
        .collect()
}

// Physical scalar fields are named "value". The checked references, including
// those inside expanded functions, bind each output port to an extend column.
pub(super) type Labels = Map<tl_graph::NodeId, Map<String, Set<String>>>;

pub(super) fn labels(map: &tl_graph::SourceMap) -> Labels {
    let mut labels = Labels::new();
    for table in map.tables.values() {
        for (name, source) in &table.columns {
            if source.node != table.row.node && source.column == Some(0) {
                let ports = labels.entry(source.node.clone()).or_default();
                ports.entry(source.port.clone().unwrap_or_default()).or_default().insert(name.clone());
            }
        }
    }
    labels
}

pub(super) fn project(
    vfs: &dyn super::Vfs,
    c: &Compilation,
    path: &str,
    doc: &Text<'_>,
    index: &Index,
    labels: &Labels,
) -> super::Result<Value> {
    let mut tables = Vec::new();
    let mut owners = Map::new();
    let mut locations = Map::new();
    let mut active = Set::new();
    let mut pending = vec![];
    let prefix = format!("{path}:");
    for (_, t) in c.names.tables.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix)) {
        pending.push(&t.row.node);
        pending.extend(t.columns.values().map(|r| &r.node));
    }
    while let Some(id) = pending.pop() {
        if active.insert(id)
            && let Some(n) = c.graph.nodes.get(id)
        {
            pending.extend(n.inputs.values().map(|r| &r.node));
        }
    }
    // Trace owners through the checked source map. Only load imported
    // documents with a contributing producer, once per file.
    let mut foreign = Map::new();
    for (key, t) in &c.names.tables {
        let (file, _) = crate::split(key);
        if file == path || c.names.definitions.get(key).is_none_or(|(f, _)| f != file) {
            continue;
        }
        if (active.contains(&t.row.node) || t.columns.values().any(|r| active.contains(&r.node)))
            && !foreign.contains_key(file)
        {
            foreign.insert(file, vfs.text(file)?);
        }
    }
    let documents = foreign.iter().map(|(f, text)| (*f, Text::new(text))).collect::<Map<_, _>>();
    for (key, t) in &c.names.tables {
        let (file, name) = crate::split(key);
        let local = file == path;
        let declaration = c.names.definitions.get(key);
        let imported = declaration.is_some_and(|(f, _)| f != file);
        let location = if local {
            index.names.get(name).filter(|d| d.file == path).map(|d| doc.range(d.start, d.end))
        } else {
            if imported || !documents.contains_key(file) || !active.contains(&t.row.node) {
                continue;
            }
            declaration.map(|(_, at)| documents[file].range(*at, at + name.len()))
        };
        let mut fields = Map::new();
        let mut ids = Set::from([&t.row.node]);
        for (field, r) in &t.columns {
            if !active.contains(&r.node) {
                continue;
            }
            ids.insert(&r.node);
            if local && let Some(def) = index.names.get(&format!("{name}.{field}")).filter(|d| d.file == path)
            {
                let range = doc.range(def.start, def.end);
                if r.node != t.row.node {
                    locations.insert(&r.node, (file, range.clone()));
                }
                fields.insert(field, range);
            }
        }
        for id in ids {
            owners.entry(id).or_insert_with(Vec::new).push(key);
            if let Some(range) = &location {
                locations.entry(id).or_insert_with(|| (file, range.clone()));
            }
        }
        tables.push(json!({"name":key,"schema":render_schema(&t.schema),"row":t.row,"columns":t.columns,"fields":fields,
            "temp":t.ephemeral || !t.temp.is_empty(),"range":location,"file":file,"imported":imported,
            "editable":c.names.editable.contains(key)}));
    }
    let mut nodes = Vec::new();
    for id in active {
        let Some(n) = c.graph.nodes.get(id) else { continue };
        let (kind, name) = kind(n);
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
        let ports = n
            .outputs
            .iter()
            .map(|(port, schema)| {
                let mut fields = render_schema(schema);
                if fields.len() == 1
                    && let Some(names) = labels.get(id).and_then(|p| p.get(port))
                    && names.len() == 1
                {
                    fields[0]["binding"] = json!(names.first());
                }
                (port, fields)
            })
            .collect::<Map<_, _>>();
        let mut node = json!({"id":id,"kind":kind,"name":name,"op_hash":n.op_hash,"inputs":inputs,
            "outputs":outputs,"ports":ports,"persist":n.persist,"range":locations.get(id).map(|l|&l.1),
            "path":locations.get(id).map(|l|l.0),"actor":!n.actors.is_empty(),
            "tables":owners.get(id).map(Vec::as_slice).unwrap_or_default()});
        if let OpKind::Compute { shape, runtime, call } = &n.kind {
            node["shape"] = json!(shape);
            node["runtime"] = json!(runtime);
            node["scope"] = json!(call.scope);
            node["invocation"] = json!(invocation(n));
            node["output"] = json!(call.output);
            node["order"] = json!(call.order);
            node["definition"] = json!(call.file);
            node["keys"] = json!(call.key);
        } else if let OpKind::Sql(spec) = &n.kind {
            node["incremental"] = json!(spec.incremental);
        } else if let OpKind::Loop { body, max_iters, .. } = &n.kind {
            node["steps"] = json!(body.nodes.len());
            node["max_iters"] = json!(max_iters);
        }
        nodes.push(node);
    }
    let presets = crate::project_manifest(vfs, None)?.run.into_keys().collect::<Vec<_>>();
    Ok(json!({"version":1,"file":path,"tables":tables,"nodes":nodes,"presets":presets}))
}

pub(super) fn kind(n: &OpNode) -> (&'static str, &str) {
    match &n.kind {
        OpKind::Compute { call, .. } => ("Compute", call.symbol.as_str()),
        OpKind::Loop { .. } => ("Loop", "Loop"),
        OpKind::Union => ("Union", "Union"),
        OpKind::Sql(_) => ("Sql", "SQL"),
        OpKind::Input(_) => ("Input", "Input"),
    }
}
