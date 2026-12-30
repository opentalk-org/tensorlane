//! Local presentation only. Never serialize the executable graph, credentials,
//! literal arguments, source bytes or storage locations to an editor.
use super::{Text, Value, index::Index, json};
use tl_core::{Map, Set};
use tl_graph::{Arg, Compilation, ComputeShape, InvocationScope, OpKind, OpNode};
use tl_leaf::Sources;

mod loops;
mod node;
mod whole;

pub use loops::loop_names;
pub(super) use whole::whole;

/// Keep invalid snapshots out of the graph. Use the same UTF-16 range as the
/// diagnostic provider, including when the error is in a different module.
pub(super) fn unavailable(
    vfs: &dyn super::Vfs,
    path: &str,
    diagnostics: &[tl_lang::Diagnostic],
    params: &Value,
) -> super::Result<Value> {
    let mut count = 0;
    let issue = diagnostics
        .iter()
        .filter(|d| d.severity == tl_lang::Severity::Error)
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
    Some(format!("{count}, {scope}"))
}

pub(super) fn details(c: &Compilation, path: &str, name: &str) -> Option<String> {
    let (t, column) = resolve(c, path, name)?;
    let producer = if let Some(col) = column { t.columns.get(col)? } else { &t.row };
    let n = c.graph.nodes.get(&producer.node)?;
    let OpKind::Compute { call, .. } = &n.kind else { return None };
    let mut label = format!("{}: {}", call.symbol, invocation(n)?);
    let inputs = call
        .args
        .iter()
        .filter_map(|(slot, arg)| {
            let Arg::Input { delivery, .. } = arg else { return None };
            if let Some(key) = slot.strip_prefix("kw:") {
                return Some(format!("{key} = {delivery:?}"));
            }
            let i = slot.strip_prefix("pos:")?.parse::<usize>().ok()?;
            Some(format!("input {}: {delivery:?}", i + 1))
        })
        .collect::<Vec<_>>();
    if !inputs.is_empty() {
        label.push_str(&format!("\n{}", inputs.join(", ")))
    }
    label.push_str(&format!("\nOutput: {:?}", call.output));
    Some(label)
}

pub(super) fn resolve<'a, 'b>(
    c: &'a Compilation,
    path: &str,
    name: &'b str,
) -> Option<(&'a tl_graph::PortRef, Option<&'b str>)> {
    if let Some(table) = c.names.tables.get(&tl_lang::key(path, name)) {
        return Some((table, None));
    }
    let (name, col) = name.rsplit_once('.')?;
    Some((c.names.tables.get(&tl_lang::key(path, name))?, Some(col)))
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
            (tl_lang::key(path, &name[..name.len() - col.len() - 1]), &input.node)
        }
        None => (tl_lang::key(path, name), &t.row.node),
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
        let key = tl_lang::key(path, name);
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
    for (key, table) in &map.tables {
        let (file, local) = tl_lang::split(key);
        let private = tl_lang::physical(file) != file && !local.contains(['$', '.']);
        for (field, source) in &table.columns {
            if source.column != Some(0) {
                continue;
            }
            let name = match field.as_str() {
                name if source.node != table.row.node => name,
                "value" if private => local,
                _ => continue,
            };
            let ports = labels.entry(source.node.clone()).or_default();
            ports.entry(source.port.clone().unwrap_or_default()).or_default().insert(name.to_string());
        }
    }
    // A public row wins over any internal aliases, independently per port.
    for table in map.definitions.keys().filter_map(|k| map.tables.get(k)) {
        if let Some(ports) = labels.get_mut(&table.row.node) {
            ports.remove(table.row.port.as_deref().unwrap_or_default());
        }
    }
    labels
}

/// What is the same for every document of a snapshot.
pub(super) struct Project {
    presets: Vec<String>,
    /// The project's own pins; a mounted override still reports the pin it replaces.
    deps: Map<String, Value>,
    definitions: node::Definitions,
}

impl Project {
    pub(super) fn read(vfs: &dyn super::Vfs) -> super::Result<Self> {
        let (manifest, lock) = tl_lang::project_pins(vfs, false)?;
        let pinned = |pin: tl_lang::Pin| json!({"git":pin.git,"rev":pin.rev,"sha":pin.sha});
        Ok(Self {
            presets: manifest.run.into_keys().collect(),
            deps: lock.deps.into_iter().map(|(alias, pin)| (alias, pinned(pin))).collect(),
            definitions: Default::default(),
        })
    }
}

/// The graph of one document, or of the project without a `path`. `open` has the documents whose
/// own tables it shows; those of others it only names as far as they contribute.
pub(super) fn project(
    sources: &Sources<'_>,
    c: &Compilation,
    path: &str,
    open: &Map<&str, (Text<'_>, &Index)>,
    labels: &Labels,
    project: &Project,
) -> super::Result<Value> {
    let mut tables = Vec::new();
    let mut owners = Map::new();
    let mut locations = Map::<_, (&str, Value, bool)>::new();
    let mut active = Set::new();
    let mut pending = vec![];
    for (_, t) in c.names.tables.iter().filter(|(key, _)| open.contains_key(tl_lang::split(key).0)) {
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
    let mut documents = Map::new();
    for (key, t) in &c.names.tables {
        let (file, _) = tl_lang::split(key);
        if open.contains_key(file) || c.names.definitions.get(key).is_none_or(|(f, _)| f != file) {
            continue;
        }
        if (active.contains(&t.row.node) || t.columns.values().any(|r| active.contains(&r.node)))
            && !documents.contains_key(file)
        {
            documents.insert(file, Text::new(sources.text(file)?));
        }
    }
    let expanded = active.iter().filter_map(|id| c.names.expansions.get(*id));
    let chains =
        super::expansion::Documents::load(sources, expanded.chain(c.names.table_expansions.values()))?;
    for (key, t) in &c.names.tables {
        let (file, name) = tl_lang::split(key);
        let local = open.get(file);
        let declaration = c.names.definitions.get(key);
        let imported = declaration.is_some_and(|(f, _)| f != file);
        if imported && path.is_empty() {
            continue;
        }
        let location = if let Some((doc, index)) = local {
            index.names.get(name).filter(|d| d.file == file).map(|d| doc.range(d.start, d.end))
        } else {
            if imported || !documents.contains_key(file) || !active.contains(&t.row.node) {
                continue;
            }
            declaration.map(|(_, at)| documents[file].range(*at, at + name.len()))
        };
        // `replace` holds within one document. Among all of them the first that
        // shows a node locates it, unless another has its base.
        let mut locate =
            |id, range: &Value, replace: bool, base: bool| {
                let known = locations.get(id);
                let kept = known.is_some_and(|(by, _, at_base)| {
                    if path.is_empty() && *by != file { !base || *at_base } else { !replace }
                });
                if !kept {
                    locations.insert(id, (file, range.clone(), base));
                }
            };
        let mut fields = Map::new();
        let mut ids = Set::from([&t.row.node]);
        for (field, r) in &t.columns {
            if !active.contains(&r.node) {
                continue;
            }
            ids.insert(&r.node);
            if let Some((doc, index)) = local
                && let Some(def) = index.names.get(&format!("{name}.{field}")).filter(|d| d.file == file)
            {
                let range = doc.range(def.start, def.end);
                if r.node != t.row.node {
                    locate(&r.node, &range, true, false);
                }
                fields.insert(field, range);
            }
        }
        // `extend` keeps its base's rows, so a base and its extensions share a
        // row producer. It is located at the base (the table all of whose
        // columns it produces), not at whichever extension sorts first.
        let base = t.columns.values().all(|r| r.node == t.row.node);
        for id in ids {
            owners.entry(id).or_insert_with(Vec::new).push(key);
            if let Some(range) = &location {
                let base = base && id == &t.row.node;
                locate(id, range, base, base);
            }
        }
        let mut table = json!({"name":key,"schema":render_schema(&t.schema),"row":t.row,"columns":t.columns,"fields":fields,
            "temp":t.ephemeral || !t.temp.is_empty(),"range":location,"file":file,"imported":imported,
            "editable":c.names.editable.contains(key)});
        // A table defined in a mounted dependency (`@alias/...`) names the
        // direct dependency it was imported through; `deps` holds its pin.
        if let Some((alias, _)) = file.strip_prefix('@').and_then(|rest| rest.split_once('/')) {
            table["dep"] = json!(alias);
        }
        if let Some(frames) = c.names.table_expansions.get(key) {
            table["expansion"] = chains.render(frames);
        }
        tables.push(table);
    }
    let renderer = node::Nodes::new(sources, c, labels, chains, &project.definitions);
    let mut nodes = Vec::new();
    for id in active {
        let Some(n) = c.graph.nodes.get(id) else { continue };
        let location = locations.get(id).map(|(file, range, _)| (*file, range));
        let tables = owners.get(id).map(Vec::as_slice).unwrap_or_default();
        nodes.push(renderer.render(&[&c.graph], n, location, tables)?);
    }
    Ok(
        json!({"version":1,"file":path,"tables":tables,"nodes":nodes,"presets":project.presets,"deps":project.deps}),
    )
}

/// A node of the graph or of a loop body: a body's operations
/// are separate nodes in the Workbench and resolve like top-level ones.
fn nested<'a>(graph: &'a tl_graph::DesiredGraph, id: &tl_graph::LineageId) -> Option<&'a OpNode> {
    graph.nodes.get(id).or_else(|| {
        graph.nodes.values().find_map(|n| match &n.kind {
            OpKind::Loop { body, .. } => nested(body, id),
            _ => None,
        })
    })
}

/// `{file, line, end}` of the function or class that a compute operation calls, with lines from 1.
fn definition(sources: &Sources<'_>, node: &OpNode) -> Option<Value> {
    let OpKind::Compute { call, .. } = &node.kind else { return None };
    let span = tl_leaf::symbol_span(sources, &call.file, &call.symbol)?;
    let text = Text::new(sources.text(&call.file).ok()?);
    let line = |byte| text.coordinates(byte).0 + 1;
    Some(json!({"file":call.file,"line":line(span.start),"end":line(span.end)}))
}

/// Resolve one archived assignment by lineage. Several names can refer to
/// the same operation. Return its declarations, never argument values.
pub(super) fn operation(sources: &Sources<'_>, c: &Compilation, params: &Value) -> super::Result<Value> {
    let id = tl_graph::LineageId(params["node"].as_str().unwrap_or_default().into());
    let Some(node) = nested(&c.graph, &id) else { return Ok(Value::Null) };
    let (kind, name) = kind(node);
    let definition = definition(sources, node);
    let mut bindings = Vec::new();
    // A sibling output of the same tuple is not a dependency.
    let parents = node.inputs.values().collect::<Set<_>>();
    let mut documents = Map::new();
    let mut more = false;
    for (key, (file, offset)) in &c.names.definitions {
        let Some(table) = c.names.tables.get(key) else { continue };
        let (owner, label) = tl_lang::split(key);
        if owner != file || file.starts_with('@') {
            continue;
        }
        let produces = table.row.node == id || table.columns.values().any(|r| r.node == id);
        if !produces && !parents.contains(&table.row) && !table.columns.values().any(|r| parents.contains(r))
        {
            continue;
        }
        if bindings.len() == 32 {
            more = true;
            break;
        }
        if !documents.contains_key(file) {
            documents.insert(file, Text::new(sources.text(file)?));
        }
        let line = documents[file].coordinates(*offset).0 + 1;
        bindings.push(json!({"file":file,"name":label,"line":line,"output":produces}));
    }
    Ok(json!({"node":id,"kind":kind,"name":name,"invocation":invocation(node),
        "definition":definition,"bindings":bindings,"more":more}))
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
