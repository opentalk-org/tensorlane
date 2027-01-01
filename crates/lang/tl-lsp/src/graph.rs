//! Local presentation only. Never serialize the executable graph, credentials,
//! source bytes or storage locations to an editor. Of constant arguments, show
//! bounded previews only, and of secrets only the name.
use super::{Text, Value, index::Index, json};
use tl_core::{Map, Set};
use tl_graph::{Compilation, ComputeShape, InvocationScope, NodeId, OpKind, OpNode};
use tl_leaf::Sources;

mod args;
mod loops;
mod node;
mod statements;
mod target;
mod whole;

pub use loops::loop_names;
pub(super) use target::{lenses, resolve, target};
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

fn render_schema(schema: &tl_graph::Schema) -> Vec<Value> {
    schema
        .iter()
        .map(|f| json!({"name":f.name,"ty":f.ty,"key":f.key,"displayType":f.ty.to_string()}))
        .collect()
}

// Physical scalar fields are named "value". The checked references, including
// those inside expanded functions, bind each output port to an extend column.
pub(super) type Labels = Map<NodeId, Map<String, Set<String>>>;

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
    /// Where each called function is defined.
    definitions: node::Called<Value>,
    signatures: args::Signatures,
}

impl Project {
    pub(super) fn read(vfs: &dyn super::Vfs) -> super::Result<Self> {
        let (manifest, lock) = tl_lang::project_pins(vfs, false)?;
        let pinned = |pin: tl_lang::Pin| json!({"git":pin.git,"rev":pin.rev,"sha":pin.sha});
        Ok(Self {
            presets: manifest.run.into_keys().collect(),
            deps: lock.deps.into_iter().map(|(alias, pin)| (alias, pinned(pin))).collect(),
            definitions: Default::default(),
            signatures: Default::default(),
        })
    }
}

/// The fn chains of these nodes and of all nodes in the bodies of their loops.
fn expansions<'a>(
    c: &'a Compilation,
    ids: impl Iterator<Item = &'a NodeId>,
) -> Vec<&'a Vec<tl_graph::ExpansionFrame>> {
    let mut pending = ids.filter_map(|id| c.graph.nodes.get(id)).collect::<Vec<_>>();
    let mut chains = Vec::new();
    while let Some(node) = pending.pop() {
        chains.extend(c.names.expansions.get(&node.id));
        if let OpKind::Loop { body, .. } = &node.kind {
            pending.extend(body.nodes.values());
        }
    }
    chains
}

/// What this node, or its loop body, was written over but does not read: the
/// spreads of calls that read the writers, and the scalars folded into queries.
/// Nothing else may lead to one of another document or of a fn.
fn written_over<'a>(
    c: &'a Compilation,
    open: &Set<&str>,
    owner: Option<&NodeId>,
    node: &'a OpNode,
) -> Vec<&'a NodeId> {
    let source = node::written(c, owner, &node.id);
    let mut read: Vec<_> = source.into_iter().flat_map(|s| s.inputs.values().map(|r| &r.node)).collect();
    let written = node::scalars(c, owner, &node.id).filter(|s| open.contains(s.file.as_str()));
    read.extend(written.map(|s| &s.input.node));
    if let OpKind::Loop { body, .. } = &node.kind {
        let inner = body.nodes.values().flat_map(|inner| written_over(c, open, Some(&node.id), inner));
        // A module can have an equal of what the body itself has.
        read.extend(inner.filter(|id| !body.nodes.contains_key(*id)));
    }
    read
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
    let files = open.keys().copied().collect::<Set<_>>();
    for (_, t) in c.names.tables.iter().filter(|(key, _)| open.contains_key(tl_lang::split(key).0)) {
        pending.push(&t.row.node);
        pending.extend(t.columns.values().map(|r| &r.node));
    }
    while let Some(id) = pending.pop() {
        if active.insert(id)
            && let Some(n) = c.graph.nodes.get(id)
        {
            pending.extend(n.inputs.values().map(|r| &r.node));
            pending.extend(written_over(c, &files, None, n));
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
    let expanded = expansions(c, active.iter().copied());
    let chains = super::expansion::Documents::load(
        sources,
        expanded.into_iter().chain(c.names.table_expansions.values()),
    )?;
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
        // `replace` holds within one document, and lets an open file take over
        // from a closed one. Otherwise the first document that shows a node
        // locates it, unless another has its base.
        let mut locate = |id, range: &Value, replace: bool, base: bool| {
            let known = locations.get(id);
            let kept = known.is_some_and(|(by, _, at_base)| {
                if *by != file && (open.contains_key(*by) || !open.contains_key(file)) {
                    !base || *at_base
                } else {
                    !replace
                }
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
    let renderer = node::Nodes::new(sources, c, labels, chains, project, (&files, &active));
    let mut nodes = Vec::new();
    for &id in &active {
        let Some(n) = c.graph.nodes.get(id) else { continue };
        let location = match locations.remove(id) {
            Some((file, range, _)) => Some((file, range)),
            None => renderer.statements.span(id).and_then(|span| renderer.statements.place(span)),
        };
        let tables = owners.get(id).map(Vec::as_slice).unwrap_or_default();
        nodes.push(renderer.render(&[&c.graph], None, n, location, tables)?);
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
