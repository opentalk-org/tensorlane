//! A loop body in `tensorlane/graph`. Every top-level body binding is a table
//! and every body operation a node, both in the module-level shape. A read of
//! a binding's previous-iteration snapshot points at that binding with
//! `"previous": true`; the feedback placeholder itself is not rendered.
use super::{node::Nodes, render_schema};
use crate::{Text, Value, json};
use std::rc::Rc;
use tl_core::{Map, Result};
use tl_graph::{
    Compilation, DesiredGraph, InputRef, InputSpec, LoopBindings, NodeId, OpKind, OpNode, PersistMode, PortId,
};
use tl_syntax::{self as syntax, Binding, Expr, Item};

/// A loop's `let` statement in the text of its declaring file.
struct Source {
    file: String,
    text: Rc<str>,
    binding: Binding,
}

/// What the module knows about one loop: its declaration, the prefix of its
/// body's table names and the tables bound to each output port.
struct Context {
    source: Option<Source>,
    prefix: String,
    exports: Map<String, Vec<String>>,
}

impl Context {
    /// The compiler numbers output ports by the body's `let` names in order
    /// (scope.rs). Without that source, a binding is named by its port.
    fn names(&self, bindings: &LoopBindings) -> Vec<(&String, &Binding)> {
        let names = self.source.as_ref().map(|s| declared(&s.binding)).unwrap_or_default();
        if names.len() == bindings.exports.len() { names } else { vec![] }
    }
}

/// The `let` names in the body of a loop by the port of their results. Only the source has them, and a source that has
/// others by now gives none.
pub fn loop_names(
    c: &Compilation,
    text: &dyn Fn(&str) -> Result<String>,
    id: &NodeId,
) -> Result<Map<PortId, String>> {
    let Some(OpKind::Loop { bindings, .. }) = c.graph.nodes.get(id).map(|node| &node.kind) else {
        return Ok(Map::new());
    };
    let context = module(c, text, id)?;
    let names = context.names(bindings);
    Ok(names.into_iter().enumerate().map(|(port, (name, _))| (port.to_string(), name.clone())).collect())
}

pub(super) fn body(nodes: &Nodes<'_>, scopes: &[&DesiredGraph], n: &OpNode) -> Result<Value> {
    let OpKind::Loop { body, bindings, .. } = &n.kind else { unreachable!("caller matched a loop") };
    let context = module(nodes.c, &|file| nodes.sources.text(file).map(str::to_owned), &n.id)?;
    // Placeholder `Input(Feedback(i))` reads the previous snapshot of the
    // binding at port `feedback[i]`, and its seed on the first iteration.
    let mut previous = Map::new();
    let mut placeholders = Vec::new();
    for placeholder in body.nodes.values() {
        let OpKind::Input(InputSpec::Feedback(i)) = placeholder.kind else { continue };
        let Some(port) = bindings.feedback.get(i) else { continue };
        let of = &bindings.exports[port].row;
        previous.insert(placeholder.id.clone(), of.clone());
        placeholders.push((placeholder, port, of));
    }
    // A read of a placeholder names the binding.
    let read = |r: &InputRef| -> Option<Value> {
        let of = previous.get(&r.node)?;
        Some(json!({"node":of.node,"port":of.port,"column":r.column,"previous":true}))
    };
    let names = context.names(bindings);
    let mut tables = Vec::new();
    let mut owners = Map::<&NodeId, Vec<String>>::new();
    let mut locations = Map::new();
    for (port, export) in &bindings.exports {
        let Some(schema) = n.outputs.get(port) else { continue };
        let declared = port.parse::<usize>().ok().and_then(|i| names.get(i));
        let local = declared.map_or(port.as_str(), |(name, _)| name.as_str());
        let name = format!("{}{local}", context.prefix);
        let columns = schema.iter().zip(&export.columns).map(|(f, r)| (&f.name, r)).collect::<Map<_, _>>();
        let location = match (&context.source, declared) {
            (Some(s), Some((local, b))) => Some((s.file.as_str(), s.range(b, local)?)),
            _ => None,
        };
        for id in std::iter::once(&export.row.node).chain(export.columns.iter().map(|r| &r.node)) {
            let owned = owners.entry(id).or_default();
            if !owned.contains(&name) {
                owned.push(name.clone());
            }
            if let Some(at) = &location {
                locations.entry(id).or_insert_with(|| at.clone());
            }
        }
        tables.push(json!({"name":name,"local":local,"schema":render_schema(schema),"row":export.row,
            "columns":columns,"fields":{},"temp":declared.is_some_and(|(_, b)| b.persist == PersistMode::Ephemeral),
            "range":location.as_ref().map(|l|&l.1),"file":location.as_ref().map(|l|l.0),"imported":false,
            "editable":false,"port":port,"exports":context.exports.get(port).cloned().unwrap_or_default()}));
    }
    let mut feedback = Vec::new();
    for (placeholder, port, of) in placeholders {
        let seed = placeholder.inputs.get("seed").map(|s| read(s).unwrap_or_else(|| json!(s)));
        feedback.push(json!({"table":tables.iter().find(|t| t["port"] == **port).map(|t| &t["name"]),"row":of,"seed":seed}));
    }
    let mut scoped = vec![body.as_ref()];
    scoped.extend(scopes);
    let mut rendered = Vec::new();
    for (id, inner) in &body.nodes {
        if matches!(inner.kind, OpKind::Input(InputSpec::Feedback(_))) {
            continue;
        }
        let tables = owners.get(id).map(|t| t.iter().collect::<Vec<_>>()).unwrap_or_default();
        let location = locations.get(id).map(|(file, range)| (*file, range));
        let mut node = nodes.render(&scoped, inner, location, &tables)?;
        for input in node["inputs"].as_array_mut().into_iter().flatten() {
            let Some(of) = input["id"].as_str().and_then(|id| previous.get(&tl_graph::LineageId(id.into())))
            else {
                continue;
            };
            input["id"] = json!(of.node);
            input["port"] = json!(of.port.as_deref().unwrap_or_default());
            input["previous"] = json!(true);
        }
        rendered.push(node);
    }
    let until = context.source.as_ref().map(Source::until).transpose()?.flatten();
    Ok(json!({"until":until,"tables":tables,"nodes":rendered,"feedback":feedback}))
}

/// A module-level loop: found through a table it produces, or through the
/// statement of the fn body that expanded into it.
fn module(c: &Compilation, text: &dyn Fn(&str) -> Result<String>, id: &NodeId) -> Result<Context> {
    let mut exports = Map::<String, Vec<String>>::new();
    let mut offsets = Map::<&str, Vec<usize>>::new();
    let mut prefix = None;
    for (key, t) in c.names.tables.iter().filter(|(_, t)| t.row.node == *id) {
        // An extension of an export adds its own producers: it reads the
        // export, it is not one of its names.
        if let Some(port) = &t.row.port
            && t.columns.values().all(|r| r.node == *id)
        {
            exports.entry(port.clone()).or_default().push(key.clone());
        }
        if let Some((file, offset)) = c.names.definitions.get(key) {
            offsets.entry(file).or_default().push(*offset);
            prefix.get_or_insert(tl_lang::split(key).0);
        }
    }
    if let Some(frame) = c.names.expansions.get(id).and_then(|frames| frames.last()) {
        offsets.entry(&frame.body.file).or_default().push(frame.body.start);
    }
    let mut source = None;
    for (file, at) in offsets {
        let text: Rc<str> = text(file)?.into();
        let items = syntax::parse(&text)?;
        if let Some(binding) = at.iter().find_map(|offset| find(&items, *offset)) {
            source = Some(Source { file: file.into(), binding: binding.clone(), text });
            break;
        }
    }
    let file = prefix.unwrap_or(&id.0);
    let prefix = match source.as_ref().map(|s| &s.binding.names) {
        Some(names) if names.len() == 1 => format!("{file}:{}.", names[0]),
        Some(names) => format!("{file}:({}).", names.join(", ")),
        None => format!("{file}:"),
    };
    Ok(Context { source, prefix, exports })
}

fn find(items: &[Item], offset: usize) -> Option<&Binding> {
    items.iter().find_map(|item| match item {
        Item::Let(b)
            if matches!(b.value, Expr::Loop { .. }) && (b.span.start..=b.span.end).contains(&offset) =>
        {
            Some(b)
        }
        Item::Fn(_, _, body, _, _) => find(body, offset),
        _ => None,
    })
}

/// The body's `let` names in the compiler's port order; `secret()` is no table.
fn declared(binding: &Binding) -> Vec<(&String, &Binding)> {
    let Expr::Loop { body, .. } = &binding.value else { return vec![] };
    body.iter()
        .filter_map(|item| match item {
            Item::Let(b) if !matches!(&b.value, Expr::Call(f, _) if f == "secret") => Some(b),
            _ => None,
        })
        .flat_map(|b| b.names.iter().map(move |name| (name, b)))
        .collect()
}

impl Source {
    // A checked binding's own span always lexes.
    fn tokens(&self, b: &Binding) -> Result<Vec<syntax::Token<'_>>> {
        syntax::lex(&self.text[b.span.start..b.span.end])
    }

    /// The declared name, the first matching token before the binding's `=`.
    fn range(&self, b: &Binding, name: &str) -> Result<Value> {
        let tokens = self.tokens(b)?;
        let head = tokens.iter().take_while(|t| t.text != "=");
        let start = head.clone().find(|t| t.text == name).map_or(0, |t| t.start) + b.span.start;
        Ok(Text::new(&self.text).range(start, start + name.len()))
    }

    /// The `until` condition as written, between `until` and the body's `{`.
    fn until(&self) -> Result<Option<String>> {
        let tokens = self.tokens(&self.binding)?;
        let mut depth = 0usize;
        let mut start = None;
        for t in tokens.iter().skip_while(|t| t.text != "loop") {
            match t.text {
                "(" | "[" => depth += 1,
                ")" | "]" => depth = depth.saturating_sub(1),
                "until" if depth == 0 => start = Some(t.end),
                "{" if depth == 0 => {
                    let Some(start) = start else { return Ok(None) };
                    let span = self.binding.span.start + start..self.binding.span.start + t.start;
                    return Ok(Some(self.text[span].trim().to_string()));
                }
                _ => {}
            }
        }
        Ok(None)
    }
}
