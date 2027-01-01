//! The table or column that a name in a document stands for. The caller has
//! excluded names that a `fn` or a `loop` declares (`Index::lookup`).
use super::invocation;
use crate::{Text, Value, index::Index, json};
use tl_core::{Map, Set};
use tl_graph::{Arg, Compilation, OpKind};

fn details(c: &Compilation, path: &str, name: &str) -> Option<String> {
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

pub(crate) fn resolve<'a, 'b>(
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
pub(crate) fn target(c: &Compilation, path: &str, name: &str) -> Value {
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

pub(crate) fn lenses(c: &Compilation, path: &str, doc: &Text<'_>, index: &Index) -> Value {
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
