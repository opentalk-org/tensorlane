//! Optional advice from source and graph metadata. Never change call identity,
//! dependency tracking, projection, or delivery as a side effect of a lint.
use crate::{Compiler, Diagnostics, Item, Map, Modules, Result, Set, TypeSpec, key, leaf::Sources, syntax};
use tl_graph::{Arg, Delivery, InputSpec, InvocationScope, OpKind, PersistMode};
mod sql;

fn record_usage(ty: &crate::leaf::Annotation, used: &mut Set<String>) {
    use crate::leaf::Annotation::*;
    match ty {
        Cell(t) => {
            let mut field = t;
            while let TypeSpec::Nullable(inner) | TypeSpec::List(inner) = field {
                field = inner;
            }
            if let TypeSpec::Named(name) = field {
                used.insert(name.clone());
            }
        }
        Tuple(ts) => {
            for t in ts {
                record_usage(t, used)
            }
        }
        Union(ts) => used.extend(ts.iter().cloned()),
        List(inner) | Iterator(inner) => record_usage(inner, used),
    }
}

pub(super) fn check(
    vfs: &Sources<'_>,
    modules: &Modules,
    compiler: &Compiler<'_>,
    offsets: &Map<String, usize>,
    out: &mut Diagnostics,
) -> Result<()> {
    for (file, items) in modules {
        vfs.ensure_current()?;
        if file.starts_with('@') {
            continue;
        }
        let text = vfs.text(file)?;
        let mut uses = Set::new();
        let mut imports = Map::new();
        let mut previous = "";
        for t in syntax::lex(text)? {
            if t.kind == syntax::Kind::Comment {
                continue;
            }
            if t.kind == syntax::Kind::Sql {
                let query = &t.text[1..t.text.len() - 1];
                sql::check(file, query, t.start + 1, out, &mut uses);
            } else if t.kind == syntax::Kind::Ident
                && previous != "."
                && offsets.get(&key(file, t.text)) != Some(&t.start)
            {
                uses.insert(t.text.to_string());
            } else if t.kind == syntax::Kind::String
                && previous == "import"
                && let Ok(path) = serde_json::from_str::<String>(t.text)
            {
                imports.insert(path, t.start);
            }
            previous = t.text;
        }
        let prefix = format!("{file}:");
        for (_, (_, _, sig)) in
            compiler.idx.leaves.range(prefix.clone()..).take_while(|(k, _)| k.starts_with(&prefix))
        {
            record_usage(&sig.output, &mut uses);
            for param in sig.params.iter().chain(sig.constructor.iter().flatten()) {
                record_usage(&param.ty, &mut uses);
            }
        }
        for item in items {
            let Item::Import { path, alias, names } = item else { continue };
            if alias.is_none() && names.is_empty() {
                if let Some(defs) = modules.get(path)
                    && !defs
                        .iter()
                        .filter(|i| !matches!(i, Item::Import { .. }))
                        .flat_map(crate::names)
                        .any(|n| uses.contains(&n))
                {
                    out.warn(
                        file,
                        *imports.get(path).unwrap_or(&0),
                        "unused-import",
                        format!("unused import {path}"),
                    );
                }
            } else {
                for name in alias.iter().chain(names.iter().map(|(_, n)| n)) {
                    if !uses.contains(name) {
                        out.warn(
                            file,
                            *offsets.get(&key(file, name)).unwrap_or(&0),
                            "unused-import",
                            format!("unused import {name}"),
                        );
                    }
                }
            }
        }
    }
    crate::leaf::warnings(vfs, &compiler.idx, out)?;
    graph(compiler, offsets, out);
    Ok(())
}

fn heavy(t: &TypeSpec) -> bool {
    match t {
        TypeSpec::Nullable(t) => heavy(t),
        TypeSpec::Tensor(_) | TypeSpec::List(_) | TypeSpec::Bytes | TypeSpec::Blob => true,
        _ => false,
    }
}

fn graph(c: &Compiler<'_>, offsets: &Map<String, usize>, out: &mut Diagnostics) {
    // Index projected readers in one pass. Work scales with source graph edges.
    let mut readers = Map::new();
    let mut consumed = Set::new();
    for (id, node) in &c.graph.nodes {
        for input in node.inputs.values() {
            consumed.insert((&input.node, &input.port));
            if let Some(col) = input.column {
                readers
                    .entry((&input.node, &input.port))
                    .or_insert_with(Map::new)
                    .entry(id)
                    .or_insert_with(Set::new)
                    .insert(col);
            }
        }
    }
    for (symbol, at) in offsets {
        let (file, name) = crate::split(symbol);
        if file.starts_with('@') {
            continue;
        }
        let Some(Item::Let(binding)) = c.idx.defs.get(symbol) else { continue };
        let Some(table) = c.map.tables.get(symbol) else { continue };
        let origin = (&table.row.node, &table.row.port);
        if binding.temp
            && !consumed.contains(&origin)
            && !table.columns.values().any(|r| consumed.contains(&(&r.node, &r.port)))
        {
            out.warn(file, *at, "unused-temp", format!("temporary binding {name} has no consumers"));
        }
        for col in &table.temp {
            if let Some(r) = table.columns.get(col)
                && !consumed.contains(&(&r.node, &r.port))
            {
                out.warn(file, *at, "unused-temp", format!("temporary column {name}.{col} has no consumers"));
            }
        }
        if matches!(binding.value.source(), crate::Expr::Ref(_)) {
            continue;
        }
        let Some(node) = c.graph.nodes.get(origin.0) else { continue };
        if node.persist != PersistMode::Ephemeral
            && table.schema.iter().any(|f| heavy(&f.ty))
            && let Some(groups) = readers.get(&origin)
            && let Some(first) = groups.values().next()
            && groups.values().skip(1).any(|other| first.is_disjoint(other))
        {
            out.warn(
                file,
                *at,
                "disjoint-record-reads",
                format!(
                    "consumers read disjoint fields of {name}. Consider separate outputs for large fields"
                ),
            );
        }
    }
    for site in &c.sites {
        if site.file.starts_with('@') {
            continue;
        }
        let Some(node) = c.graph.nodes.get(&site.node) else { continue };
        let OpKind::Compute { call, .. } = &node.kind else { continue };
        if call.scope != InvocationScope::Global {
            continue;
        }
        for (name, arg) in &call.args {
            let Arg::Input { domain, delivery: Delivery::List, .. } = arg else { continue };
            let Some(source) = node.inputs.get(domain).and_then(|r| c.graph.nodes.get(&r.node)) else {
                continue;
            };
            if matches!(&source.kind,OpKind::Input(InputSpec::Inline(rows)) if rows.len() <= 1024) {
                continue;
            }
            let root = site.edge.split('.').next().unwrap();
            out.warn(
                &site.file,
                *offsets.get(&key(&site.file, root)).unwrap_or(&0),
                "global-list",
                format!("{} materializes all rows for {name}. Consider an iterator if possible", site.edge),
            );
        }
    }
}
