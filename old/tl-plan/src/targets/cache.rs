use super::{
    CacheRule, ComputeShape, DesiredGraph, InputRef, Map, NodeId, OpKind, OpNode, Result, Set, SourceMap,
    TargetPort, error, named, repo_path, statements,
};
use statements::Statement;

// Index only logical identities. In particular, do not pair unrelated calls by
// sorted node ID: any change in op code reshuffles content hashes.
struct Scope<'a> {
    nodes: Map<NodeId, &'a OpNode>,
    paths: Map<String, Set<NodeId>>,
    sites: Map<NodeId, Set<String>>,
    symbols: Map<NodeId, Set<String>>,
}

impl<'a> Scope<'a> {
    fn new(graph: &'a DesiredGraph, map: &SourceMap, roots: impl IntoIterator<Item = &'a NodeId>) -> Self {
        let mut nodes = Map::new();
        let mut pending: Vec<_> = roots.into_iter().filter_map(|id| graph.nodes.get(id)).collect();
        while let Some(node) = pending.pop() {
            if nodes.insert(node.id.clone(), node).is_some() {
                continue;
            }
            if let OpKind::Loop { body, .. } = &node.kind {
                pending.extend(body.nodes.values());
            }
        }
        let mut paths = Map::new();
        let mut symbols: Map<NodeId, Set<String>> = Map::new();
        for (path, ops) in &map.ops {
            let ids: Set<_> = ops.iter().filter(|id| nodes.contains_key(*id)).cloned().collect();
            for id in &ids {
                symbols.entry(id.clone()).or_default().insert(path.clone());
            }
            if !ids.is_empty() {
                paths.insert(path.clone(), ids);
            }
        }
        let mut sites: Map<NodeId, Set<String>> = Map::new();
        for (name, t) in &map.tables {
            let mut add = |path: String, r: &InputRef| {
                if map.unresolved.contains(&path) {
                    return;
                }
                // A binding of a per-writer call names every writer's call. A
                // reader of it reads those calls, not the spread of them.
                for id in calls(map, &r.node).iter().filter(|id| nodes.contains_key(*id)) {
                    paths.entry(path.clone()).or_default().insert(id.clone());
                    sites.entry(id.clone()).or_default().insert(path.clone());
                }
            };
            add(name.clone(), &t.row);
            for (col, r) in &t.columns {
                add(format!("{name}.{col}"), r);
            }
        }
        Self { nodes, paths, sites, symbols }
    }

    fn select(&self, selector: &str) -> Set<NodeId> {
        if selector == "*" {
            return self
                .nodes
                .values()
                .filter(|n| matches!(n.kind, OpKind::Compute { .. }))
                .map(|n| n.id.clone())
                .collect();
        }
        if !selector.contains(['*', '?']) {
            return self.paths.get(selector).cloned().unwrap_or_default();
        }
        self.paths
            .iter()
            .filter(|(p, _)| matches_path(selector, p))
            .flat_map(|(_, ids)| ids.iter().cloned())
            .collect()
    }

    fn previous(&self, node: &NodeId, old: &Scope<'_>, candidates: &Set<NodeId>) -> Option<NodeId> {
        if candidates.contains(node) {
            return Some(node.clone());
        }
        let mut paired = Set::new();
        for site in self.sites.get(node).into_iter().flatten() {
            if let Some(ids) = old.paths.get(site) {
                paired.extend(ids.intersection(candidates).cloned());
            }
        }
        if paired.is_empty() {
            for symbol in self.symbols.get(node).into_iter().flatten() {
                if let Some(ids) = old.paths.get(symbol) {
                    paired.extend(ids.intersection(candidates).cloned());
                }
            }
        }
        let same_call = paired.iter().filter(|other| old.nodes[other].inputs == self.nodes[node].inputs);
        let same = same_call.cloned().collect::<Set<_>>();
        let mut choices = if !same.is_empty() { same.iter() } else { paired.iter() };
        let first = choices.next()?;
        choices.all(|id| old.nodes[id].op_hash == old.nodes[first].op_hash).then(|| first.clone())
    }
}

/// The calls behind `node`: itself, or each writer's call when it is the
/// spread of a row-local call's results.
fn calls<'a>(map: &'a SourceMap, node: &'a NodeId) -> &'a [NodeId] {
    map.spreads.get(node).map_or(std::slice::from_ref(node), Vec::as_slice)
}

fn matches_path(pattern: &str, path: &str) -> bool {
    let (mut rest, mut value) = (pattern, path);
    let mut star = None;
    while !value.is_empty() {
        if let Some(next) = rest.strip_prefix('*') {
            rest = next;
            star = Some((rest, value));
            continue;
        }
        let ch = value.chars().next().unwrap();
        if let Some(next) = rest.strip_prefix('?').or_else(|| rest.strip_prefix(ch)) {
            rest = next;
            value = &value[ch.len_utf8()..];
        } else if let Some((retry, prior)) = star {
            let Some(ch) = prior.chars().next() else { return false };
            rest = retry;
            value = &prior[ch.len_utf8()..];
            star = Some((rest, value));
        } else {
            return false;
        }
    }
    rest.trim_matches('*').is_empty()
}

fn compatible_call(node: &OpNode, prior: &OpNode) -> bool {
    let OpKind::Compute { shape, call, .. } = &node.kind else { return false };
    let OpKind::Compute { shape: old_shape, call: old, .. } = &prior.kind else { return false };
    if shape != old_shape
        || call.scope != old.scope
        || call.order != old.order
        || call.output != old.output
        || node.outputs.keys().ne(prior.outputs.keys())
    {
        return false;
    }
    let same_delivery = |a, b| match (a, b) {
        (Some(d1), Some(d2)) if d1 == d2 => true,
        (Some(tl_graph::Delivery::Row), Some(tl_graph::Delivery::Batch))
        | (Some(tl_graph::Delivery::Batch), Some(tl_graph::Delivery::Row)) => {
            call.scope == tl_graph::InvocationScope::Row
        }
        _ => a == b,
    };
    let mut slots = node.inputs.keys().chain(prior.inputs.keys());
    if !slots.all(|slot| same_delivery(node.input_delivery(slot), prior.input_delivery(slot))) {
        return false;
    }
    call.key.len() == old.key.len()
        && call.key.iter().zip(&old.key).all(|(key, previous)| {
            node.outputs.iter().all(|(port, schema)| {
                let Some(index) = schema.iter().position(|f| f.name == *key) else { return false };
                prior.outputs.get(port).and_then(|s| s.get(index)).is_some_and(|f| f.name == *previous)
            })
        })
}

/// A predicate selects each parent invocation through the rows it emitted
/// (docs/runtime.md, "Cache programs"). Name the producers that keep no
/// such mapping: their rows can only be refreshed as a whole table.
fn unsliceable(node: &OpNode) -> Option<&'static str> {
    use tl_graph::InputSpec;
    match &node.kind {
        _ if node.one_row_scope() || node.stream_driver() == Some("row") => None,
        OpKind::Input(InputSpec::Inline(_)) => None,
        OpKind::Loop { .. } => Some("a loop"),
        OpKind::Compute { .. } if !node.actors.is_empty() => Some("an actor call"),
        OpKind::Compute { shape: ComputeShape::ManyToMany, .. } => {
            Some("a grouped many-to-many call, such as a per-key dedup")
        }
        OpKind::Compute { shape: ComputeShape::Reduce, .. } if node.outputs.len() == 1 => {
            Some("a reduction over keyed, windowed or ranked groups (`group by`, `cogroup by`)")
        }
        OpKind::Compute { .. } if node.outputs.len() > 1 => Some("a call with several output tables"),
        OpKind::Compute { .. } => Some("a source call"),
        OpKind::Sql(_) => Some("a SQL query"),
        OpKind::Union => Some("a union"),
        OpKind::Input(_) => Some("a stored input or file"),
    }
}

fn keep(
    now: &Scope<'_>,
    old: Option<&Scope<'_>>,
    selector: &str,
    undo: bool,
    out: &mut Vec<CacheRule>,
) -> Result<()> {
    if selector != "*" {
        let (path, name) =
            selector.rsplit_once(':').ok_or_else(|| error("expected op path or table path"))?;
        repo_path(path)?;
        if name.is_empty() {
            return Err(error("missing operation name"));
        }
    }
    let wildcard = selector.contains(['*', '?']);
    let mut wanted = now.select(selector);
    let prior = old.map(|o| o.select(selector)).unwrap_or_default();
    if undo && let Some(base) = old {
        // An op might have moved since the KEEP. Match its old location to
        // current call sites, still restricted to the requested target closure.
        for id in &prior {
            for path in base.sites.get(id).into_iter().flatten() {
                wanted.extend(now.paths.get(path).into_iter().flatten().cloned());
            }
        }
    }
    if wanted.is_empty() && !wildcard {
        return Err(error(format!("no match inside selected targets: {selector}")));
    }
    let mut hashes = Set::new();
    for id in wanted {
        let node = now.nodes[&id];
        let paired = old.and_then(|base| {
            // A renamed call site may still have a unique operation symbol
            // and the same ordered inputs in the archived compilation.
            if prior.is_empty() && !wildcard && !undo {
                let candidates = now
                    .symbols
                    .get(&id)?
                    .iter()
                    .filter_map(|s| base.paths.get(s))
                    .flat_map(|ids| ids.iter().cloned())
                    .collect();
                return now.previous(&id, base, &candidates);
            }
            now.previous(&id, base, &prior)
        });
        if undo {
            hashes.insert(node.op_hash.clone());
            if let (Some(base), Some(other)) = (old, paired) {
                hashes.insert(base.nodes[&other].op_hash.clone());
            }
        } else {
            if !wildcard
                && !matches!(
                    node.kind,
                    OpKind::Compute {
                        shape: ComputeShape::Map1To1
                            | ComputeShape::Source
                            | ComputeShape::Once
                            | ComputeShape::Expand1ToN
                            | ComputeShape::ManyToMany,
                        ..
                    }
                )
            {
                return Err(error(format!("KEEP requires a compatible compute op: {selector}")));
            }
            let compatible =
                paired.as_ref().filter(|id| old.is_some_and(|base| compatible_call(node, base.nodes[id])));
            let base = match compatible {
                Some(other) => other.clone(),
                None if wildcard => NodeId::default(), // apply_keep reports the skipped operation
                None if paired.is_some() => {
                    return Err(error(format!("incompatible KEEP shape for {selector}")));
                }
                None => return Err(error(format!("no unambiguous base call for {selector}"))),
            };
            if !wildcard || old.is_none_or(|o| o.nodes.get(&base).is_none_or(|n| n.op_hash != node.op_hash)) {
                out.push(CacheRule::Keep { node: id, base, wildcard });
            }
        }
    }
    out.extend(hashes.into_iter().map(CacheRule::Unkeep));
    Ok(())
}

pub(crate) fn cache_rules(
    src: &str,
    graph: &DesiredGraph,
    map: &SourceMap,
    base: Option<(&DesiredGraph, &SourceMap)>,
    targets: &[TargetPort],
    origins: &mut Set<String>,
) -> Result<Vec<CacheRule>> {
    let statements = statements::split(src)?;
    let ids: Set<_> = crate::planning::closure(graph, targets)?.into_iter().collect();
    let mut out = vec![];
    let mut scopes = None;
    for statement in statements {
        match statement {
            Statement::Keep { undo, selectors } => {
                let (now, old) = scopes.get_or_insert_with(|| {
                    (Scope::new(graph, map, &ids), base.map(|(g, m)| Scope::new(g, m, g.nodes.keys())))
                });
                for selector in selectors {
                    keep(now, old.as_ref(), selector, undo, &mut out)?;
                }
            }
            Statement::Refresh { target: "*", .. } => out.push(CacheRule::UnrefreshAll),
            Statement::Refresh { undo, target, predicate } => {
                // A computed column of a historical table is found with its rows,
                // which no code produces.
                let whole = map.tables.contains_key(target);
                let own: Vec<_> = map.target(target).into_iter().flatten().collect();
                let matches: Set<_> = named(graph, map, target, origins)?
                    .into_iter()
                    .filter(|t| whole || own.contains(t))
                    .flat_map(|t| calls(map, &t.node).iter().map(|id| (id.clone(), t.port.clone())))
                    .filter(|(id, _)| ids.contains(id))
                    .collect();
                if matches.is_empty() {
                    return Err(error(format!("{target} is outside the selected targets")));
                }
                for (node, port) in matches {
                    if !undo
                        && let Some(OpKind::Input(tl_graph::InputSpec::Editable)) =
                            graph.nodes.get(&node).map(|n| &n.kind)
                    {
                        return Err(error(format!(
                            "cannot refresh {target}: its rows come from an external table, \
                             not from code; name a computed column instead"
                        )));
                    }
                    if predicate.is_some()
                        && let Some(producer) = graph.nodes.get(&node).and_then(unsliceable)
                    {
                        let verb = if undo { "UNREFRESH" } else { "REFRESH" };
                        return Err(error(format!(
                            "cannot slice {target} with WHERE: it is produced by {producer}; \
                             {verb} the whole table instead ({verb} {target})"
                        )));
                    }
                    let sql = predicate.map(str::to_owned);
                    out.push(if let (Some(port), Some(predicate)) = (port, predicate) {
                        CacheRule::Port {
                            node,
                            port,
                            predicate: predicate.into(),
                            fields: Default::default(),
                            undo,
                        }
                    } else if undo {
                        CacheRule::Unrefresh(node, sql)
                    } else {
                        CacheRule::Refresh(node, sql)
                    });
                }
            }
        }
    }
    Ok(out)
}
