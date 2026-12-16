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
                if nodes.contains_key(&r.node) {
                    paths.entry(path.clone()).or_default().insert(r.node.clone());
                    sites.entry(r.node.clone()).or_default().insert(path);
                }
            };
            add(name.clone(), &t.row);
            if t.row.port.is_none()
                && let Some(n) = nodes.get(&t.row.node)
            {
                for port in n.outputs.keys().filter(|p| !p.is_empty()) {
                    add(format!("{name}[{port}]"), &t.row);
                }
            }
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
        let paired = old.and_then(|base| now.previous(&id, base, &prior));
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
                            | ComputeShape::Expand1ToN
                            | ComputeShape::ManyToMany,
                        ..
                    }
                )
            {
                return Err(error(format!("KEEP requires a compatible compute op: {selector}")));
            }
            let compatible = paired.as_ref().filter(|id| {
                old.is_some_and(|base| {
                    matches!(
                        (&node.kind,&base.nodes[id].kind),
                        (OpKind::Compute{shape:a,..}, OpKind::Compute{shape:b,..}) if a==b
                    )
                })
            });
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

pub fn cache_rules(
    src: &str,
    graph: &DesiredGraph,
    map: &SourceMap,
    base: Option<(&DesiredGraph, &SourceMap)>,
    targets: &[TargetPort],
) -> Result<Vec<CacheRule>> {
    let ids = crate::planning::closure(graph, targets)?;
    let now = Scope::new(graph, map, &ids);
    let old = base.map(|(g, m)| Scope::new(g, m, g.nodes.keys()));
    let mut out = vec![];
    for statement in statements::split(src)? {
        match statement {
            Statement::Keep { undo, selectors } => {
                for selector in selectors {
                    keep(&now, old.as_ref(), selector, undo, &mut out)?;
                }
            }
            Statement::Refresh { undo, target, predicate } => {
                let matches = if target == "*" {
                    ids.iter().cloned().collect::<Set<_>>()
                } else {
                    named(graph, map, target)?
                        .into_iter()
                        .map(|t| t.node)
                        .filter(|n| now.nodes.contains_key(n))
                        .collect()
                };
                if matches.is_empty() {
                    return Err(error(format!("{target} is outside the selected targets")));
                }
                for node in matches {
                    let sql = predicate.map(str::to_owned);
                    out.push(if undo {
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
