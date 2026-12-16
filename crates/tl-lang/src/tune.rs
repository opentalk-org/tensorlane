//! Merge operational hints only after semantic hashes and call-site bindings exist.
use super::{
    ActorId, Compiler, ComputeShape, DesiredGraph, Index, Item, Map, Modules, NodeId, OpKind, OpNode,
    PersistMode, Result, Set, Site, TuneHints, invalid, key, split,
};
use serde_json::Value;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Node(NodeId),
    Actor(ActorId),
    Persistence(usize),
}

type Authors = Map<String, (u8, String)>;
type Rules = Map<(Target, String), Authors>;

impl Compiler<'_> {
    pub fn tune(&mut self, modules: &Modules) -> Result<()> {
        let mut rules = Rules::new();
        for (author, items) in modules {
            for item in items {
                let Item::Tune(targets, pairs) = item else { continue };
                let mut hints = TuneHints::new();
                for (key, expr) in pairs {
                    let value = self
                        .literal(author, expr)
                        .map_err(|e| invalid(format!("{author}: tune {key} requires a constant: {e}")))?;
                    hints.insert(key.clone(), value_for(key, &value)?);
                }
                if hints.is_empty() {
                    return Err(invalid("empty tune statement"));
                }
                for selector in targets {
                    for (file, local) in scopes(&self.idx, author, selector)? {
                        if self
                            .idx
                            .readonly
                            .iter()
                            .any(|prefix| file.starts_with(prefix) && !author.starts_with(prefix))
                        {
                            return Err(invalid(format!("read-only tune target {selector}")));
                        }
                        let hits = self.select(&file, &local);
                        if hits.is_empty() {
                            return Err(invalid(format!("{author}: unresolved tune target {selector}")));
                        }
                        for (i, level, site) in hits {
                            let node_id = &site.node;
                            let actor = &site.actor;
                            let node = find(&self.graph, node_id)
                                .ok_or_else(|| invalid(format!("missing graph for tune {selector}")))?;
                            let priority = level + if file == *author { 0 } else { 3 };
                            for (name, value) in &hints {
                                validate_target(name, value, &node.kind, actor.is_some())?;
                                let mut add = |target| {
                                    let authors = rules.entry((target, name.clone())).or_default();
                                    if authors.get(author).is_none_or(|(rank, _)| priority >= *rank) {
                                        authors.insert(author.clone(), (priority, value.clone()));
                                    }
                                };
                                if name == "store" {
                                    add(Target::Persistence(i));
                                    continue;
                                }
                                if name != "replicas" {
                                    add(Target::Node(node_id.clone()));
                                }
                                if let Some(id) = actor {
                                    add(Target::Actor(id.clone()));
                                }
                            }
                        }
                    }
                }
            }
        }
        let mut resolved = Map::<Target, TuneHints>::new();
        for ((target, name), authors) in rules {
            let value = decide(&self.idx, &authors, &name)?;
            resolved.entry(target).or_default().insert(name, value);
        }
        // Merge physical persistence demands only after resolving each distinct
        // call. An untuned stored caller must still be able to read a shared node.
        let mut requested = Map::<NodeId, PersistMode>::new();
        let mut changed = Set::new();
        for (i, site) in self.sites.iter().enumerate() {
            let hint = resolved.get(&Target::Persistence(i));
            let mode = if self.temp_site(site) {
                PersistMode::Ephemeral
            } else if hint.is_some_and(|h| h["store"] == "auto") {
                PersistMode::Auto
            } else {
                PersistMode::Stored
            };
            if hint.is_some() {
                changed.insert(site.node.clone());
            }
            let entry = requested.entry(site.node.clone()).or_insert(mode);
            *entry = (*entry).max(mode);
        }
        for id in changed {
            if requested[&id] == PersistMode::Auto {
                resolved.entry(Target::Node(id)).or_default().insert("store".into(), "auto".into());
            }
        }
        apply(&mut self.graph, &resolved);
        Ok(())
    }

    fn temp_site(&self, site: &Site) -> bool {
        if let Some(t) = self.map.tables.get(&key(&site.file, &site.edge)) {
            return t.ephemeral;
        }
        site.edge.rsplit_once('.').is_some_and(|(table, col)| {
            self.map.tables.get(&key(&site.file, table)).is_some_and(|t| t.ephemeral || t.temp.contains(col))
        })
    }

    fn select(&self, file: &str, local: &str) -> Vec<(usize, u8, &Site)> {
        let mut hits = vec![];
        let symbol = key(file, local);
        for (i, site) in self.sites.iter().enumerate() {
            let rank = if local == "*" && site.file == file && !site.op.is_empty() {
                0
            } else if !site.op.is_empty()
                && ((site.file == file && site.op == local)
                    || self.idx.resolve(&site.file, &site.op) == symbol)
            {
                1
            } else if site.file == file && site.edge == local {
                2
            } else {
                continue;
            };
            hits.push((i, rank, site));
        }
        // Macro results and aliases may expose an edge under a name that the
        // original call site never saw. Tuple outputs likewise share a node.
        let table = self.map.tables.get(&symbol).map(|p| &p.row);
        let edge = local
            .rsplit_once('.')
            .and_then(|(name, col)| self.map.tables.get(&key(file, name))?.columns.get(col));
        if hits.is_empty()
            && let Some(input) = edge.or(table)
        {
            hits.extend(
                self.sites.iter().enumerate().filter(|(_, s)| s.node == input.node).map(|(i, s)| (i, 2, s)),
            );
        }
        hits
    }
}

fn value_for(key: &str, value: &Value) -> Result<String> {
    let valid = match key {
        "profile" => value.as_str().is_some_and(|s| !s.trim().is_empty()),
        "timeout" => value.as_f64().is_some_and(|n| n.is_finite() && n > 0.0),
        "memory" => value.as_u64().is_some_and(|n| n > 0),
        "batch_size" | "concurrency" | "retries" | "replicas" | "keep_checkpoints" => {
            value.as_u64().is_some_and(|n| n > 0 && u32::try_from(n).is_ok())
        }
        "disk_cache" => matches!(value.as_str(), Some("auto" | "pin" | "off")),
        "store" => value == "auto" || value.as_bool() == Some(true),
        "cost_per_1k_rows" => value.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0),
        _ => return Err(invalid(format!("unknown tune key {key}"))),
    };
    if !valid {
        return Err(invalid(format!("invalid tune {key} = {value}")));
    }
    Ok(value.as_str().map_or_else(|| value.to_string(), str::to_owned))
}

fn validate_target(key: &str, value: &str, kind: &OpKind, actor: bool) -> Result<()> {
    let ok = match key {
        "replicas" => actor,
        "keep_checkpoints" => matches!(kind, OpKind::Loop { .. }),
        "store" if value == "auto" => matches!(kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. }),
        _ => true,
    };
    if ok { Ok(()) } else { Err(invalid(format!("incompatible tune target for {key}"))) }
}

fn scopes(idx: &Index, file: &str, selector: &str) -> Result<Set<(String, String)>> {
    let mut pending = vec![(file.to_owned(), selector.to_owned())];
    let mut seen = Set::new();
    let mut found = Set::new();
    while let Some((file, local)) = pending.pop() {
        if !seen.insert((file.clone(), local.clone())) {
            continue;
        }
        let mut imported = false;
        if local != "*" {
            let parts = local.split('.').collect::<Vec<_>>();
            for (ns, source) in idx.imported.get(&file).into_iter().flatten() {
                if ns.starts_with(':') {
                    continue;
                }
                let n = ns.split('.').count();
                if parts.len() < n
                    || !ns.split('.').zip(&parts).all(|(item, pattern)| *pattern == "*" || item == *pattern)
                {
                    continue;
                }
                let tail = if parts.len() > n {
                    parts[n..].join(".")
                } else if local.ends_with(".*") {
                    "*".into()
                } else {
                    continue;
                };
                pending.push((source.clone(), tail));
                imported = true;
            }
        }
        if !imported {
            let symbol = idx.resolve(&file, &local);
            let (origin, name) = split(&symbol);
            found.insert((origin.into(), name.into()));
        }
    }
    if found.is_empty() {
        return Err(invalid(format!("unresolved tune target {selector}")));
    }
    Ok(found)
}

fn imports(idx: &Index, author: &str, child: &str) -> bool {
    let mut stack = vec![author];
    let mut seen = Set::new();
    while let Some(file) = stack.pop() {
        if !seen.insert(file) {
            continue;
        }
        if file == child {
            return true;
        }
        if let Some(edges) = idx.imported.get(file) {
            stack.extend(edges.values().map(String::as_str));
        }
    }
    false
}

fn decide(idx: &Index, authors: &Authors, key: &str) -> Result<String> {
    // Resolve only after all callers have contributed. A common outer caller
    // can disambiguate sibling overrides independently for each hint key.
    let mut winner = None;
    for (author, (_, value)) in authors {
        if authors
            .keys()
            .any(|other| other != author && imports(idx, other, author) && !imports(idx, author, other))
        {
            continue;
        }
        if winner.is_some_and(|previous| previous != value) {
            return Err(invalid(format!(
                "conflicting tune {key}: {}",
                authors.keys().cloned().collect::<Vec<_>>().join(", ")
            )));
        }
        winner = Some(value);
    }
    winner.cloned().ok_or_else(|| invalid("cyclic tune overrides"))
}

fn find<'a>(graph: &'a DesiredGraph, id: &NodeId) -> Option<&'a OpNode> {
    graph.nodes.get(id).or_else(|| {
        graph.nodes.values().find_map(|node| match &node.kind {
            OpKind::Loop { body, .. } => find(body, id),
            _ => None,
        })
    })
}

fn apply(graph: &mut DesiredGraph, hints: &Map<Target, TuneHints>) {
    for (id, actor) in &mut graph.actors {
        if let Some(h) = hints.get(&Target::Actor(id.clone())) {
            actor.hints.extend(h.clone());
        }
    }
    for (id, node) in &mut graph.nodes {
        if let Some(h) = hints.get(&Target::Node(id.clone())) {
            if h.get("store").is_some_and(|v| v == "auto") && node.persist == PersistMode::Stored {
                node.persist = PersistMode::Auto;
            }
            node.hints.extend(h.clone());
        }
        if let OpKind::Loop { body, .. } = &mut node.kind {
            apply(body, hints);
        }
    }
}
