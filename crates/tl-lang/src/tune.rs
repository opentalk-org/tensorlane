//! Merge operational hints only after semantic hashes and call-site bindings exist.
use super::{
    ActorId, Compiler, ComputeShape, DesiredGraph, Index, Item, Map, Modules, NodeId, OpKind, OpNode,
    PersistMode, Result, Set, Site, TuneHints, invalid, key, split,
};
use serde_json::Value;
use tl_graph::InvocationScope;
mod rules;
pub(crate) use rules::Rule;
use rules::decide;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Node(NodeId),
    Actor(ActorId),
    Persistence(usize),
}

type Authors = Map<String, (u8, String)>;
type Rules = Map<(Target, String), Authors>;

impl Rule {
    fn collect(&self, rules: &mut Rules, level: u8, index: usize, site: &Site, kind: &OpKind) -> Result<()> {
        for (name, value) in &self.hints {
            let mut add = |target| {
                self.add(rules.entry((target, name.clone())).or_default(), level, value);
            };
            // Window sizing has already been resolved before computing lineage.
            if name == "batch"
                && matches!(kind, OpKind::Compute { call, .. } if matches!(call.scope, InvocationScope::Window { .. }))
            {
                continue;
            }
            validate_target(name, value, kind)?;
            match (name.as_str(), &site.actor) {
                ("store", _) => add(Target::Persistence(index)),
                ("batch", _) | (_, None) => add(Target::Node(site.node.clone())),
                ("replicas", Some(id)) => add(Target::Actor(id.clone())),
                (_, Some(id)) => {
                    add(Target::Node(site.node.clone()));
                    add(Target::Actor(id.clone()));
                }
            }
        }
        Ok(())
    }
}

impl Compiler<'_> {
    pub fn tune(&mut self) -> Result<()> {
        let mut rules = Rules::new();
        for rule in &self.rules {
            let hits = self.select(rule);
            if hits.is_empty() {
                return Err(invalid(format!("{}: unresolved tune target {}", rule.author, rule.target)));
            }
            for (i, level, site) in hits {
                let node = find(&self.graph, &site.node)
                    .ok_or_else(|| invalid(format!("missing graph for tune {}", rule.target)))?;
                rule.collect(&mut rules, level, i, site, &node.kind)?;
            }
        }
        let mut resolved = Map::<Target, TuneHints>::new();
        for ((target, name), authors) in rules {
            let value = decide(&self.idx, &authors, &name)?;
            resolved.entry(target).or_default().insert(name, value);
        }
        for (node, width) in &self.batch_limits {
            resolved
                .entry(Target::Node(node.clone()))
                .or_default()
                .entry("batch".into())
                .or_insert_with(|| width.to_string());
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
        apply(&mut self.graph, &resolved)
    }

    fn temp_site(&self, site: &Site) -> bool {
        if let Some(t) = self.map.tables.get(&key(&site.file, &site.edge)) {
            return t.ephemeral;
        }
        site.edge.rsplit_once('.').is_some_and(|(table, col)| {
            self.map.tables.get(&key(&site.file, table)).is_some_and(|t| t.ephemeral || t.temp.contains(col))
        })
    }

    fn select(&self, rule: &Rule) -> Vec<(usize, u8, &Site)> {
        let mut hits = vec![];
        let (file, local) = split(&rule.target);
        for (i, site) in self.sites.iter().enumerate() {
            if let Some(level) = rule.level(&self.idx, &site.file, &site.op) {
                hits.push((i, level, site));
            } else if site.file == file && site.edge == local {
                hits.push((i, 2, site));
            }
        }
        // Macro results and aliases may expose an edge under a name that the
        // original call site never saw. Tuple outputs likewise share a node.
        let table = self.map.tables.get(&rule.target).map(|p| &p.row);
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
        "batch" | "concurrency" | "retries" | "replicas" | "keep_checkpoints" => {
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

fn validate_target(key: &str, value: &str, kind: &OpKind) -> Result<()> {
    let ok = match key {
        "replicas" => matches!(kind, OpKind::Compute { .. }),
        "batch" => matches!(kind, OpKind::Compute { call, .. } if call.vectorized()),
        "keep_checkpoints" => matches!(kind, OpKind::Loop { .. }),
        "store" if value == "auto" => matches!(kind, OpKind::Compute { shape: ComputeShape::Map1To1, .. }),
        _ => true,
    };
    if ok { Ok(()) } else { Err(invalid(format!("incompatible tune target for {key}"))) }
}

fn find<'a>(graph: &'a DesiredGraph, id: &NodeId) -> Option<&'a OpNode> {
    graph.nodes.get(id).or_else(|| {
        graph.nodes.values().find_map(|node| match &node.kind {
            OpKind::Loop { body, .. } => find(body, id),
            _ => None,
        })
    })
}

fn apply(graph: &mut DesiredGraph, hints: &Map<Target, TuneHints>) -> Result<()> {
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
        match &mut node.kind {
            OpKind::Loop { body, .. } => apply(body, hints)?,
            OpKind::Compute { call, .. } if call.vectorized() && !node.hints.contains_key("batch") => {
                return Err(invalid(format!(
                    "{} requires @batch<=N or tune {{ batch = N }} for vectorized row inputs",
                    call.symbol
                )));
            }
            _ => (),
        }
    }
    Ok(())
}
