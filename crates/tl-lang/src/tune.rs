//! Merge operational hints only after semantic hashes and call-site bindings exist.
use super::{
    ActorId, Compiler, DesiredGraph, Index, InputSpec, Item, Map, Modules, NodeId, OpKind, OpNode,
    PersistMode, Result, Set, TuneHints, invalid, key, split,
};
use serde_json::Value;
use tl_graph::InvocationScope;
mod persist;
pub(crate) use persist::{DurableUse, Persistence};
mod rules;
pub(crate) use rules::Rule;
use rules::decide;

pub struct Site {
    pub file: String,
    pub op: String,
    pub edge: String,
    pub node: NodeId,
    pub actor: Option<ActorId>,
    pub persist: PersistMode,
    pub parent: Option<usize>,
    /// A row-local call over a spread: the index of the result spread's
    /// site, on that site itself and on each per-writer call site.
    pub spread: Option<usize>,
}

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
            // Worker hints belong to the per-writer calls of a distributed op.
            if site.spread == Some(index) && name != "persist" {
                continue;
            }
            validate_target(name, value, kind)?;
            match (name.as_str(), &site.actor) {
                ("persist", _) => add(Target::Persistence(index)),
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
        // Resolve each site's persistence (tune overrides inline prefix), then
        // merge shared nodes by `.max()` (`Ephemeral < Auto < Stored < Disk`).
        let mut tuned = Vec::with_capacity(self.sites.len());
        let mut own_mode = Vec::with_capacity(self.sites.len());
        for (i, site) in self.sites.iter().enumerate() {
            let override_mode = resolved
                .get(&Target::Persistence(i))
                .and_then(|h| h.get("persist"))
                .map(|v| PersistMode::from_name(v).expect("validated persist mode"));
            tuned.push(override_mode.is_some());
            own_mode.push(override_mode.unwrap_or(site.persist));
        }
        let mut requested = Map::<NodeId, PersistMode>::new();
        for (i, site) in self.sites.iter().enumerate() {
            let mode = if !tuned[i]
                && site.persist == PersistMode::Auto
                && site.parent.is_some_and(|p| !own_mode[p].durable())
            {
                PersistMode::Ephemeral
            } else {
                own_mode[i]
            };
            let entry = requested.entry(site.node.clone()).or_insert(mode);
            *entry = (*entry).max(mode);
        }
        // A view of a writer holds that writer's values. It is no more
        // durable than they are, or than the spread it stands in for.
        for (id, spreads) in &self.views {
            let temp = |id: &NodeId| requested.get(id) == Some(&PersistMode::Ephemeral);
            let inputs = self.graph.nodes.get(id).into_iter().flat_map(|view| view.inputs.values());
            if spreads.iter().all(temp) || inputs.into_iter().any(|r| temp(&r.node)) {
                requested.insert(id.clone(), PersistMode::Ephemeral);
            }
        }
        apply(&mut self.graph, &resolved, &requested)?;
        self.sync_source_map(&own_mode);
        self.validate_durability()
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
        if hits.is_empty() {
            let direct = self.persist.table_site.get(&rule.target).copied().or_else(|| {
                local.rsplit_once('.').and_then(|(name, col)| {
                    self.persist.col_site.get(&(key(file, name), col.to_owned())).copied()
                })
            });
            if let Some(i) = direct {
                hits.push((i, 2, &self.sites[i]));
            } else if let Some(input) = edge.or(table) {
                hits.extend(
                    self.sites
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| s.node == input.node)
                        .map(|(i, s)| (i, 2, s)),
                );
            }
        }
        // A rule that reaches a distributed op only through its result
        // spread, such as an alias, applies to the per-writer calls too.
        let writers: Vec<_> = hits
            .iter()
            .filter(|(i, _, site)| site.spread == Some(*i))
            .flat_map(|&(i, level, _)| {
                self.sites
                    .iter()
                    .enumerate()
                    .filter(move |(j, s)| s.spread == Some(i) && *j != i)
                    .map(move |(j, s)| (j, level, s))
            })
            .collect();
        for hit in writers {
            if !hits.iter().any(|(i, ..)| *i == hit.0) {
                hits.push(hit);
            }
        }
        hits
    }
}

/// Upper bounds keep reservations within `tl_job::Capacity`: CPU and GPU
/// shares are stored in thousandths, sizes in bytes.
const MAX_UNITS: f64 = 4096.0;
const MAX_BYTES: f64 = (1u64 << 50) as f64;

fn value_for(key: &str, value: &Value) -> Result<String> {
    let number = value.as_f64().filter(|n| n.is_finite());
    let valid = match key {
        "profile" => value.as_str().is_some_and(|s| !s.trim().is_empty()),
        "timeout" => value.as_f64().is_some_and(|n| n.is_finite() && n > 0.0),
        // A positive CPU share must still reserve at least one thousandth.
        "cpu" => number.is_some_and(|n| (0.0005..=MAX_UNITS).contains(&n)),
        "gpus" => number.is_some_and(|n| n == 0.0 || (0.0005..=MAX_UNITS).contains(&n)),
        "ram" | "disk" => number.is_some_and(|n| (0.5..=MAX_BYTES).contains(&n)),
        "vram" => number.is_some_and(|n| (0.0..=MAX_BYTES).contains(&n)),
        "batch" | "concurrency" | "retries" | "replicas" | "keep_checkpoints" => {
            value.as_u64().is_some_and(|n| n > 0 && u32::try_from(n).is_ok())
        }
        "persist" => value.as_str().and_then(PersistMode::from_name).is_some(),
        "cost_per_1k_rows" => value.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0),
        _ => return Err(invalid(format!("unknown tune key {key}"))),
    };
    if !valid {
        return Err(invalid(format!("invalid tune {key} = {value}")));
    }
    Ok(match (key, number) {
        ("ram" | "disk" | "vram", Some(bytes)) => (bytes.round() as u64).to_string(),
        ("cpu" | "gpus", Some(share)) => {
            serde_json::Number::from_f64(share).map_or_else(|| value.to_string(), |n| n.to_string())
        }
        _ => value.as_str().map_or_else(|| value.to_string(), str::to_owned),
    })
}

fn validate_target(key: &str, value: &str, kind: &OpKind) -> Result<()> {
    let ok = match key {
        "replicas" => matches!(kind, OpKind::Compute { .. }),
        "batch" => matches!(kind, OpKind::Compute { call, .. } if call.vectorized()),
        "keep_checkpoints" => matches!(kind, OpKind::Loop { .. }),
        "persist" if value == "temp" => !matches!(kind, OpKind::Input(InputSpec::Editable)),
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

fn apply(
    graph: &mut DesiredGraph,
    hints: &Map<Target, TuneHints>,
    requested: &Map<NodeId, PersistMode>,
) -> Result<()> {
    for (id, actor) in &mut graph.actors {
        if let Some(h) = hints.get(&Target::Actor(id.clone())) {
            actor.hints.extend(h.clone());
        }
    }
    for (id, node) in &mut graph.nodes {
        if let Some(&mode) = requested.get(id) {
            node.persist = mode;
            if matches!(mode, PersistMode::Stored | PersistMode::Disk) {
                node.hints.insert("persist".into(), mode.as_str().into());
            } else {
                node.hints.remove("persist");
            }
        }
        if let Some(h) = hints.get(&Target::Node(id.clone())) {
            node.hints.extend(h.clone());
        }
        match &mut node.kind {
            OpKind::Loop { body, .. } => apply(body, hints, requested)?,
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
