//! Two-step, deterministic planning. No catalog, I/O, clock, or async runtime.
use tl_core::*;
/// Traverse the selected ports iteratively. A generated chain can be much
/// deeper than the caller's stack. Feedback edges live inside the loop node.
pub fn closure(graph: &DesiredGraph, targets: &[TargetPort]) -> Result<Vec<NodeId>> {
    order(graph, targets, false)
}
pub(crate) fn order(graph: &DesiredGraph, targets: &[TargetPort], rewrite: bool) -> Result<Vec<NodeId>> {
    if targets.is_empty() {
        return Err(Error::Planning("an explicit target is required".into()));
    }
    let mut order = vec![];
    let mut pending = Vec::new();
    let mut open = Set::new();
    let mut done = Set::new();
    for t in targets {
        let n = graph.nodes.get(&t.node).ok_or_else(|| invalid("unknown target node"))?;
        if let Some(p) = &t.port
            && !n.outputs.contains_key(p)
        {
            return Err(invalid(format!("unknown port {p}")));
        }
        pending.push((&n.id, false));
    }
    while let Some((id, visited)) = pending.pop() {
        if done.contains(id) {
            continue;
        }
        if visited {
            open.remove(id);
            done.insert(id);
            order.push(id.clone());
        } else {
            if !open.insert(id) {
                return Err(invalid("cycle outside loop"));
            }
            let n = graph.nodes.get(id).ok_or_else(|| invalid("missing input node"))?;
            pending.push((id, true));
            pending.extend(
                n.inputs
                    .values()
                    .filter(|r| !rewrite || graph.nodes.contains_key(&r.node))
                    .map(|r| (&r.node, false)),
            );
            if rewrite
                && let OpKind::Input(InputSpec::Version { source, .. }) = &n.kind
                && graph.nodes.contains_key(&source.node)
            {
                pending.push((&source.node, false));
            }
        }
    }
    Ok(order)
}
pub fn resolve_commit(m: &CommitManifest) -> ResolvedGraph {
    ResolvedGraph { nodes: m.nodes.clone() }
}

#[derive(Default, Debug)]
pub struct ProbeSpec {
    pub units: Set<ArtifactId>,
    pub external: Set<NodeId>,
    pub versions: Map<NodeId, (TargetPort, String)>,
    pub nodes: Set<NodeId>,
}
#[derive(Default, Debug)]
pub struct ProbeResult {
    pub epoch: u64,
    pub evicted: Set<ArtifactId>,
    pub recovered: Map<NodeId, ResolvedNode>,
    pub hits: Map<NodeId, ResolvedNode>,
    pub versions: Map<NodeId, (CommitId, ResolvedNode)>,
}
pub type InputSnapshots = Map<NodeId, Vec<ChunkVersion>>;
#[derive(Default, Debug)]
pub struct Pricing {
    pub history: Map<Hash, TelemetrySnapshot>,
    pub cross_region: Vec<String>,
}
#[derive(Debug)]
pub struct DerivedKeys {
    imports: Set<NodeId>,
    req: PlanRequest,
    base: CommitManifest,
    order: Vec<NodeId>,
    keep: KeepMap,
    report: PlanReport,
}
mod targets;
pub use targets::*;
mod keys;
pub use keys::*;
mod work;
use work::*;

pub fn derive_keys(req: PlanRequest, base: &CommitManifest) -> Result<(DerivedKeys, ProbeSpec)> {
    derive_keys_with_imports(req, base, &Map::new())
}
/// Apply selected immutable imports after canonical identity resolution, so a
/// store boundary cannot change the producer or downstream lineage.
pub fn derive_keys_with_imports(
    mut req: PlanRequest,
    base: &CommitManifest,
    sources: &Map<NodeId, ResolvedNode>,
) -> Result<(DerivedKeys, ProbeSpec)> {
    let mut report = PlanReport::default();
    let keep = apply_keep(&req, base, &mut report)?;
    let (graph, ids) = canonicalize(&req.graph, &keep)?;
    req.graph = graph;
    for t in &mut req.targets {
        t.node = ids.get(&t.node).ok_or_else(|| invalid("unknown target"))?.clone();
    }
    for c in &mut req.cache {
        if let CacheRule::Refresh(n, _) | CacheRule::Unrefresh(n, _) = c {
            *n = ids.get(n).ok_or_else(|| invalid("unknown refresh target"))?.clone();
        }
    }
    let mut imports = Set::new();
    let mut base = base.clone();
    for (original, prior) in sources {
        let id = ids.get(original).ok_or_else(|| invalid("unknown dependency node"))?;
        let n = req.graph.nodes.get_mut(id).ok_or_else(|| invalid("missing dependency"))?;
        if req
            .cache
            .iter()
            .any(|rule| matches!(rule, CacheRule::Refresh(k,_)|CacheRule::Unrefresh(k,_) if k==id))
        {
            return Err(invalid("cannot refresh a read-only dependency"));
        }
        let mut data = prior.clone();
        let mut hashes = vec![id.0.clone()];
        for (port, schema) in &n.outputs {
            let table = data.tables.get(port).ok_or_else(|| invalid("incomplete dependency port"))?;
            if !can_widen(&table.schema, schema) {
                return Err(Error::Schema("incompatible dependency schema".into()));
            }
            hashes.extend([port.clone(), snapshot_hash(id, &table.chunks)]);
        }
        if !data.incomplete.is_empty() {
            return Err(invalid("incomplete dependency output"));
        }
        data.snapshot_hash = digest("import", hashes);
        n.kind = OpKind::Input(InputSpec::Editable);
        n.inputs.clear();
        n.actors.clear();
        imports.insert(id.clone());
        base.nodes.insert(id.clone(), data);
    }
    let order = closure(&req.graph, &req.targets)?;
    let mut probe = ProbeSpec { nodes: order.iter().cloned().collect(), ..Default::default() };
    for id in &order {
        let n = &req.graph.nodes[id];
        if req.follow && !supports_follow(n) {
            return Err(Error::Planning("non-incremental operation in follow".into()));
        }
        if matches!(n.kind, OpKind::Input(InputSpec::External { .. })) {
            probe.external.insert(id.clone());
        }
        if let OpKind::Input(InputSpec::Version { source, reference }) = &n.kind {
            probe.versions.insert(id.clone(), (source.clone(), reference.clone()));
            continue;
        }
        if let Some(old) = base.nodes.get(id) {
            if matches!(n.kind, OpKind::Input(InputSpec::Editable | InputSpec::External { .. }))
                && let Some(table) = old.tables.get("")
                && let Some(schema) = n.outputs.get("")
                && !schema.is_empty()
                && !can_widen(&table.schema, schema)
            {
                return Err(Error::Schema("incompatible input schema".into()));
            }
            probe.units.extend(old.ready.values().cloned());
            probe.units.extend(old.checkpoints.values().map(|cp| cp.state.clone()));
            for table in old.tables.values() {
                probe.units.extend(table.blob_refs.iter().cloned());
                for chunk in table.retained_chunks() {
                    probe.units.extend(chunk.mask.iter().cloned());
                    probe.units.extend(chunk.artifact.iter().cloned());
                    if let Some(o) = &chunk.overlay {
                        probe.units.extend([o.delta.clone(), o.mask.clone()])
                    }
                }
            }
        }
    }
    Ok((DerivedKeys { imports, req, base, order, keep, report }, probe))
}

mod versions;
pub use versions::snapshot_hash;

pub fn finalize_plan(
    mut d: DerivedKeys,
    probe: &ProbeResult,
    inputs: &InputSnapshots,
    pricing: &Pricing,
) -> Result<ExecutionPlan> {
    d.bind_versions(probe)?;
    let DerivedKeys { imports, req, base, order, keep, mut report } = d;
    let mut stages = vec![];
    let mut actors = Set::new();
    let mut graph = DesiredGraph::default();
    let mut resolved = ResolvedGraph::default();
    let mut blocked = Set::new();
    let mut dirty = Set::new();
    let mut appended = Set::new();
    let mut fingerprint = vec![
        base.id.clone(),
        probe.epoch.to_string(),
        format!("{:?}", (&req.targets, &req.branch, &req.from_ref, &req.cache, &req.retry, req.follow)),
    ];
    report.warnings.extend(pricing.cross_region.clone());
    report.est_usd = Some(0.0);
    report.est_worker_s = Some(0.0);
    for id in order {
        let node = &req.graph.nodes[&id];
        if let Some((commit, _)) = probe.versions.get(&id) {
            fingerprint.push(commit.clone());
        }
        graph.nodes.insert(id.clone(), node.clone());
        let refs = node.inputs.values().map(|r| &r.node).collect::<Set<_>>();
        let mut chunks = vec![];
        let snapshot = if imports.contains(&id) {
            let source = &base.nodes[&id];
            if unavailable(source, &probe.evicted) {
                return Err(Error::VersionGone(id.0.clone()));
            }
            source.snapshot_hash.clone()
        } else if matches!(node.kind, OpKind::Input(_)) {
            chunks = inputs
                .get(&id)
                .cloned()
                .or_else(|| base.nodes.get(&id)?.tables.get("").map(|t| t.chunks.clone()))
                .unwrap_or_default();
            if let OpKind::Input(InputSpec::Inline(rows)) = &node.kind {
                chunks =
                    vec![ChunkVersion { hash: id.0.clone(), rows: rows.len() as u64, ..Default::default() }];
            }
            snapshot_hash(&id, &chunks)
        } else {
            versions::dependencies(node, &resolved, &mut chunks)
        };
        let old = if imports.contains(&id) {
            base.nodes.get(&id)
        } else {
            probe.recovered.get(&id).or_else(|| base.nodes.get(&id)).or_else(|| probe.hits.get(&id))
        };
        let mut state = old.cloned().unwrap_or_default();
        let mut reasons = vec![];
        if let Some(prev) = old
            && let Some(table) = prev.tables.get("")
            && !table.chunks.is_empty()
            && chunks.len() > table.chunks.len()
            && matches!(node.kind, OpKind::Input(_))
            && snapshot_hash(&id, &table.chunks) == snapshot_hash(&id, &chunks[..table.chunks.len()])
        {
            appended.insert(id.clone());
        }
        let actor_ids = required_actors(node);
        for a in &actor_ids {
            let spec = req.graph.actors.get(a).ok_or_else(|| invalid("missing actor"))?;
            if !spec.deterministic {
                reasons.push(Reason::NonDeterministicActor);
            }
        }
        let generator_overlay = state.tables.values().any(|t| !t.base_children.is_empty());
        let mask = refresh(&req.cache, &id, generator_overlay);
        if !matches!(mask, MaskSpec::None) {
            reasons.push(Reason::RefreshSlice);
        }
        if refs.iter().any(|r| dirty.contains(*r) && !appended.contains(*r)) {
            reasons.push(Reason::UpstreamChanged);
        }
        if let Some(prev) = old {
            if prev.snapshot_hash != snapshot {
                reasons.push(Reason::NewInputChunks);
            }
            if !prev.incomplete.is_empty() {
                reasons.push(Reason::PriorFailures);
            }
            if unavailable(prev, &probe.evicted) {
                if generator_overlay
                    && matches!(&mask, MaskSpec::PushdownSql(actions)
                    if actions.iter().any(|a|matches!(a,SliceAction::Unrefresh(_))))
                {
                    return Err(Error::VersionGone(id.0.clone()));
                }
                reasons.push(Reason::Evicted);
            }
        } else if !base.nodes.is_empty() {
            reasons.push(if matches!(node.kind, OpKind::Compute { .. }) {
                Reason::OpCodeChanged
            } else {
                Reason::ArgsOrSqlChanged
            });
        }
        state.lineage_hash = id.0.clone();
        state.canonical_op_hash = canonical(&node.op_hash, &keep)?;
        state.snapshot_hash = snapshot;
        for (port, schema) in &node.outputs {
            let table = state.tables.entry(port.clone()).or_default();
            table.schema.clone_from(schema);
            if (!imports.contains(&id)
                && matches!(node.kind, OpKind::Input(_))
                && (old.is_none() || !reasons.is_empty()))
                || (old.is_none() && !changes_rows(node))
            {
                table.chunks.clone_from(&chunks);
            }
            if req.cache.iter().any(|r| matches!(r,CacheRule::Unrefresh(n,None) if n==&id)) {
                for c in &mut table.chunks {
                    if c.overlay.take().is_some() {
                        dirty.insert(id.clone());
                    }
                }
            }
        }
        if old.is_some() && reasons.is_empty() {
            state.state = NodePlanState::Cached;
            report.cached += 1;
        } else {
            dirty.insert(id.clone());
            let partial = !state.incomplete.is_empty();
            state.state = if partial {
                NodePlanState::Partial(reasons)
            } else if reasons.is_empty() {
                NodePlanState::New
            } else {
                NodePlanState::Stale(reasons)
            };
            let waiting = refs.into_iter().filter(|r| blocked.contains(*r)).cloned().collect::<Vec<_>>();
            if !waiting.is_empty() || changes_rows(node) {
                blocked.insert(id.clone());
            }
            let stage = stage_for(&req, node, &state, mask, chunks, waiting);
            estimate(&stage, node, pricing, &mut report);
            for a in actor_ids {
                if actors.insert(a.clone()) {
                    graph.actors.insert(a.clone(), req.graph.actors[&a].clone());
                    stages.push(StageWork { work: WorkKind::Actor(a), ..stage.clone() });
                }
            }
            stages.push(stage);
        }
        fingerprint.extend([
            id.0.clone(),
            node.op_hash.clone(),
            state.snapshot_hash.clone(),
            format!("{:?}", (&node.persist, &node.hints, &state.state, &node.outputs)),
            format!(
                "{:?}",
                required_actors(node).iter().map(|a| &req.graph.actors[a].hints).collect::<Vec<_>>()
            ),
        ]);
        resolved.nodes.insert(id, state);
    }
    fingerprint.push(format!("{stages:?}"));
    let plan_hash = digest("plan", fingerprint);
    if req.expected_plan_hash.is_some_and(|h| h != plan_hash) {
        return Err(Error::PlanStale);
    }
    Ok(ExecutionPlan {
        plan_hash,
        resolved,
        stages,
        report,
        keep_map: keep,
        graph,
        targets: req.targets,
        active: req.graph.nodes.keys().cloned().collect(),
        cache: req.cache,
    })
}
