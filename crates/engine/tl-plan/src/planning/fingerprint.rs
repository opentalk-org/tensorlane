//! Versioned, length-framed encodings. No Debug strings, display names or
//! object locations. Physical settings fence admission without entering reuse.
use crate::{BaseSnapshot, Plan, PlanRequest, ProbeResult, ProbeSpec, ResolvedNode};
use tl_core::{Hash, Map};
use tl_graph::{InputSpec, NodeId, OpKind};
use tl_types::{StageWork, WorkKind, WorkVolume};

mod fields;
use fields::Fields;

pub(super) fn request(
    req: &PlanRequest,
    base: &BaseSnapshot<'_>,
    spec: &ProbeSpec,
    imports: &Map<NodeId, &ResolvedNode>,
) -> Hash {
    let mut f = Fields::new("plan-request-v1");
    f.push(base.id);
    f.option(base.destination);
    f.number(base.generation);
    f.option(req.branch.as_ref());
    f.option(req.from_ref.as_ref());
    f.flag(req.retry.is_some());
    if let Some(retry) = &req.retry {
        f.push(&retry.run_id);
        f.flag(retry.only_errors);
        f.option(retry.filter.as_ref());
        f.number(retry.failed.len() as u64);
        for (id, failed) in &retry.failed {
            f.push(&id.0);
            f.flag(retry.skipped.contains(id));
            f.push(&failed.operation);
            f.push(&failed.dependencies);
            f.saved(failed);
        }
    }
    f.number(req.targets.len() as u64);
    for target in &req.targets {
        f.push(&target.node.0);
        f.option(target.port.as_ref());
    }
    f.number(req.cache.len() as u64);
    for rule in &req.cache {
        f.rule(rule);
    }
    f.number(req.graph.nodes.len() as u64);
    for (id, node) in &req.graph.nodes {
        f.push(&id.0);
        f.push(&node.op_hash);
        f.option(spec.units.get(id).map(|unit| &unit.0));
        f.execution(node);
        let origin = imports.get(id).and_then(|n| n.origin.as_ref());
        f.flag(origin.is_some());
        if let Some(origin) = origin {
            f.push(&origin.store.0);
            f.push(&origin.commit);
        }
    }
    f.number(req.graph.actors.len() as u64);
    for (id, actor) in &req.graph.actors {
        f.push(id);
        f.flag(actor.deterministic);
        f.strings(&actor.hints);
    }
    // A published root can be widened without an editable lookup.
    // Append typed source records only when interpretation depends on
    // the selected schema. An inline input already binds its types.
    for (id, node) in &req.graph.nodes {
        let source = match node.kind {
            OpKind::Input(InputSpec::Editable) => "editable",
            OpKind::Input(InputSpec::Version { .. }) => "version",
            OpKind::Input(InputSpec::PinnedVersion { ref commit, .. }) => {
                f.push("pinned");
                f.push(commit);
                "version"
            }
            _ => continue,
        };
        f.push(source);
        f.push(&id.0);
        f.number(node.outputs.len() as u64);
        for fields in node.outputs.values() {
            f.push(&tl_graph::schema_hash(fields));
        }
    }
    // ProbeSpec also includes the files referenced inside loop bodies.
    for (id, file) in &spec.external {
        f.push("file");
        f.push(&id.0);
        f.push(&file.schema_hash);
    }
    f.finish()
}

pub(super) fn plan(binding: &str, plan: &Plan, probe: &ProbeResult) -> Hash {
    let mut f = Fields::new("plan-v1");
    f.push(binding);
    f.number(probe.epoch);
    f.number(plan.resolved.nodes.len() as u64);
    for (id, state) in &plan.resolved.nodes {
        f.push(&id.0);
        f.push(&state.snapshot_hash);
        f.option(state.execution.as_ref());
        let version = probe.versions.get(id);
        f.option(version.map(|p| &p.commit));
        if let Some(version) = version {
            f.push(&version.proof.coverage.root);
        }
        f.flag(state.origin.is_some());
        if state.origin.is_some()
            && let Some(proof) = probe.certificates.get(id)
        {
            f.push(&proof.coverage.root);
        }
        f.flag(plan.report.pending.contains(id));
        let seal = plan.reuse.get(id);
        f.flag(seal.is_some());
        if let Some(seal) = seal {
            f.push(&seal.execution);
            f.push(&seal.dependencies);
            f.push(&seal.coverage.root);
            f.push(&seal.coverage.order);
            f.option(seal.coverage.routes.as_ref());
            f.number(seal.coverage.scopes);
            f.flag(seal.overrides);
            f.number(seal.ports.len() as u64);
            for (port, root) in &seal.ports {
                f.push(port);
                f.push(&root.content);
                f.push(&root.domain);
                f.number(root.rows);
                f.number(root.blocks);
                f.flag(seal.available.contains(port));
            }
        }
    }
    for (node, executable) in &plan.report.auto_drops {
        f.push("auto-drop-v1");
        f.push(&node.0);
        f.push(executable);
    }
    f.number(plan.auto_pricing.len() as u64);
    for (node, price) in &plan.auto_pricing {
        f.push(&node.0);
        f.pricing(price);
    }
    f.number(plan.read_set.external_etags.len() as u64);
    for (uri, token) in &plan.read_set.external_etags {
        f.push(uri);
        f.push(&token.etag);
        f.option(token.provider_gen.as_ref());
    }
    f.strings(&plan.keep_map);
    f.number(plan.stages.len() as u64);
    for stage in &plan.stages {
        fingerprint(&mut f, stage);
    }
    f.finish()
}

fn fingerprint(f: &mut Fields, stage: &StageWork) {
    f.push(&stage.node_id.0);
    f.push(&stage.canonical_op_hash);
    if stage.sql_partitions {
        f.push("sql-partitions-v1");
    }
    if let Some(policy) = stage.value_policy {
        use tl_types::ValueMode;
        f.push("value-reuse-v2");
        for mode in [policy.probe, policy.fill] {
            f.push(match mode {
                ValueMode::Auto => "auto",
                ValueMode::Force => "force",
                ValueMode::Off => "off",
            });
        }
    }
    if !stage.answers.is_empty() {
        f.push("answers-v1");
        f.list(&stage.answers);
    }
    match &stage.volume {
        WorkVolume::Dynamic { blocked_by } => {
            f.push("blocked");
            f.number(blocked_by.len() as u64);
            for id in blocked_by {
                f.push(&id.0);
            }
        }
        WorkVolume::Exact { chunks, rows_upper_bound } => {
            f.push("exact");
            f.number(*chunks);
            f.number(*rows_upper_bound);
        }
    }
    match &stage.work {
        WorkKind::Actor(id) => {
            f.push("actor");
            f.push(id);
        }
        WorkKind::Dynamic => f.push("dynamic"),
        WorkKind::Loop => f.push("loop"),
        WorkKind::Source => f.push("source"),
        WorkKind::Bucketed => f.push("buckets"),
        WorkKind::Blocks(roots) => {
            f.push("blocks");
            f.number(roots.len() as u64);
            for root in roots {
                f.push(root);
            }
        }
        WorkKind::Chunk { key, .. } => {
            f.push("chunk");
            f.push(key);
        }
    }
    f.mask(&stage.mask);
}
