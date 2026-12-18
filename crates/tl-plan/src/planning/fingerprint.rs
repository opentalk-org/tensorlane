//! Versioned, length-framed encodings. No Debug strings, display names or
//! object locations. Physical settings fence admission without entering reuse.
use crate::{CacheRule, ExecutionPlan, PlanRequest};
use tl_catalog::{BaseSnapshot, ProbeResult, ProbeSpec, ResolvedNode};
use tl_core::{Digest, Hash, Map};
use tl_graph::{NodeId, PersistMode};
use tl_work::{MaskSpec, StageWork, WorkKind, WorkVolume};

struct Fields(Digest);

impl Fields {
    fn push(&mut self, value: &str) {
        self.0.add(value.as_bytes());
    }

    fn number(&mut self, value: u64) {
        self.0.add(&value.to_le_bytes());
    }

    fn flag(&mut self, value: bool) {
        self.push(if value { "true" } else { "false" });
    }

    fn option(&mut self, value: Option<&String>) {
        self.flag(value.is_some());
        if let Some(value) = value {
            self.push(value);
        }
    }

    fn strings(&mut self, map: &Map<String, String>) {
        self.number(map.len() as u64);
        for (key, value) in map {
            self.push(key);
            self.push(value);
        }
    }

    fn rule(&mut self, rule: &CacheRule) {
        match rule {
            CacheRule::Keep { node, base, wildcard } => {
                self.push("keep");
                self.push(&node.0);
                self.push(&base.0);
                self.flag(*wildcard);
            }
            CacheRule::Unkeep(hash) => {
                self.push("unkeep");
                self.push(hash);
            }
            CacheRule::Refresh(id, sql) | CacheRule::Unrefresh(id, sql) => {
                self.push(if matches!(rule, CacheRule::Refresh(..)) { "refresh" } else { "unrefresh" });
                self.push(&id.0);
                self.option(sql.as_ref());
            }
            CacheRule::UnrefreshAll => self.push("clear"),
        }
    }
}

pub(super) fn request(
    req: &PlanRequest,
    base: &BaseSnapshot<'_>,
    spec: &ProbeSpec,
    imports: &Map<NodeId, &ResolvedNode>,
) -> Hash {
    let mut f = Fields(Digest::new("planning-request-v3"));
    f.push(base.id);
    f.push(base.authorization);
    f.option(base.destination);
    f.number(base.generation);
    f.number(base.owner_term);
    f.option(req.branch.as_ref());
    f.option(req.from_ref.as_ref());
    f.flag(req.retry.is_some());
    if let Some(retry) = &req.retry {
        f.push(&retry.run_id);
        f.flag(retry.only_errors);
        f.option(retry.filter.as_ref());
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
        f.option(spec.roots.get(id));
        f.push(match node.persist {
            PersistMode::Stored => "stored",
            PersistMode::Auto => "auto",
            PersistMode::Ephemeral => "temp",
        });
        f.strings(&node.hints);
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
    f.0.finish()
}

pub(super) fn plan(binding: &str, plan: &ExecutionPlan, probe: &ProbeResult) -> Hash {
    let mut f = Fields(Digest::new("admission-plan-v3"));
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
            f.number(version.proof.generation);
            f.push(&version.proof.coverage.root);
        }
        f.flag(state.origin.is_some());
        if state.origin.is_some()
            && let Some(proof) = probe.certificates.get(id)
        {
            f.number(proof.generation);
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
            f.number(seal.generation);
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
    f.number(plan.stages.len() as u64);
    for stage in &plan.stages {
        fingerprint(&mut f, stage);
    }
    f.0.finish()
}

fn fingerprint(f: &mut Fields, stage: &StageWork) {
    f.push(&stage.node_id.0);
    f.push(&stage.canonical_op_hash);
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
        WorkKind::Selected => f.push("selected"),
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
        WorkKind::Chunked(chunks) => {
            f.push("chunks");
            f.number(chunks.len() as u64);
            for chunk in chunks {
                f.push(&chunk.hash);
            }
        }
    }
    // Checkpoints and individual masks are resolved only after admission.
    // The catalog root commits to logical membership independently of paging.
    f.flag(matches!(stage.mask, MaskSpec::Pages(_)));
    if let MaskSpec::Pages(index) = &stage.mask {
        f.push("selection");
        f.push(&index.root);
        f.number(index.generation);
    }
}

/// Field names are local projections. Physical types and key ordinals change
/// how source bytes are interpreted even when the file version is identical.
pub(super) fn schema(fields: &tl_graph::Schema) -> Hash {
    fn ty(f: &mut Fields, t: &tl_graph::TypeSpec) {
        use tl_graph::TypeSpec::*;
        match t {
            Str => f.push("str"),
            Int => f.push("int"),
            Float => f.push("float"),
            Bool => f.push("bool"),
            Bytes => f.push("bytes"),
            Blob => f.push("blob"),
            Timestamp => f.push("timestamp"),
            Tensor(shape) => {
                f.push("tensor");
                f.number(shape.len() as u64);
                for dim in shape {
                    f.push(dim);
                }
            }
            Named(name) => {
                f.push("named");
                f.push(name);
            }
            List(item) | Nullable(item) => {
                f.push(if matches!(t, List(_)) { "list" } else { "nullable" });
                ty(f, item);
            }
        }
    }
    let mut f = Fields(Digest::new("source-types"));
    for field in fields {
        f.flag(field.key);
        ty(&mut f, &field.ty);
    }
    f.0.finish()
}
