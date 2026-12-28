//! Versioned, length-framed encodings. No Debug strings, display names or
//! object locations. Physical settings fence admission without entering reuse.
use crate::{CacheRule, ExecutionPlan, PlanRequest};
use tl_catalog::{BaseSnapshot, ProbeResult, ProbeSpec, ResolvedNode};
use tl_core::{Digest, Hash, Map};
use tl_graph::{InputSpec, NodeId, OpKind, PersistMode};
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

    // A loop's lineage captures logical dependencies. Check execution
    // settings at each depth as well, so an old preview cannot silently
    // authorize a changed worker profile, batch width or retry policy.
    fn execution(&mut self, node: &tl_graph::OpNode) {
        self.push(match node.persist {
            PersistMode::Disk => "disk",
            PersistMode::Stored => "stored",
            PersistMode::Auto => "auto",
            PersistMode::Ephemeral => "temp",
        });
        self.strings(&node.hints);
        if let OpKind::Loop { body, .. } = &node.kind {
            self.push("loop-body");
            self.number(body.nodes.len() as u64);
            for (id, child) in &body.nodes {
                self.push(&id.0);
                self.push(&child.op_hash);
                self.execution(child);
            }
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
            CacheRule::Port { node, port, predicate, fields, undo } => {
                self.push("port");
                self.push(&node.0);
                self.push(port);
                self.push(predicate);
                self.number(fields.len() as u64);
                for (field, column) in fields {
                    self.push(field);
                    self.number(*column as u64);
                }
                self.flag(*undo);
            }
            CacheRule::UnrefreshAll => self.push("clear"),
        }
    }

    fn saved(&mut self, failed: &tl_catalog::FailedAssignment) {
        self.number(failed.rows().count() as u64);
        for saved in failed.rows() {
            self.flag(saved.consumed.is_some());
            if let Some(slots) = &saved.consumed {
                self.number(slots.len() as u64);
                for (slot, (count, eof)) in slots {
                    self.push(slot);
                    self.number(*count);
                    self.flag(*eof);
                }
            }
            self.positions(&saved.parent_offsets);
            self.flag(saved.omitted.is_some());
            if let Some((omitted, _)) = &saved.omitted {
                self.positions(omitted);
            }
            self.flag(saved.part.is_some());
            if let Some(part) = &saved.part {
                self.push(part.change.unit.key());
                self.push(&part.change.positions);
                self.push(&part.base);
            }
            self.push(&saved.root.content);
            self.positions(&saved.missing);
        }
        self.flag(failed.prefix.is_some());
        if let Some(prefix) = &failed.prefix {
            self.push(&prefix.index);
            self.number(prefix.consumed);
            self.push(&prefix.root.content);
        }
    }

    fn positions(&mut self, rows: &[u32]) {
        self.number(rows.len() as u64);
        for &row in rows {
            self.number(u64::from(row));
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
        f.option(spec.roots.get(id));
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
    for (node, executable) in &plan.report.auto_drops {
        f.push("auto-drop-v1");
        f.push(&node.0);
        f.push(executable);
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
    if stage.sql_partitions {
        f.push("sql-partitions-v1");
    }
    if let Some(policy) = stage.value_policy {
        use tl_work::ValueMode;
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
        f.number(stage.answers.len() as u64);
        for mark in &stage.answers {
            f.push(mark);
        }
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
