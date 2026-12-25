//! Rebuild a self-contained snapshot without treating a remote claim of
//! execution as a local computation certificate.
use crate::{
    commits::{Commit, Entry, advance_branch, entry_key, source_node},
    entry::gc_policy,
    history::History,
    proofs::seal_proof,
    reads::{self, verified_nodes},
};
use tl_catalog::{NodePlanState, ResolvedTable, TableRoot};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_db::{Relation::Authority, Transaction};
use tl_graph::{InputSpec, LineageId, OpKind, TargetPort};
use tl_owner::{Fence, Head, check_head, unix_now};
use tl_run::{DeliveryOrder, SourcePack};
mod delivery;
type Roots = Map<Hash, Map<String, Hash>>;

/// A push advances a branch. A hosted pull can only install read-only
/// bindings at the exact tracked origin, independent of all local heads.
pub enum TransferTarget {
    Branch { head: Head, trusted: bool },
    Offline { name: String, bindings: Map<String, TargetPort> },
}

impl TransferTarget {
    pub fn check(&self, tx: &dyn Transaction, f: &Fence, pack: &SourcePack) -> Result<()> {
        match self {
            Self::Branch { head, trusted } => {
                if !trusted {
                    authorize_transfer(tx, &head.branch)?;
                }
                check_head(tx, f, head)?;
                successor(tx, f, head, pack)
            }
            Self::Offline { name, .. } => reads::offline::native::check(tx, name, &pack.origin),
        }
    }

    pub fn publish(
        self,
        tx: &dyn Transaction,
        f: &Fence,
        pack: &SourcePack,
        roots: Map<LineageId, Map<String, TableRoot>>,
        schemas: &Schemas,
    ) -> Result<Hash> {
        match self {
            Self::Branch { head, .. } => publish(tx, f, &head, pack, roots, schemas),
            Self::Offline { name, bindings } => {
                reads::offline::native::publish(tx, f, &name, pack, roots, bindings, schemas)
            }
        }
    }
}

pub fn authorize_transfer(tx: &dyn Transaction, branch: &str) -> Result<()> {
    if gc_policy(tx)?.protect_branches.contains(branch) {
        return Err(Error::PermissionDenied("snapshot uploads require an unprotected destination".into()));
    }
    Ok(())
}

/// Bind historical sites only to captured upstream identities. Never resolve
/// a foreign ref against the local branch namespace.
pub fn transfer_versions(pack: &SourcePack) -> Result<Map<u64, (TargetPort, Hash)>> {
    pack.versions
        .iter()
        .map(|(&site, p)| {
            if [&p.node, &p.commit]
                .iter()
                .any(|id| id.len() != 64 || !id.bytes().all(|c| c.is_ascii_hexdigit()))
            {
                return Err(Error::PlanStale);
            }
            let target = TargetPort { node: LineageId(p.node.clone()), port: p.port.clone() };
            Ok((site, (target, p.commit.clone())))
        })
        .collect()
}

pub type Schemas = Map<Hash, tl_graph::OpNode>;

impl<S> History<'_, S> {
    pub fn source_roots(self, id: &str) -> Result<(Roots, Map<Hash, DeliveryOrder>)> {
        self.owner.read(|tx, f| {
            let current = Commit::load(tx, id)?;
            if !current.header.version_limits.is_empty() {
                return Err(invalid("push requires fully visible historical ports"));
            }
            let mut ids = Set::new();
            let mut ports = 0;
            current.nodes.visit(tx, &mut |_, h| {
                let entry = Entry::load(tx, h)?;
                ports += entry.node.tables.len();
                if ports > 64 || entry.node.tables.is_empty() || entry.node.overrides {
                    return Err(invalid("expected up to 64 stored ports without refresh overlays"));
                }
                ids.insert(LineageId(entry.node.lineage_hash));
                Ok(())
            })?;
            let verified = verified_nodes(tx, f, &current, ids.iter())?;
            if verified.keys().ne(ids.iter()) {
                return Err(Error::PlanStale);
            }
            let mut delivery = Map::new();
            let mut remaining = 8192;
            let roots = verified
                .into_iter()
                .map(|(id, (_, cert))| {
                    let proof = cert.proof;
                    if proof.available.len() != proof.ports.len() {
                        return Err(Error::VersionGone("missing transferable port or order".into()));
                    }
                    let moved = delivery::export(tx, proof.coverage.ready.as_deref(), &mut remaining)?;
                    delivery.insert(id.0.clone(), DeliveryOrder { scopes: proof.coverage.scopes, moved });
                    Ok((id.0, proof.ports.into_iter().map(|(name, root)| (name, root.content)).collect()))
                })
                .collect::<Result<_>>()?;
            Ok((roots, delivery))
        })
    }
}

/// An update needs both the observed destination generation and the import
/// that led to it. An intervening edit, deletion or reset invalidates the pair.
fn successor(tx: &dyn Transaction, f: &Fence, head: &Head, pack: &SourcePack) -> Result<()> {
    match (&head.expected, &pack.expected) {
        (None, None) => Ok(()),
        (Some(id), Some(expected))
            if expected.store == *f.id()
                && expected.commit == *id
                && head.generation == expected.generation
                && head.branch == expected.branch =>
        {
            let previous: tl_run::Origin =
                tx.get(Authority, &format!("import/{id}"))?.ok_or(Error::PlanStale)?;
            if previous.store != pack.origin.store
                || previous.branch != pack.origin.branch
                || pack.parent.as_ref() != Some(&previous.commit)
                || pack.origin.generation <= previous.generation
                || Commit::load(tx, id)?.header.git.git_sha != expected.git.as_str()
            {
                return Err(Error::PlanStale);
            }
            Ok(())
        }
        _ => Err(Error::PlanStale),
    }
}

/// A distinct dependency digest prevents the planner from using an imported
/// result to skip a local invocation. Editable roots retain normal edit rules.
fn publish(
    tx: &dyn Transaction,
    f: &Fence,
    head: &Head,
    pack: &SourcePack,
    roots: Map<LineageId, Map<String, TableRoot>>,
    schemas: &Schemas,
) -> Result<Hash> {
    check_head(tx, f, head)?;
    successor(tx, f, head, pack)?;
    if roots.len() != pack.tables.len() || pack.delivery.keys().ne(pack.tables.keys()) {
        return Err(Error::PlanStale);
    }
    let git = &pack.git;
    if git.run_id.is_empty() {
        let saved = tx.get::<tl_run::GitRun>(Authority, &format!("git/edit/{}", git.git_sha))?;
        if saved.as_ref() != Some(git)
            || !pack.versions.is_empty()
            || !pack.keep_map.is_empty()
            || !pack.targets.is_empty()
            || schemas.values().any(|op| !matches!(op.kind, OpKind::Input(InputSpec::Editable)))
        {
            return Err(Error::PlanStale);
        }
        let changes = roots
            .into_iter()
            .map(|(id, mut ports)| {
                if ports.len() != 1 {
                    return Err(Error::PlanStale);
                }
                Ok((id, ports.remove("").ok_or(Error::PlanStale)?, None))
            })
            .collect::<Result<Vec<_>>>()?;
        let id = crate::commits::commit_sources(tx, f, head, changes, Some(git.clone()))?;
        tx.put(Authority, &format!("import/{id}"), &pack.origin)?;
        return Ok(id);
    }
    let sequence: u64 = tx.get(Authority, &format!("git/index/{}", git.git_sha))?.ok_or(Error::PlanStale)?;
    let (run, sha, _): (String, String, u64) =
        tx.get(Authority, &format!("git/ref/{sequence}"))?.ok_or(Error::PlanStale)?;
    if run != git.run_id || sha != git.git_sha || pack.targets.is_empty() {
        return Err(Error::PlanStale);
    }
    let mut snapshot = Commit::default();
    let mut entries = Map::new();
    for (id, mut ports) in roots {
        let node = &schemas[&id.0];
        let outputs = &node.outputs;
        let mut entry = Entry::default();
        if !matches!(node.kind, OpKind::Input(InputSpec::Editable)) {
            entry.imported = true;
            let op = &node.op_hash;
            let order = &pack.delivery[&id.0];
            let ready = delivery::install(tx, &ports, &order.moved)?;
            let coverage =
                tl_table::delivered_coverage(tl_table::table_coverage(order.scopes, &ports)?, ready.clone());
            let deps = digest(
                "imported-output-v1",
                [&pack.origin.store.0, &pack.origin.commit, &id.0, &coverage.root],
            );
            let seal = seal_proof(tx, f, &id, &deps, ports, coverage, None)?;
            entry.node.lineage_hash = id.0.clone();
            entry.node.state = NodePlanState::Completed;
            entry.node.execution = Some(seal.execution);
            for (name, root) in seal.ports {
                let schema = outputs[&name].clone();
                entry
                    .node
                    .tables
                    .insert(name, ResolvedTable { root: Some(root), schema, ready: ready.clone() });
            }
            entry.node.snapshot_hash = deps;
            entry.node.canonical_op_hash = pack.keep_map.get(op).unwrap_or(op).clone();
            entry.op = Some(op.clone());
        } else {
            if ports.len() != 1 {
                return Err(Error::PlanStale);
            }
            let root = ports.remove("").ok_or(Error::PlanStale)?;
            entry.node = source_node(tx, f, &id, &root, outputs[""].clone())?;
            entry.source = true;
        }
        entries.insert(entry_key(&id), entry.save(tx)?);
    }
    snapshot.nodes.update_history(tx, entries)?;
    let header = &mut snapshot.header;
    for (target, port) in &pack.targets {
        let outputs = &schemas.get(target).ok_or(Error::PlanStale)?.outputs;
        if port.as_ref().is_some_and(|p| !outputs.contains_key(p)) {
            return Err(Error::PlanStale);
        }
        header.targets.push(TargetPort { node: LineageId(target.clone()), port: port.clone() });
    }
    header.versions = transfer_versions(pack)?;
    header.keep_map = pack.keep_map.clone();
    header.parent = head.expected.clone();
    header.status = "complete".into();
    header.git = git.clone();
    header.eviction_epoch = f.epoch();
    header.created_at = unix_now();
    let id = snapshot.persist(tx, &head.branch, head.generation)?;
    tx.put(Authority, &format!("import/{id}"), &pack.origin)?;
    advance_branch(tx, head, Some(id.clone()), snapshot.header.created_at)?;
    Ok(id)
}
