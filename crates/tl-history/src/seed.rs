//! A fetched seed is a metadata projection of verified upstream source
//! completions. It cannot be used for reads, publication or retries. Only
//! materializing the same roots creates a commit under the projected ID.
pub(super) mod preview;
use crate::{
    commits::{Commit, Entry, entry_key, source_summary},
    history::History,
    proofs::{self, Certificate},
    reads::ReadSnapshot,
};
use serde::{Deserialize, Serialize};
use tl_catalog::Completion;
use tl_core::{Error, Hash, Map, Result, digest};
use tl_db::{Relation::Authority, Transaction, encode};
use tl_graph::{NodeId, Schema};
use tl_run::Origin;

#[derive(Default, Serialize, Deserialize)]
pub struct SeedInputs {
    zone: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    projections: Map<String, preview::Port>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clean: Option<tl_run::GitRun>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    generated: Map<NodeId, (Hash, Hash)>,
    created_at: u64,
    sources: Map<NodeId, (Schema, Completion, Option<tl_table::Membership>)>,
}

pub(super) fn key(origin: &Origin) -> Result<String> {
    Ok(format!("projection/{}", digest("tracked-seed", [encode(origin)?])))
}

pub(super) fn proposed(tx: &dyn Transaction, origin: &Origin) -> Result<Option<Hash>> {
    tx.get(Authority, &key(origin)?)
}

pub(super) fn publish(tx: &dyn Transaction, origin: Origin, mut seed: Commit, id: &str) -> Result<Hash> {
    let Some(expected) = proposed(tx, &origin)? else {
        seed.header.created_at = tl_owner::unix_now();
        seed.header.offline = Some(origin);
        return seed.persist(tx, &format!("offline/{id}"), 0);
    };
    let draft = Commit::proposal(tx, &expected)?;
    seed.header.created_at = draft.header.created_at;
    seed.header.offline = Some(origin);
    let revision = seed.persist(tx, &draft.header.branch, 0)?;
    if revision != expected {
        return Err(Error::PlanStale);
    }
    Ok(revision)
}

impl<S> History<'_, S> {
    pub fn export_seed(self, snapshot: &ReadSnapshot) -> Result<SeedInputs> {
        self.owner.read(|tx, f| {
            snapshot.check(f)?;
            let c = Commit::load(tx, &snapshot.base().manifest.id)?;
            let git = c.header.git.clone();
            let clean = (c.header.status == "complete"
                && !git.dirty_worktree
                && !git.deps_overridden
                && git.base_git_sha.is_some()
                && tx.lookup(Authority, &format!("import/{}", c.header.id))?.is_none())
            .then_some(git);
            let mut out = SeedInputs {
                zone: self.owner.zone().to_owned(),
                created_at: c.header.created_at,
                clean,
                ..Default::default()
            };
            // Never truncate an input set or let a large graph defeat fetch.
            // Full pull can still construct an independent seed.
            let mut size = 0;
            let mut visited = 0;
            let result = c.nodes.visit(tx, &mut |_, h| {
                visited += 1;
                if visited > 1024 {
                    return Err(Error::VersionGone("large seed".into()));
                }
                let e = Entry::load(tx, h)?;
                if e.source {
                    let id = tl_graph::LineageId(e.node.lineage_hash.clone());
                    let proof = Certificate::load(tx, f, &id, &e.node)?.proof;
                    let schema = e.node.tables.get("").ok_or(Error::PlanStale)?.schema.clone();
                    let root = proof.ports.get("").ok_or(Error::PlanStale)?;
                    let membership = tl_table::Table::open(tx, &root.content)?.sparse_membership(tx)?;
                    size += encode(&(&id, &schema, &proof, &membership))?.len();
                    if !proof.available.contains("") || size > 512 << 10 || out.sources.len() == 256 {
                        return Err(Error::VersionGone("seed needs full pull".into()));
                    }
                    out.sources.insert(id, (schema, proof, membership));
                } else if c.header.status == "complete"
                    && !e.imported
                    && !e.node.overrides
                    && e.node.origin.is_none()
                    && e.node.version.is_none()
                    && e.node.tables.len() == 1
                    && e.node.tables.contains_key("")
                    && e.node.execution.is_some()
                    && e.op.as_ref() == Some(&e.node.canonical_op_hash)
                {
                    let id = tl_graph::LineageId(e.node.lineage_hash.clone());
                    let cert = Certificate::load(tx, f, &id, &e.node)?;
                    if cert.is_computed()
                        && cert.dependencies().next().is_none()
                        && cert.proof.available.contains("")
                        && cert.proof.coverage.ready.is_none()
                    {
                        cert.executed_by(&e.node.canonical_op_hash)?;
                        let root = &cert.proof.ports[""];
                        out.generated.insert(id, (root.content.clone(), e.node.canonical_op_hash));
                    }
                }
                Ok(())
            });
            match result {
                Ok(()) => {
                    // A preview of an editable seed already identifies the
                    // exact set of roots that its materialization must match.
                    if !out.sources.is_empty() || out.generated.len() > 256 || !c.header.keep_map.is_empty() {
                        out.generated.clear();
                    }
                    Ok(out)
                }
                Err(Error::VersionGone(_)) => {
                    Ok(SeedInputs { zone: out.zone, clean: out.clean, ..Default::default() })
                }
                Err(error) => Err(error),
            }
        })
    }

    pub fn generated_inputs(self, origin: &Origin) -> Result<Map<NodeId, (Hash, Hash)>> {
        self.owner
            .read(|tx, _| Ok(tx.get(Authority, &format!("generated/{}", key(origin)?))?.unwrap_or_default()))
    }

    pub fn tracked_zone(self, origin: &Origin) -> Result<Option<String>> {
        self.owner.read(|tx, _| tx.get(Authority, &format!("zone/{}", key(origin)?)))
    }
}

pub(crate) fn stage(tx: &dyn Transaction, origin: &Origin, inputs: SeedInputs) -> Result<()> {
    if inputs.generated.is_empty() && inputs.sources.is_empty() && inputs.clean.is_none() {
        return Ok(());
    }
    let zone = &inputs.zone;
    if !matches!(zone.as_str(), "disk" | "r2" | "gcs" | "remote")
        && !zone.strip_prefix("s3/").is_some_and(|r| {
            !r.is_empty()
                && r.len() <= 48
                && r.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        })
    {
        return Err(Error::PlanStale);
    }
    tx.put(Authority, &format!("zone/{}", key(origin)?), zone)?;
    if !inputs.generated.is_empty() {
        if inputs.generated.len() > 256 || !inputs.sources.is_empty() {
            return Err(Error::PlanStale);
        }
        tx.put(Authority, &format!("generated/{}", key(origin)?), &inputs.generated)?;
    }
    if let Some(run) = inputs.clean {
        if run.git_sha != origin.git.as_str() || run.dirty_worktree || run.deps_overridden {
            return Err(Error::PlanStale);
        }
        let base = run.base_git_sha.ok_or(Error::PlanStale)?;
        tx.put(Authority, &format!("clean/{}", key(origin)?), &base)?;
        preview::stage(tx, origin, inputs.projections)?;
    }
    if inputs.sources.is_empty() {
        return Ok(());
    }
    let mut nodes = Map::new();
    for (id, (schema, proof, membership)) in inputs.sources {
        let root = proof.ports.get("").ok_or(Error::PlanStale)?;
        let coverage = tl_table::table_coverage(root.rows, &proof.ports)?;
        if !root.valid(schema.len())
            || proof.ports.len() != 1
            || !proof.available.contains("")
            || proof.overrides
            || proof.dependencies != root.content
            || proof.coverage != coverage
            || proofs::execution(&id, &root.content, &coverage, None)? != proof.execution
        {
            return Err(Error::PlanStale);
        }
        if let Some(membership) = membership {
            tx.put(Authority, &format!("membership/{}", root.content), &membership)?;
        }
        let node = source_summary(&id, root, schema, proof.execution.clone());
        let entry = Entry { source: true, node, ..Default::default() };
        nodes.insert(entry_key(&id), entry.save(tx)?);
        tx.put(Authority, &format!("preview-proof/{}", proof.execution), &proof)?;
    }
    let mut draft = Commit::default();
    draft.nodes.update_history(tx, nodes)?;
    draft.header.status = "edit".into();
    draft.header.created_at = inputs.created_at;
    draft.header.git.git_sha = origin.git.as_str().into();
    draft.header.offline = Some(origin.clone());
    let key = key(origin)?;
    let id = draft.identify(&format!("offline/{}", origin.commit), 0)?;
    tx.put(Authority, &format!("preview/{id}"), &draft)?;
    tx.put(Authority, &key, &id)
}

impl Commit {
    pub fn proposal(tx: &dyn Transaction, id: &str) -> Result<Commit> {
        if let Some(commit) = Commit::published(tx, id)? {
            return Ok(commit);
        }
        let mut draft: Commit = tx
            .get(Authority, &format!("preview/{id}"))?
            .ok_or_else(|| Error::VersionGone("missing seed metadata".into()))?;
        if draft.header.id != id || draft.header.offline.is_none() || !draft.header.origin_stores.is_empty() {
            return Err(Error::PlanStale);
        }
        draft.header.status = "tracked".into();
        Ok(draft)
    }
}
