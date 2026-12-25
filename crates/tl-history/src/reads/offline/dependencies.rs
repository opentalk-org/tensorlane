//! Only a complete local copy of a verified, clean default-branch run
//! grants offline dependency reads. Moving a tracked ref cannot change a
//! pinned retry or remove the evidence supporting a published result.
use crate::{
    history::History,
    proofs::{self, seal_proof},
    reads::offline::{Authority, Materialized, Origin, Transaction, encode},
    seed,
};
use tl_catalog::{Completion, ResolvedNode, ResolvedTable};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::NodeId;
use tl_owner::Fence;
use tl_table::Table;

pub(super) fn clean(tx: &dyn Transaction, origin: &Origin) -> Result<Option<Hash>> {
    tx.get(Authority, &format!("clean/{}", seed::key(origin)?))
}

fn grant(store: &str, commit: &str, root: &str) -> String {
    format!("dependency/grant/{}", digest("offline-read", [store, commit, root]))
}

pub(super) fn link(tx: &dyn Transaction, origin: &Origin, root: &str) -> Result<()> {
    tx.put(Authority, &format!("offline/root/{root}"), &true)?;
    tx.save(Authority, &grant(&origin.store.0, &origin.commit, root), &[])?;
    Ok(())
}

pub(super) fn register(tx: &dyn Transaction, record: &Materialized) -> Result<()> {
    if clean(tx, &record.origin)?.is_some() {
        for copy in record.tables.values() {
            if let Some(root) = tx.get::<String>(Authority, &format!("dependency/table/{copy}"))? {
                link(tx, &record.origin, &root)?;
            }
        }
    }
    Ok(())
}

// A private local checkout must not silently satisfy a later locked plan,
// even if the override and the original source have exactly the same SHA.
fn prefix(sha: &str, remote: Option<&str>) -> String {
    match remote.filter(|r| tl_run::override_store(r)) {
        Some(local) => format!("dependency/override/{local}/{sha}/"),
        None => format!("dependency/index/{sha}/"),
    }
}

// Multiple aliases may name the same owner. Index the latest observed clean
// head by its store UUID, never by login name or by time of download.
pub(super) fn track(tx: &dyn Transaction, remote: &str, origin: &Origin) -> Result<()> {
    let owner = format!("dependency/owner/{remote}");
    match tx.get::<tl_run::StoreId>(Authority, &owner)? {
        None => tx.put(Authority, &owner, &origin.store)?,
        Some(store) if store != origin.store => return Err(Error::PlanStale),
        _ => {}
    }
    let Some(sha) = clean(tx, origin)? else { return Ok(()) };
    let key = format!("{}{}", prefix(&sha, Some(remote)), origin.store.0);
    if let Some(old) = tx.get::<Origin>(Authority, &key)? {
        if old.generation > origin.generation {
            return Ok(());
        }
        if old.generation == origin.generation && old != *origin {
            return Err(Error::PlanStale);
        }
    }
    if !tl_run::override_store(remote) {
        tx.put(Authority, &format!("remote/{}", seed::key(origin)?), &remote)?;
    }
    tx.put(Authority, &key, origin)
}

fn lookup(tx: &dyn Transaction, sha: &str, remote: Option<&str>) -> Result<Option<Origin>> {
    let prefix = prefix(sha, remote);
    let key = if let Some(remote) = remote {
        let Some(store) = tx.get::<tl_run::StoreId>(Authority, &format!("dependency/owner/{remote}"))? else {
            return Ok(None);
        };
        format!("{prefix}{}", store.0)
    } else {
        let mut keys = tx.page(Authority, &prefix, "")?;
        if keys.len() > 1 {
            return Err(invalid("ambiguous dependency snapshot, specify store = 'alias:project'"));
        }
        let Some(key) = keys.pop() else { return Ok(None) };
        key
    };
    tx.get(Authority, &key)
}

pub(super) fn pull_name(
    tx: &dyn Transaction,
    origin: &Origin,
    remote: Option<&str>,
) -> Result<Option<String>> {
    let alias = match remote {
        Some(alias) => alias.to_owned(),
        None => {
            tx.get::<String>(Authority, &format!("remote/{}", seed::key(origin)?))?.ok_or(Error::PlanStale)?
        }
    };
    let name = format!("{alias}/{}", origin.branch);
    Ok((crate::reads::offline::current(tx, &name)? == *origin).then_some(name))
}

/// The copy, its origin and the selected tables. Before the copy exists the
/// tables are predicted, and those that cannot be are left out.
type Snapshot = (Option<Hash>, Origin, Map<String, ResolvedTable>);

impl<S> History<'_, S> {
    pub fn clean_origin(self, origin: &Origin) -> Result<bool> {
        self.owner.read(|tx, _| Ok(clean(tx, origin)?.is_some()))
    }

    pub fn dependency(
        self,
        sha: &str,
        remote: Option<&str>,
        saved: Option<&Hash>,
        paths: &Set<String>,
        downloads: &mut Map<String, Origin>,
    ) -> Result<Option<Snapshot>> {
        self.owner.read(|tx, _| {
            let id = match saved {
                Some(id) => id.clone(),
                None => match lookup(tx, sha, remote)? {
                    Some(origin) => {
                        if let Some(id) = tx.get::<Hash>(Authority, &crate::reads::offline::full(&origin))? {
                            id
                        } else {
                            let selected = seed::preview::projected(tx, &origin, paths)?;
                            if paths.is_empty() || clean(tx, &origin)?.as_deref() != Some(sha) {
                                return Ok(None);
                            }
                            let Some(name) = pull_name(tx, &origin, remote)? else { return Ok(None) };
                            downloads.insert(name, origin.clone());
                            if downloads.len() > 8 {
                                return Err(invalid("too many pending dependency stores"));
                            }
                            return Ok(Some((None, origin, selected)));
                        }
                    }
                    None => return Ok(None),
                },
            };
            let record: Materialized =
                tx.get(Authority, &format!("offline/commit/{id}"))?.ok_or(Error::PlanStale)?;
            if record.slice.is_some()
                || digest("offline-input-v1", [encode(&record)?]) != id
                || clean(tx, &record.origin)?.as_deref() != Some(sha)
            {
                return Err(Error::PlanStale);
            }
            let mut selected = Map::new();
            for path in paths {
                let Some(copy) = record.tables.get(path) else { continue };
                let root = if record.native {
                    copy.clone()
                } else if let Some(root) = tx.get::<String>(Authority, &format!("dependency/table/{copy}"))? {
                    root
                } else {
                    continue;
                };
                let mut value = Table::open(tx, &root)?;
                record.rename(path, &mut value.schema)?;
                selected.insert(
                    path.clone(),
                    ResolvedTable { root: Some(value.root), schema: value.schema, ready: None },
                );
            }
            Ok(Some((Some(id), record.origin, selected)))
        })
    }

    /// One operation's output from the copy of a table that shows it among
    /// others. See `Table::output`.
    pub fn dependency_output(
        self,
        origin: &tl_catalog::Origin,
        table: &ResolvedTable,
        schema: &tl_graph::Schema,
        columns: &[usize],
        parent: Option<&tl_catalog::TableRoot>,
    ) -> Result<ResolvedTable> {
        let source = table.root.as_ref().ok_or(Error::PlanStale)?;
        let request = encode(&(&source.content, schema, columns, parent.map(|p| &p.content)))?;
        let key = format!("dependency/output/{}", digest("dependency-output-v1", [request]));
        let known = self.owner.read(|tx, _| {
            let Some(root) = tx.get::<Hash>(Authority, &key)? else { return Ok(None) };
            Table::open(tx, &root).map(|table| Some(table.root))
        })?;
        let root = match known {
            Some(root) => root,
            None => {
                let copy = self.owner.read(|tx, _| Table::open(tx, &source.content))?;
                copy.output(self.owner, schema, columns, parent)?
            }
        };
        self.owner.write(|tx, _| {
            tx.put(Authority, &key, &root.content)?;
            admit(tx, origin, &root.content)
        })?;
        Ok(ResolvedTable { root: Some(root), schema: schema.clone(), ready: None })
    }

    /// The rows of a spread over these copies, as `Tables::spread_rows` gives
    /// them to a spread of this project. Planning asks each time, and the
    /// answer reads every row ID, so it is kept.
    pub fn dependency_spread(self, writers: &[tl_catalog::TableRoot]) -> Result<tl_catalog::TableRoot> {
        let contents = writers.iter().map(|root| root.content.as_str());
        let key = format!("dependency/spread/{}", digest("dependency-spread-v1", contents));
        if let Some(root) = self.owner.read(|tx, _| tx.get(Authority, &key))? {
            return Ok(root);
        }
        let (root, _) = tl_table::tables(self.owner).spread_rows(writers)?;
        self.owner.write(|tx, _| tx.put(Authority, &key, &root))?;
        Ok(root)
    }

    /// Let a copy share the domain of `with`, whose rows it repeats. `copied`
    /// is false for a predicted copy. See `Table::joined`.
    pub fn join_dependency(
        self,
        origin: &tl_catalog::Origin,
        root: &tl_catalog::TableRoot,
        with: &tl_catalog::TableRoot,
        copied: bool,
    ) -> Result<tl_catalog::TableRoot> {
        if !copied {
            return Table::joined(None, root, with);
        }
        self.owner.write(|tx, _| {
            let joined = Table::joined(Some((tx, Table::open(tx, &root.content)?)), root, with)?;
            admit(tx, origin, &joined.content)?;
            Ok(joined)
        })
    }

    pub fn import_nodes(self, base: &mut tl_owner::PlanningBase) -> Result<()> {
        self.owner.read(|tx, f| {
            for (id, node) in &mut base.imports {
                let proof = origin_proposal(tx, f, id, node, &base.downloads)?;
                node.snapshot_hash = proof.dependencies;
                node.execution = Some(proof.execution);
            }
            Ok(())
        })
    }
}

fn admit(tx: &dyn Transaction, origin: &tl_catalog::Origin, root: &str) -> Result<()> {
    let grant = grant(&origin.store.0, &origin.commit, root);
    if tx.lookup(Authority, &grant)?.is_none() {
        tx.put(Authority, &format!("offline/root/{root}"), &true)?;
        tx.save(Authority, &grant, &[])?;
    }
    Ok(())
}

pub(crate) fn authorize_origin(tx: &dyn Transaction, node: &ResolvedNode) -> Result<()> {
    if let Some(origin) = &node.origin {
        if node.tables.is_empty() {
            return Err(Error::PermissionDenied("missing origin tables".into()));
        }
        for t in node.tables.values() {
            let root = t.root.as_ref().ok_or(Error::PlanStale)?;
            let key = grant(&origin.store.0, &origin.commit, &root.content);
            if tx.lookup(Authority, &key)?.is_none() {
                return Err(Error::PermissionDenied("missing origin read grant".into()));
            }
        }
    }
    Ok(())
}

pub fn origin_proposal(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    node: &ResolvedNode,
    downloads: &Map<String, Origin>,
) -> Result<Completion> {
    let source = node.origin.as_ref().ok_or(Error::PlanStale)?;
    if downloads.values().any(|o| o.store == source.store && o.commit == source.commit) {
        return summary(f, id, node);
    }
    project(tx, f, id, node)
}

pub(crate) fn project(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    node: &ResolvedNode,
) -> Result<Completion> {
    authorize_origin(tx, node)?;
    // Equal columns share one table, whatever they are called.
    let content = |field: &tl_graph::Field| (field.ty.clone(), field.key);
    for t in node.tables.values() {
        let root = t.root.as_ref().ok_or(Error::PlanStale)?;
        let stored = Table::open(tx, &root.content)?;
        if stored.root != *root
            || !stored.schema.iter().map(content).eq(t.schema.iter().map(content))
            || t.ready.is_some()
            || tl_owner::is_lost(tx, &root.content)?
        {
            return Err(Error::VersionGone("missing dependency port".into()));
        }
    }
    summary(f, id, node)
}

fn summary(f: &Fence, id: &NodeId, node: &ResolvedNode) -> Result<Completion> {
    let origin = node.origin.as_ref().ok_or(Error::PlanStale)?;
    let mut ports = Map::new();
    for (port, t) in &node.tables {
        let root = t.root.as_ref().ok_or(Error::PlanStale)?;
        if !root.valid(t.schema.len()) || t.ready.is_some() {
            return Err(Error::PlanStale);
        }
        ports.insert(port.clone(), root.clone());
    }
    let scopes = ports.values().next().ok_or(Error::PlanStale)?.rows;
    let coverage = tl_table::table_coverage(scopes, &ports)?;
    let dependencies = origin.snapshot(id, &ports);
    let execution = proofs::execution(id, &dependencies, &coverage, None)?;
    Ok(Completion {
        generation: f.term(),
        checked_epoch: f.epoch(),
        execution,
        dependencies,
        coverage,
        available: ports.keys().cloned().collect(),
        ports,
        overrides: false,
    })
}

pub(crate) fn seal(tx: &dyn Transaction, f: &Fence, id: &NodeId, node: &ResolvedNode) -> Result<()> {
    if node.origin.is_some() {
        let proof = project(tx, f, id, node)?;
        if node.version.is_some()
            || node.state != tl_catalog::NodePlanState::Cached
            || node.snapshot_hash != proof.dependencies
            || node.execution.as_ref() != Some(&proof.execution)
        {
            return Err(Error::PlanStale);
        }
        seal_proof(tx, f, id, &proof.dependencies, proof.ports, proof.coverage, None)?;
    }
    Ok(())
}

/// Retain the latest selected commit per store in the header. Each entry
/// also has its exact origin so inherited siblings can pin older commits.
pub fn record_origins(manifest: &mut tl_owner::CommitManifest, mut prior: Map<Hash, Hash>) -> Result<()> {
    if !manifest.origin_stores.is_empty() {
        return Err(Error::PlanStale);
    }
    for node in std::mem::take(&mut manifest.nodes).into_values() {
        if let Some(origin) = node.origin {
            if node.state != tl_catalog::NodePlanState::Cached {
                return Err(Error::PlanStale);
            }
            prior.insert(origin.store.0, origin.commit);
        }
    }
    manifest.origin_stores = prior;
    Ok(())
}

/// A pulled generator is a pinned upstream input. It never grants a proof
/// that the current store executed that function or its downstream graph.
pub(super) fn generated(
    tx: &dyn Transaction,
    f: &Fence,
    origin: &Origin,
    id: &NodeId,
    hash: &str,
    root: tl_catalog::TableRoot,
    schema: tl_graph::Schema,
) -> Result<ResolvedNode> {
    let mut node = ResolvedNode {
        lineage_hash: id.0.clone(),
        canonical_op_hash: hash.into(),
        origin: Some(tl_catalog::Origin { store: origin.store.clone(), commit: origin.commit.clone() }),
        tables: Map::from([(String::new(), ResolvedTable { root: Some(root), schema, ready: None })]),
        state: tl_catalog::NodePlanState::Cached,
        ..Default::default()
    };
    let proof = project(tx, f, id, &node)?;
    node.execution = Some(proof.execution);
    node.snapshot_hash = proof.dependencies;
    seal(tx, f, id, &node)?;
    Ok(node)
}
