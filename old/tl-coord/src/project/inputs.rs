//! Translate versioned names through their own source revisions. Open one
//! header per distinct ref. The catalog probe sees immutable commit IDs.
use super::{Project, preview};
use std::{path::PathBuf, pin::Pin, sync::Arc};
use tl_catalog::{ProbeResult, ProbeSpec};
use tl_core::{Error, Map, Result, Set, digest};
use tl_graph::{Compilation, NodeId, SourceMap, TargetPort};
use tl_plan::PlanRequest;
use tl_repo::{GitRepository, GitVfs};
use tl_run::{Caller, GitRevision};
use tl_store::{Catalog, PlanningBase};

type Response = Pin<Box<dyn Future<Output = Result<String>> + Send>>;
pub(super) type Probe = Arc<dyn Fn(String, String) -> Response + Send + Sync>;
pub type LocalLimits = (
    tl_job::Capacity,
    fn(&std::path::Path, bool) -> Result<tl_run::NodeUsage>,
    fn(String, String) -> Response,
);

pub(crate) struct Archives {
    pub local: PathBuf,
    probe: Option<Probe>,
    embedded: bool,
    pub directory: PathBuf,
}

impl<S> Project<S> {
    pub fn with_input_probe(
        mut self,
        probe: impl Fn(String, String) -> Response + Send + Sync + 'static,
    ) -> Self {
        self.remote_probe = Some(Arc::new(probe));
        self
    }

    pub(super) fn archives(&self) -> Archives {
        Archives {
            local: self.repository.clone(),
            directory: self.store_directory.clone(),
            embedded: self.local_limits.is_some(),
            probe: self
                .local_limits
                .as_ref()
                .map(|n| Arc::new(n.2) as Probe)
                .or_else(|| self.remote_probe.clone()),
        }
    }
}

impl Archives {
    pub(super) fn diff(
        &self,
        headers: &[tl_store::CommitManifest; 2],
        mut emit: impl FnMut(String) -> Result<()>,
    ) -> Result<()> {
        let [a, b] = headers.each_ref().map(|h| GitRevision::parse(&h.git.git_sha));
        let left = self.open(&headers[0])?;
        let right =
            headers.iter().any(|h| h.offline.is_some()).then(|| self.open(&headers[1])).transpose()?;
        left.compare_revisions([a?, b?], right.as_ref().unwrap_or(&left), &mut emit)?;
        let [old, new] = headers.each_ref().map(|h| &h.overrides);
        if old == new {
            return Ok(());
        }
        let archive = GitRepository::open(&self.directory.join("overrides"))?;
        for alias in old.keys().chain(new.keys().filter(|k| !old.contains_key(*k))) {
            let pair = [old.get(alias), new.get(alias)];
            if pair[0] == pair[1] {
                continue;
            }
            let mut ids = Vec::new();
            for (sign, value) in ['-', '+'].into_iter().zip(pair) {
                let Some(source) = value else { continue };
                if archive.stage_source(source, None)?.is_some() {
                    return Err(Error::VersionGone("missing archived override".into()));
                }
                let (tl_run::Preview::Commit(id) | tl_run::Preview::Tree(id)) = source;
                emit(format!("{sign}@{alias}/ {}\n", id.as_str()))?;
                ids.push(id.clone());
            }
            if let Ok(revisions) = ids.try_into() {
                archive.compare_revisions(revisions, &archive, &mut emit)?;
            }
        }
        Ok(())
    }

    pub(super) fn origin_path(&self, store: &tl_run::StoreId) -> PathBuf {
        self.directory.join("origins").join(digest("origin", [&store.0]))
    }

    pub(super) fn mirror(&self, origin: &tl_run::Origin) -> Result<GitRepository> {
        let path = self.origin_path(&origin.store);
        let repo = GitRepository::open(&path)?;
        if !repo.bare() || repo.root() != path.canonicalize().map_err(tl_core::runtime)? {
            return Err(Error::VersionGone("missing archived origin".into()));
        }
        Ok(repo)
    }

    pub(super) fn open(&self, manifest: &tl_store::CommitManifest) -> Result<GitRepository> {
        match &manifest.offline {
            Some(origin) if origin.git.as_str() == manifest.git.git_sha => self.mirror(origin),
            Some(_) => Err(Error::PlanStale),
            None => GitRepository::open(&self.local),
        }
    }
}

pub(crate) struct Bindings<'a> {
    pub names: &'a mut SourceMap,
    pub source: &'a GitVfs,
    pub lookups: Set<(NodeId, String)>,
    pub archives: &'a Archives,
}

/// A short-lived proof for this immutable header only. It cannot authorize
/// object access or replace the store's live grant and ownership checks.
pub(super) struct Authorized<'a>(pub(super) &'a PlanningBase);

pub(super) fn authorize(base: &PlanningBase) -> Result<Authorized<'_>> {
    if base.manifest.origin_stores != base.local_origins {
        return Err(Error::PermissionDenied("origin grants required for this snapshot".into()));
    }
    Ok(Authorized(base))
}

pub(super) fn historical(repo: &Archives, Authorized(base): Authorized<'_>) -> Result<preview::Compiled> {
    let git = &base.manifest.git;
    let overrides = &base.manifest.overrides;
    if git.git_sha.is_empty() || git.deps_overridden == overrides.is_empty() {
        return Err(Error::VersionGone("archived source or dependency pins unavailable".into()));
    }
    let local = repo.open(&base.manifest)?;
    let revision = GitRevision::parse(&git.git_sha)?;
    let mut proposal = if overrides.is_empty() {
        preview::archived(&local, revision)?
    } else {
        let source = local.at_preview(&tl_run::Preview::Commit(revision))?;
        let cfg = tl_lang::project_manifest(&source, None)?;
        preview::compile_with(
            &local,
            source,
            &cfg,
            false,
            None,
            overrides,
            Some((&repo.directory, &Map::new())),
        )?
    };
    restrict(&mut proposal.current.names, &base.manifest.version_limits)?;
    proposal.current = tl_plan::restore_versions(proposal.current, &base.manifest.versions)?;
    let names = &mut proposal.current.names;
    if !names.unresolved.is_empty() {
        let missing = &names.unresolved;
        retain_fields(&mut names.tables, |name, field, _| !missing.contains(&format!("{name}.{field}")));
    }
    Ok(proposal)
}

pub(super) fn source_map(repo: &Archives, header: Authorized<'_>) -> Result<SourceMap> {
    Ok(resolved(repo, header)?.names)
}
pub(super) fn resolved(repo: &Archives, header: Authorized<'_>) -> Result<Compilation> {
    let base = header.0;
    let mut old = historical(repo, header)?.current;
    tl_plan::resolve_graph(&base.snapshot(), &mut old)?;
    Ok(old)
}

/// A stored port can back multiple aliases. Restrict each occurrence
/// before equal historical nodes merge, including all references to it.
pub(super) fn restrict(names: &mut SourceMap, limits: &Map<u64, Set<usize>>) -> Result<()> {
    if limits.is_empty() {
        return Ok(());
    }
    let by_node: Map<_, _> = names
        .historical
        .keys()
        .enumerate()
        .filter_map(|(i, node)| limits.get(&(i as u64)).map(|fields| (node, fields)))
        .collect();
    if by_node.len() != limits.len() {
        return Err(Error::PlanStale);
    }
    retain_fields(&mut names.tables, |_, _, r| {
        by_node.get(&r.node).is_none_or(|fields| r.column.is_some_and(|i| fields.contains(&i)))
    });
    Ok(())
}

fn retain_fields(
    tables: &mut Map<String, tl_graph::PortRef>,
    keep: impl Fn(&str, &str, &tl_graph::InputRef) -> bool,
) {
    for (name, table) in tables {
        let old = table.columns.len();
        table.columns.retain(|field, input| keep(name, field, input));
        if old != table.columns.len() {
            table.schema.retain(|f| table.columns.contains_key(&f.name));
            table.temp.retain(|field| table.columns.contains_key(field));
            table.column_origins.retain(|field, _| table.columns.contains_key(field));
        }
    }
}

pub(super) struct Pins {
    pub targets: Map<NodeId, (TargetPort, String)>,
    pub limits: Map<u64, Set<usize>>,
}

/// One immutable commit per distinct selected reference. Resolve all
/// selected names before we can merge versioned nodes or their consumers.
pub(super) async fn resolve(
    catalog: &impl Catalog,
    repo: &Archives,
    caller: &Caller,
    (base, prior): (&PlanningBase, Option<&SourceMap>),
    request: &PlanRequest,
    names: &SourceMap,
    versions: tl_plan::VersionInputs,
) -> Result<Pins> {
    let mut pins = Map::new();
    let branch = request.branch.as_deref().ok_or(Error::PlanStale)?;
    let mut limited = Map::new();
    for (reference, requests) in versions.references {
        let name = if reference == branch {
            base.destination.as_ref().ok_or_else(|| Error::VersionGone(reference.clone()))?
        } else {
            &reference
        };
        let other;
        let pinned = if *name == base.manifest.id || request.from_ref.as_ref() == Some(name) {
            base
        } else {
            other = catalog.base(caller, branch, Some(name), None, &Set::new()).await?;
            &other
        };
        let header = authorize(pinned)?;
        let archived;
        let old = if let Some(names) = prior.filter(|_| pinned.manifest.id == base.manifest.id) {
            Some(names)
        } else if pinned.manifest.git.git_sha.is_empty() {
            // Initial editable commits have no archived program. Only the
            // exact original lineage and a valid proof can match.
            None
        } else {
            archived = source_map(repo, header)?;
            Some(&archived)
        };
        for (id, source) in requests {
            let mut target = source;
            if let Some(paths) = names.historical.get(&id)
                && !paths.is_empty()
                && let Some(map) = old
            {
                if paths.len() != 1 {
                    return Err(Error::PlanStale);
                }
                let name = paths.first().ok_or(Error::PlanStale)?;
                let required = versions.columns.get(&id).ok_or(Error::PlanStale)?;
                let (producer, visible) = archived_target(map, name, required)
                    .filter(|(t, _)| t.port == target.port)
                    .ok_or_else(|| Error::VersionGone(name.clone()))?;
                if let Some(fields) = visible
                    && fields.len() < request.graph.nodes[&id].outputs[""].len()
                {
                    limited.insert(id.clone(), fields);
                }
                target = producer;
            }
            pins.insert(id, (target, pinned.manifest.id.clone()));
        }
    }
    let limits = if limited.is_empty() {
        Map::new()
    } else {
        names
            .historical
            .keys()
            .enumerate()
            .filter_map(|(i, id)| limited.remove(id).map(|fields| (i as u64, fields)))
            .collect()
    };
    Ok(Pins { targets: pins, limits })
}

fn archived_target(
    map: &SourceMap,
    name: &str,
    required: &Set<usize>,
) -> Option<(TargetPort, Option<Set<usize>>)> {
    if map.unresolved.contains(name) {
        return None;
    }
    if let Some(table) = map.tables.get(name) {
        // The archived name may be a strict subset of the stored port.
        // An extended field is bound by its own occurrence below.
        let visible = table
            .columns
            .iter()
            .filter(|(field, input)| {
                !table.temp.contains(*field) && input.node == table.row.node && input.port == table.row.port
            })
            .filter_map(|(_, input)| input.column)
            .collect::<Set<_>>();
        return (!table.ephemeral && required.is_subset(&visible))
            .then(|| (table.row.target(), Some(visible)));
    }
    let (parent, field) = name.rsplit_once('.')?;
    let table = map.tables.get(parent)?;
    if table.ephemeral || table.temp.contains(field) || map.unresolved.contains(parent) {
        return None;
    }
    let input = table.columns.get(field)?;
    required.iter().all(|&i| input.column == Some(i)).then(|| (input.target(), None))
}

impl Bindings<'_> {
    pub(crate) async fn verify(self, spec: &ProbeSpec, probe: &mut ProbeResult) -> Result<()> {
        for (id, file) in &spec.external {
            let version = if file.uri.starts_with('/') || file.uri.starts_with("file://") {
                let read =
                    self.archives.probe.as_ref().filter(|_| self.archives.embedded).ok_or_else(|| {
                        Error::PermissionDenied("external path requires the embedded node".into())
                    })?;
                let proof = read(file.uri.clone(), file.format.clone()).await?;
                digest("local-input-v1", [&id.0, &file.format, &file.schema_hash, &proof])
            } else if file.uri.contains("://") {
                // A probe node checks the version once and returns the
                // source identity, reading the footer only when it changed.
                let source = if let Some(read) = self.archives.probe.as_ref() {
                    read(file.uri.clone(), file.format.clone()).await?
                } else {
                    let input = tl_store::RemoteInput::probe(&file.uri).await?;
                    if input.ranges {
                        return Err(tl_core::invalid("missing input probe node"));
                    }
                    input.source("")
                };
                if source.len() != 64 {
                    return Err(Error::PlanStale);
                }
                tl_store::RemoteInput::compose(&id.0, &file.format, &file.schema_hash, &source)
            } else {
                let oid = self
                    .source
                    .blob_id(&file.uri)
                    .ok_or_else(|| Error::VersionGone(format!("missing verified external input for {id}")))?;
                digest("git-input", [&id.0, &file.format, &file.schema_hash, oid])
            };
            probe.external_versions.insert(id.clone(), version);
        }
        for (id, port) in self.lookups {
            let valid =
                probe.certificates.get(&id).is_some_and(|p| p.sealed() && p.available.contains(&port));
            if !valid {
                return Err(Error::VersionGone("unavailable cache subquery input".into()));
            }
        }
        Ok(())
    }
}
