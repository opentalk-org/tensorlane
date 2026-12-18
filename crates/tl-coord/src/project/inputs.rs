//! Translate versioned names through their own source revisions. Open one
//! header per distinct ref. The catalog probe sees immutable commit IDs.
use super::preview;
use tl_catalog::{ProbeResult, ProbeSpec};
use tl_core::{Error, Map, Result, Set, digest};
use tl_graph::{Compilation, NodeId, SourceMap, TargetPort};
use tl_plan::PlanRequest;
use tl_repo::{GitRepository, GitVfs};
use tl_run::{Caller, GitRevision};
use tl_store::{Catalog, PlanningBase};

pub(crate) struct Bindings<'a> {
    pub repo: &'a GitRepository,
    pub caller: &'a Caller,
    pub names: &'a mut SourceMap,
    pub prior: Option<&'a SourceMap>,
    pub source: &'a GitVfs,
    pub lookups: Set<(NodeId, String)>,
}

pub(super) fn authorize(base: &PlanningBase) -> Result<()> {
    if !base.manifest.origin_stores.is_empty() {
        return Err(Error::PermissionDenied("origin grants required for this snapshot".into()));
    }
    Ok(())
}

pub(super) fn historical(repo: &GitRepository, base: &PlanningBase) -> Result<Compilation> {
    authorize(base)?;
    let git = &base.manifest.git;
    if git.git_sha.is_empty() || git.deps_overridden {
        return Err(Error::VersionGone("archived source or dependency pins unavailable".into()));
    }
    preview::archived(repo, GitRevision::parse(&git.git_sha)?)
}

pub(super) fn source_map(repo: &GitRepository, base: &PlanningBase) -> Result<SourceMap> {
    let mut old = historical(repo, base)?;
    tl_plan::resolve_historical(&base.snapshot(), &old.graph, &mut old.names)?;
    Ok(old.names)
}

impl Bindings<'_> {
    pub(crate) async fn pin(
        &self,
        catalog: &impl Catalog,
        base: &PlanningBase,
        request: &PlanRequest,
        spec: &mut ProbeSpec,
    ) -> Result<()> {
        spec.nodes.extend(self.lookups.iter().map(|(node, _)| node.clone()));
        let mut versions = Map::<String, Vec<_>>::new();
        for (id, (target, reference)) in &mut spec.versions {
            versions.entry(reference.clone()).or_default().push((id, target, reference));
        }
        let branch = request.branch.as_deref().ok_or(Error::PlanStale)?;
        for (reference, requests) in versions {
            let name = if reference == branch {
                base.destination.as_ref().ok_or_else(|| Error::VersionGone(reference.clone()))?
            } else {
                &reference
            };
            let other;
            let pinned = if *name == base.manifest.id || request.from_ref.as_ref() == Some(name) {
                base
            } else {
                other = catalog.base(self.caller, branch, Some(name), None, &Set::new()).await?;
                &other
            };
            authorize(pinned)?;
            let archived;
            let old = if let Some(names) = self.prior.filter(|_| pinned.manifest.id == base.manifest.id) {
                Some(names)
            } else if pinned.manifest.git.git_sha.is_empty() {
                // Initial editable commits have no archived program. Only the
                // exact original lineage and a valid proof can match.
                None
            } else {
                archived = source_map(self.repo, pinned)?;
                Some(&archived)
            };
            for (id, target, resolved) in requests {
                if let Some(paths) = self.names.historical.get(id)
                    && let Some(map) = old
                {
                    *target = resolve(paths, map, target)?;
                }
                resolved.clone_from(&pinned.manifest.id);
            }
        }
        Ok(())
    }

    pub(crate) fn verify(self, spec: &ProbeSpec, probe: &mut ProbeResult) -> Result<()> {
        for (id, file) in &spec.external {
            let oid = self
                .source
                .blob_id(&file.uri)
                .ok_or_else(|| Error::VersionGone(format!("missing verified external input for {id}")))?;
            let version = digest("git-input", [&id.0, &file.format, &file.schema_hash, oid]);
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

fn resolve(paths: &Set<String>, names: &SourceMap, target: &TargetPort) -> Result<TargetPort> {
    let mut found = None;
    for name in paths {
        let table = names
            .tables
            .get(name)
            .filter(|t| !t.ephemeral && t.row.port == target.port)
            .ok_or_else(|| Error::VersionGone(name.clone()))?;
        if found.as_ref().is_some_and(|previous| *previous != table.row.target()) {
            return Err(Error::VersionGone("ambiguous historical binding".into()));
        }
        found = Some(table.row.target());
    }
    found.ok_or(Error::PlanStale)
}
