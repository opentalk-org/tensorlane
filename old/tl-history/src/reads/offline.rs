//! Only a completed import publishes roots. A later fetch invalidates the
//! floating name. Its immutable revision remains available for offline use.
pub(crate) mod actors;
pub(crate) mod dependencies;
mod names;
pub(crate) mod native;
use crate::{
    commits::{Entry, entry_key, source_node},
    history::History,
    reads::{Commit, Map, query::QueryAccess},
};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, digest};
use tl_db::{Relation::Authority, Transaction, encode};
use tl_run::Origin;
use tl_table::Table;

#[derive(Serialize, Deserialize)]
struct Materialized {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    native: bool,
    origin: Origin,
    slice: Option<String>,
    tables: Map<String, Hash>,
    /// Columns of the tables whose copies call them otherwise.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    names: Map<String, tl_graph::Schema>,
}

fn current(tx: &dyn Transaction, name: &str) -> Result<Origin> {
    tx.get(Authority, &format!("origin/{name}"))?.ok_or(Error::PlanStale)
}

fn full(origin: &Origin) -> String {
    format!("offline/full/{}/{}", origin.store.0, origin.commit)
}

fn resolve(tx: &dyn Transaction, name: &str) -> Result<(String, Origin)> {
    let (alias, branch) = name.split_once(':').ok_or(Error::PlanStale)?;
    let mut canonical = name.to_owned();
    let mut origin = tx.get::<Origin>(Authority, &format!("origin/{name}"))?;
    if origin.is_none() {
        let prefix = format!("origin/{alias}:");
        let mut after = String::new();
        loop {
            let keys = tx.page(Authority, &prefix, &after)?;
            let Some(last) = keys.last() else { break };
            for key in &keys {
                if key
                    .split_once('/')
                    .and_then(|(_, name)| name.split_once('/'))
                    .is_some_and(|(_, b)| b == branch)
                {
                    if origin.is_some() {
                        return Err(tl_core::invalid("ambiguous --from, specify alias:project/branch"));
                    }
                    canonical = key["origin/".len()..].to_owned();
                    origin = tx.get(Authority, key)?;
                }
            }
            after.clone_from(last);
        }
    }
    let origin = origin.ok_or_else(|| Error::NotFound("no matching fetched project for --from".into()))?;
    Ok((canonical, origin))
}

pub fn tracked_seed(tx: &dyn Transaction, name: &str) -> Result<Hash> {
    let (_, origin) = resolve(tx, name)?;
    let Some(id) = tx.get::<Hash>(Authority, &full(&origin))? else {
        return crate::seed::proposed(tx, &origin)?
            .ok_or_else(|| Error::VersionGone("--from needs a full pull of the fetched commit".into()));
    };
    tx.get(Authority, &format!("offline/seed/{id}"))?
        .ok_or_else(|| Error::VersionGone("--from needs an exact editable input or generated source".into()))
}

impl<S> History<'_, S> {
    pub fn tracked(self, name: &str) -> Result<Origin> {
        self.owner.read(|tx, _| {
            tx.get(Authority, &format!("origin/{name}"))?
                .ok_or_else(|| Error::VersionGone(format!("unknown fetched reference {name}")))
        })
    }

    /// Git must already be durable. Concurrent fetches cannot regress a tracked branch
    /// or silently redirect an alias to another store.
    pub fn track(self, remote: &str, origin: &Origin, inputs: crate::seed::SeedInputs) -> Result<()> {
        self.owner.write(|tx, _| {
            let key = format!("origin/{remote}/{}", origin.branch);
            if let Some(old) = tx.get::<Origin>(Authority, &key)?
                && (old.store != origin.store
                    || old.generation > origin.generation
                    || old.generation == origin.generation
                        && (old.commit != origin.commit || old.git != origin.git))
            {
                return Err(tl_core::Error::PlanStale);
            }
            // A stale generation or an alias conflict must leave no preview
            // metadata behind, including the dependency and membership indexes.
            crate::seed::stage(tx, origin, inputs)?;
            dependencies::track(tx, remote, origin)?;
            tx.put(Authority, &key, origin)
        })
    }

    pub fn tracking(self, name: &str) -> Result<(String, Origin, Option<Hash>)> {
        self.owner.read(|tx, _| {
            let (name, origin) =
                if name.split_once('/').is_some_and(|(remote, _)| tl_run::remote_name(remote)) {
                    let origin = tx
                        .get(Authority, &format!("origin/{name}"))?
                        .ok_or_else(|| Error::VersionGone(format!("unknown fetched reference {name}")))?;
                    (name.to_owned(), origin)
                } else {
                    resolve(tx, name)?
                };
            let downloaded = tx.get(Authority, &full(&origin))?;
            Ok((name, origin, downloaded))
        })
    }

    pub fn publish_pull(
        self,
        name: &str,
        commit: &str,
        slice: Option<String>,
        tables: Map<String, Hash>,
        schemas: Map<String, tl_graph::Schema>,
        sources: Map<String, (tl_graph::NodeId, tl_graph::Schema, Hash)>,
    ) -> Result<Hash> {
        self.owner.write(|tx, f| {
            let origin = current(tx, name)?;
            if origin.commit != commit || tables.is_empty() {
                return Err(Error::PlanStale);
            }
            let names = names::differing(tx, &tables, schemas)?;
            let record = Materialized { native: false, origin, slice, tables, names };
            let id = record.publish(tx, name)?;
            if record.slice.is_none() && tx.lookup(Authority, &format!("offline/seed/{id}"))?.is_none() {
                dependencies::register(tx, &record)?;
                let mut entries = Map::new();
                let mut nodes = Map::new();
                let generated: Map<tl_graph::NodeId, (Hash, Hash)> = tx
                    .get(Authority, &format!("generated/{}", crate::seed::key(&record.origin)?))?
                    .unwrap_or_default();
                for (path, (lineage, schema, expected)) in sources {
                    let copy = record.tables.get(&path).ok_or(Error::PlanStale)?;
                    if let Some((root, hash)) = generated.get(&lineage) {
                        if *root != expected {
                            return Err(Error::PlanStale);
                        }
                        let Some(local) = tx.get::<Hash>(Authority, &format!("dependency/table/{copy}"))?
                        else {
                            continue;
                        };
                        let mut value = Table::open(tx, &local)?;
                        record.rename(&path, &mut value.schema)?;
                        if value.schema != schema {
                            return Err(Error::PlanStale);
                        }
                        dependencies::link(tx, &record.origin, &local)?;
                        let node = dependencies::generated(
                            tx,
                            f,
                            &record.origin,
                            &lineage,
                            hash,
                            value.root,
                            schema,
                        )?;
                        nodes.insert(
                            entry_key(&lineage),
                            Entry { node, op: Some(hash.clone()), ..Default::default() }.save(tx)?,
                        );
                        continue;
                    }
                    let Some(root) =
                        Table::open(tx, copy)?.imported_source(tx, &lineage, &schema, &expected)?
                    else {
                        // SQL can still serve the complete copy. Never publish a partial seed.
                        return Ok(id);
                    };
                    if dependencies::clean(tx, &record.origin)?.is_some()
                        && tx.lookup(Authority, &format!("dependency/table/{copy}"))?.is_none()
                    {
                        tx.put(Authority, &format!("dependency/table/{copy}"), &root.content)?;
                        dependencies::link(tx, &record.origin, &root.content)?;
                    }
                    entries.insert(lineage, (root, schema));
                }
                if !entries.is_empty() || !nodes.is_empty() {
                    let has_generated = !nodes.is_empty();
                    for (lineage, (root, schema)) in entries {
                        tx.put(Authority, &format!("offline/root/{}", root.content), &true)?;
                        let node = source_node(tx, f, &lineage, &root, schema)?;
                        nodes.insert(
                            entry_key(&lineage),
                            Entry { source: true, node, ..Default::default() }.save(tx)?,
                        );
                    }
                    record.seed(tx, &id, nodes, has_generated)?;
                }
            }
            Ok(id)
        })
    }
}

impl Materialized {
    /// Protect each physical root before exposing the SQL qualifier. Both
    /// projected downloads and native copies use this publication fence.
    fn publish(&self, tx: &dyn Transaction, name: &str) -> Result<Hash> {
        for root in self.tables.values() {
            Table::open(tx, root)?;
            if tl_owner::is_lost(tx, root)? {
                return Err(Error::PlanStale);
            }
            if self.native {
                dependencies::link(tx, &self.origin, root)?;
            } else {
                tx.put(Authority, &format!("offline/root/{root}"), &true)?;
            }
        }
        let bytes = encode(self)?;
        let id = digest("offline-input-v1", [&bytes]);
        tx.save(Authority, &format!("offline/commit/{id}"), &bytes)?;
        if self.slice.is_none() {
            let key = full(&self.origin);
            if let Some(old) = tx.get::<Hash>(Authority, &key)?
                && old != id
                && !self.completes(tx, &old)?
            {
                return Err(Error::PlanStale);
            }
            tx.put(Authority, &key, &id)?;
            tx.put(Authority, &format!("offline/latest/{name}"), &id)?;
        }
        Ok(id)
    }

    /// Like an initial edit this has no local Git run or branch head.
    /// The immutable offline ID binds it to the imported revision.
    fn seed(&self, tx: &dyn Transaction, id: &str, nodes: Map<String, Hash>, generated: bool) -> Result<()> {
        let mut seed = Commit::default();
        seed.nodes.update_history(tx, nodes)?;
        if generated {
            seed.header.origin_stores.insert(self.origin.store.0.clone(), self.origin.commit.clone());
            seed.header.status = "complete".into();
        } else {
            seed.header.status = "edit".into();
        }
        seed.header.git.git_sha = self.origin.git.as_str().into();
        let revision = crate::seed::publish(tx, self.origin.clone(), seed, id)?;
        tx.put(Authority, &format!("offline/seed/{id}"), &revision)
    }
}

impl<S> QueryAccess<S> {
    /// Only requested tables in the published manifest confer scan rights.
    pub fn offline(
        &mut self,
        alias: &str,
        names: &[&str],
    ) -> Result<Option<(Hash, Map<String, tl_work::ReadBinding>)>> {
        let loaded = self.store.read(|tx, f| {
            self._snapshot.check(f)?;
            let id = if alias.contains(':') {
                let origin = current(tx, alias)?;
                tx.get(Authority, &full(&origin))?.ok_or(Error::PlanStale)?
            } else {
                alias.to_owned()
            };
            let Some(record) = tx.get::<Materialized>(Authority, &format!("offline/commit/{id}"))? else {
                return Ok(None);
            };
            if digest("offline-input-v1", [encode(&record)?]) != id {
                return Err(Error::PlanStale);
            }
            let mut selected = Map::new();
            for &name in names {
                let root = record.tables.get(name).ok_or_else(|| Error::VersionGone(name.into()))?;
                let mut t = Table::open(tx, root)?;
                record.rename(name, &mut t.schema)?;
                if record.native {
                    t.schema.extend(tl_graph::ROW_COLUMNS.map(|(name, ty)| tl_graph::Field::new(name, ty)));
                }
                selected.insert(
                    name.to_owned(),
                    tl_work::ReadBinding {
                        root: root.clone(),
                        rows: t.root.rows,
                        fields: t.schema,
                        inline: t.inline_rows,
                        sources: Vec::new(),
                        columns: Vec::new(),
                    },
                );
            }
            Ok(Some((id, selected)))
        })?;
        if let Some((_, tables)) = &loaded {
            self.roots.extend(tables.values().map(|binding| binding.root.clone()));
        }
        Ok(loaded)
    }
}

impl<S> QueryAccess<S> {
    /// Foreign scans use private assignment keys distinct from local content hashes.
    pub fn include_remote(&mut self, prefix: &str, grants: tl_pack::QueryGrants) -> Result<()> {
        if self.inspection.is_some() {
            return Err(Error::PlanStale);
        }
        self.remote.get_or_insert_default().merge(prefix, grants)
    }

    /// An embedded download worker cannot mix a local root into its foreign scan.
    pub fn download(mut self, mut reads: tl_pack::QueryGrants, name: &str, path: &str) -> Result<Self> {
        if !self.roots.is_empty()
            || self.inspection.is_some()
            || self.remote.is_some()
            || !reads.metadata.is_empty()
        {
            return Err(Error::PlanStale);
        }
        // An older complete copy of this exact origin may still contain
        // authorized byte-identical column extents. Only read them on demand.
        self.store.read(|tx, f| {
            self._snapshot.check(f)?;
            let Some(id) = tx.get::<Hash>(Authority, &format!("offline/latest/{name}"))? else {
                return Ok(());
            };
            let Some(record) = tx.get::<Materialized>(Authority, &format!("offline/commit/{id}"))? else {
                return Ok(());
            };
            if record.origin.store != current(tx, name)?.store
                || digest("offline-input-v1", [encode(&record)?]) != id
            {
                return Ok(());
            }
            let Some(root) = record.tables.get(path) else { return Ok(()) };
            let t = Table::open(tx, root)?;
            if t.root.blocks.saturating_mul(t.schema.len() as u64) > 2048 {
                return Ok(());
            }
            let mut ids = tl_core::Set::new();
            let mut next = Some(tl_table::Extents::Block(0));
            while let Some(start) = next {
                let (more, after) = t.direct_artifacts(tx, start)?;
                ids.extend(more);
                if ids.len() > 2048 {
                    return Ok(());
                }
                next = after;
            }
            let mut local = Map::new();
            let ids = ids.iter().map(|id| id.0.as_str()).collect::<Vec<_>>();
            tx.locations(&ids, &mut |_, bytes| {
                let p: tl_pack::Location = tl_db::decode(bytes)?;
                local.insert(p.checksum.clone(), p);
                Ok(())
            })?;
            for grant in reads.columns() {
                if let Some(p) = local.get(grant.checksum()).filter(|p| p.len == grant.bytes()) {
                    grant.local = Some(Box::new(p.clone()));
                }
            }
            Ok(())
        })?;
        self.remote = Some(tl_table::IssuedGrants::pulled(reads));
        Ok(self)
    }
}

impl<S: tl_storage::ObjectStore + Clone + 'static> QueryAccess<S> {
    pub(super) fn read_remote(
        &self,
        remote: &tl_table::IssuedGrants,
        request: tl_work::Scan<'_>,
    ) -> futures::stream::BoxStream<'static, Result<arrow_array::RecordBatch>> {
        if !remote.pulling || self.store.payloads().objects().namespace().is_some() {
            return remote.scan(request);
        }
        let store = self.store.clone();
        remote.scan_with(request, move |grant| {
            let store = store.clone();
            async move {
                match grant.local {
                    Some(location) => store.ranges(&[*location]).await?.pop().ok_or(Error::PlanStale),
                    None => grant.download().await,
                }
            }
        })
    }
}
