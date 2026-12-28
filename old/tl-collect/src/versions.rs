//! Every stored version of every output across history, for storage
//! accounting, and the payload objects one version consists of. Versions
//! share unchanged objects, so the caller counts each object once.
use crate::collector::Collector;
use tl_core::{Error, Map, Result, Set};
use tl_db::{Relation, Transaction};
use tl_owner::CommitManifest;
use tl_pack::Location;
use tl_run::{ArtifactId, CostPricing};

/// Accounting reads at most this many blocks per catalog transaction.
const BLOCK_PAGE: u64 = 64;
/// `blob_links` answers at most this many edges, for few columns at a time.
const LINKS: usize = 4096;
const LINK_BATCH: usize = 64;

/// One stored output as one run produced it and later commits kept it.
#[derive(Clone, Debug)]
pub struct Version {
    pub node: String,
    pub port: String,
    /// Absent for nodes without a separately cached result.
    pub execution: Option<String>,
    pub root: String,
    pub rows: u64,
    /// An editable source: collection never withdraws it.
    pub source: bool,
    /// Read from another store or an earlier version, not produced here.
    pub imported: bool,
    /// The commit of the run that computed it, or else the earliest one.
    pub commit: String,
    producer: bool,
    pub run_id: String,
    pub message: String,
    pub made_at: u64,
    /// The latest commit that holds it. A TTL counts from here.
    pub seen_at: u64,
    /// What the run that computed it cost, when prices and time are known.
    pub rebuild_usd: Option<f64>,
}

impl<S> Collector<'_, S> {
    /// Visit every commit's stored outputs, at most `limit` distinct ones.
    /// The flag reports outputs beyond the limit.
    pub fn versions(self, price: Option<&CostPricing>, limit: usize) -> Result<(Vec<Version>, bool)> {
        let mut found = Map::<(String, String, String), Version>::new();
        let mut truncated = false;
        let mut read = tl_history::Entries::default();
        let mut after = String::new();
        loop {
            let page = self.owner.read(|tx, _| tx.page(Relation::Commit, "", &after))?;
            let Some(last) = page.last() else { break };
            after.clone_from(last);
            for id in &page {
                let history = tl_history::history(self.owner);
                history.each_node(
                    id,
                    &mut read,
                    |_| Ok(()),
                    |header, entry| {
                        let node = &entry.node;
                        let lineage = tl_graph::LineageId(node.lineage_hash.clone());
                        let cost = price.zip(header.metrics.get(&lineage)).and_then(|(price, measured)| {
                            let usd = price
                                .resolve(None, &measured.placements)
                                .compute_usd(&measured.cost_sample());
                            (usd > 0.).then_some(usd)
                        });
                        let produced = entry.job.as_ref() == Some(&header.git.run_id);
                        let imported = node.origin.is_some() || node.version.is_some();
                        for (port, table) in &node.tables {
                            let Some(root) = &table.root else { continue };
                            let root_id = root.content.to_string();
                            let key = (
                                node.lineage_hash.clone(),
                                node.execution.clone().unwrap_or_else(|| root_id.clone()),
                                port.clone(),
                            );
                            if let Some(version) = found.get_mut(&key) {
                                version.observe(id, header, produced, cost);
                            } else if found.len() == limit {
                                truncated = true;
                            } else {
                                let version = Version {
                                    node: node.lineage_hash.clone(),
                                    port: port.clone(),
                                    execution: node.execution.clone(),
                                    root: root_id,
                                    rows: root.rows,
                                    source: entry.source,
                                    imported,
                                    commit: id.clone(),
                                    producer: produced,
                                    run_id: header.git.run_id.clone(),
                                    message: header.git.run_message.clone(),
                                    made_at: header.created_at,
                                    seen_at: header.created_at,
                                    rebuild_usd: cost,
                                };
                                found.insert(key, version);
                            }
                        }
                        Ok(())
                    },
                )?;
            }
        }
        Ok((found.into_values().collect(), truncated))
    }

    /// The column names of one table root, after visiting each payload object
    /// it references, blobs included, once with its size. Withdrawn objects
    /// are skipped. `budget` bounds the walk; the flag reports a cut.
    pub fn objects(
        self,
        root: &str,
        budget: usize,
        mut visit: impl FnMut(&ArtifactId, u64),
    ) -> Result<(Vec<String>, bool)> {
        let table = self.owner.read(|tx, _| tl_table::Table::open(tx, root))?;
        let names = table.schema.iter().map(|f| f.name.clone()).collect();
        let described: Set<usize> = (0..table.schema.len())
            .filter(|i| table.schema.get(*i).is_some_and(|f| f.ty.holds_descriptors()))
            .collect();
        let mut seen = Set::<ArtifactId>::new();
        let mut block = 0;
        while block < table.root.blocks {
            if seen.len() >= budget {
                return Ok((names, true));
            }
            let whole = self.owner.read(|tx, _| {
                let found = table.column_artifacts(tx, block..block.saturating_add(BLOCK_PAGE))?;
                let fresh: Vec<_> = found.into_iter().filter(|(_, id)| seen.insert(id.clone())).collect();
                sizes(tx, fresh.iter().map(|(_, id)| id), &mut visit)?;
                let links: Vec<&str> = fresh
                    .iter()
                    .filter(|(c, _)| described.contains(c))
                    .map(|(_, id)| id.0.as_str())
                    .collect();
                for batch in links.chunks(LINK_BATCH) {
                    let edges = tx.blob_links(batch)?;
                    if edges.len() > LINKS {
                        return Ok(false);
                    }
                    let mut blobs = Vec::new();
                    for edge in &edges {
                        let (blob, _) = edge.split_once(':').ok_or(Error::PlanStale)?;
                        let blob = ArtifactId(blob.into());
                        if seen.insert(blob.clone()) {
                            blobs.push(blob);
                        }
                    }
                    sizes(tx, blobs.iter(), &mut visit)?;
                }
                Ok(true)
            })?;
            if !whole {
                return Ok((names, true));
            }
            block = block.saturating_add(BLOCK_PAGE);
        }
        Ok((names, false))
    }
}

impl Version {
    /// Another commit holds the same version.
    fn observe(&mut self, id: &str, header: &CommitManifest, produced: bool, cost: Option<f64>) {
        if (produced, self.made_at) > (self.producer, header.created_at) {
            self.commit = id.into();
            self.producer = produced;
            self.run_id.clone_from(&header.git.run_id);
            self.message.clone_from(&header.git.run_message);
            self.made_at = header.created_at;
        }
        self.seen_at = self.seen_at.max(header.created_at);
        // Only the run that computed it measured the whole cost.
        self.rebuild_usd = match (self.rebuild_usd, cost) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
    }
}

/// Visit each of `ids` that still has a location, with its length.
fn sizes<'a>(
    tx: &dyn Transaction,
    ids: impl Iterator<Item = &'a ArtifactId>,
    visit: &mut impl FnMut(&ArtifactId, u64),
) -> Result<()> {
    let ids: Vec<&ArtifactId> = ids.collect();
    for chunk in ids.chunks(4096) {
        let keys: Vec<&str> = chunk.iter().map(|id| id.0.as_str()).collect();
        tx.locations(&keys, &mut |i, raw| {
            let location: Location = tl_db::decode(raw)?;
            visit(chunk[i], location.len);
            Ok(())
        })?;
    }
    Ok(())
}
