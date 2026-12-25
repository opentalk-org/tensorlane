//! An editable source can feed several reductions with the same grouping
//! keys but different value dependencies. Hash each key once per snapshot.
use serde::{Deserialize, Serialize};
use tl_catalog::{GroupProjection, TableRoot};
use tl_core::{Hash, Map, Result, Set};
use tl_db::{Relation, Transaction};
use tl_graph::NodeId;
use tl_work::WorkIndex;

fn field_key(source: &NodeId) -> String {
    format!("fields:{}", source.0)
}

pub fn register_fields(tx: &dyn Transaction, source: &NodeId, fields: Vec<usize>) -> Result<()> {
    if fields.len() > 1 {
        let key = field_key(source);
        let mut sets: Set<Vec<usize>> = tx.get(Relation::Group, &key)?.unwrap_or_default();
        if sets.insert(fields) {
            tx.put(Relation::Group, &key, &sets)?;
        }
    }
    Ok(())
}

/// Only unions requested by sealed consumers can narrow work. Intersect
/// them with the actual changed ordinals and deduplicate the result.
pub fn field_sets(
    tx: &dyn Transaction,
    source: &NodeId,
    changed: usize,
    contains: impl Fn(&usize) -> bool,
) -> Result<Set<Vec<usize>>> {
    if changed < 3 {
        return Ok(Set::new());
    }
    let sets: Set<Vec<usize>> = tx.get(Relation::Group, &field_key(source))?.unwrap_or_default();
    let mut selected = Set::new();
    for mut fields in sets {
        fields.retain(&contains);
        if fields.len() > 1 && fields.len() < changed {
            selected.insert(fields);
        }
    }
    Ok(selected)
}

fn projections(source: &NodeId) -> String {
    format!("bucket-fields:{}", source.0)
}

pub fn register_groups(
    tx: &dyn Transaction,
    source: &NodeId,
    grouping: Vec<usize>,
    fields: Vec<usize>,
) -> Result<()> {
    let mut groups: Set<Vec<usize>> = tx.get(Relation::Group, &source.0)?.unwrap_or_default();
    if groups.insert(grouping.clone()) {
        tx.put(Relation::Group, &source.0, &groups)?;
    }
    let key = projections(source);
    let mut sets: Set<GroupProjection> = tx.get(Relation::Group, &key)?.unwrap_or_default();
    if sets.insert((grouping, fields)) {
        tx.put(Relation::Group, &key, &sets)?;
    }
    Ok(())
}

#[derive(Default)]
struct Buckets {
    all: Set<Hash>,
    projected: Map<Vec<usize>, Set<Hash>>,
}

#[derive(Default)]
pub struct Groups {
    groups: Map<Vec<usize>, Buckets>,
    patch: Option<GroupPatch>,
}

pub type Position = (u64, u64);
type Pair = (Hash, Hash);

/// Transient per-edit capture cap (~a few MiB); persisted records still enforce MAX_PAGE (64 KiB) / MAX_RECORD (1 MiB).
pub(crate) use tl_stream::PATCH_BUDGET;

/// Bound the extra work for consecutive edits independently of the size
/// of the immediate delta. The latter remains available without this patch.
pub struct GroupPatch {
    remaining: usize,
    pub fields: Set<usize>,
    pub cells: Map<Position, Map<usize, Pair>>,
    pub keys: Map<Vec<usize>, Map<Position, Pair>>,
}

impl Groups {
    pub fn load(tx: &dyn Transaction, source: &NodeId, patch: bool) -> Result<Self> {
        let groups: Set<Vec<usize>> = tx.get(Relation::Group, &source.0)?.unwrap_or_default();
        let mut groups: Map<_, _> = groups.into_iter().map(|g| (g, Buckets::default())).collect();
        let mut fields = Set::new();
        if patch && !groups.is_empty() {
            let sets: Set<GroupProjection> =
                tx.get(Relation::Group, &projections(source))?.unwrap_or_default();
            for (grouping, projected) in sets {
                if let Some(buckets) = groups.get_mut(&grouping) {
                    fields.extend(projected.iter().copied());
                    buckets.projected.insert(projected, Set::new());
                }
            }
        }
        let patch = (!fields.is_empty()).then(|| GroupPatch {
            remaining: PATCH_BUDGET,
            fields,
            cells: Map::new(),
            keys: Map::new(),
        });
        Ok(Self { groups, patch })
    }

    pub fn discard_patch(&mut self) {
        self.patch = None;
    }

    pub fn patch_fields(&self) -> Vec<usize> {
        self.patch.as_ref().map(|p| p.fields.iter().copied().collect()).unwrap_or_default()
    }

    pub fn tracks_field(&self, field: usize) -> bool {
        self.patch.as_ref().is_some_and(|p| p.fields.contains(&field))
    }

    pub fn groupings(&self) -> impl Iterator<Item = &Vec<usize>> {
        self.groups.keys()
    }

    pub fn columns(&self) -> impl Iterator<Item = &usize> {
        self.groups.keys().flatten()
    }

    pub fn capture(
        &mut self,
        block: u64,
        column: usize,
        rows: &[u64],
        changed: &[bool],
        mut values: impl FnMut(usize, usize) -> Result<Pair>,
    ) -> Result<()> {
        let Some(patch) = self.patch.as_mut().filter(|p| p.fields.contains(&column)) else {
            return Ok(());
        };
        let count = changed.iter().filter(|&&c| c).count();
        if count > patch.remaining {
            self.patch = None;
            return Ok(());
        }
        patch.remaining -= count;
        for (i, &row) in rows.iter().enumerate().filter(|(i, _)| changed[*i]) {
            patch.cells.entry((block, row)).or_default().insert(column, values(row as usize, i)?);
        }
        Ok(())
    }

    pub fn membership(&mut self, mut keys: impl FnMut(&[usize]) -> Result<Vec<Hash>>) -> Result<()> {
        self.patch = None;
        for (columns, buckets) in &mut self.groups {
            buckets.projected.clear();
            buckets.all.extend(keys(columns)?);
        }
        self.trim();
        Ok(())
    }

    fn trim(&mut self) {
        // Drop the entire optional index on overflow. A partial set of
        // bucket IDs could otherwise restore stale values.
        let mut budget = 65_536;
        self.groups.retain(|_, b| {
            let used = b.all.len() + b.projected.values().map(Set::len).sum::<usize>();
            if used > budget || b.all.len() > 4096 {
                return false;
            }
            budget -= used;
            true
        });
    }

    pub fn track(
        &mut self,
        block: u64,
        rows: &[u64],
        changes: &Map<usize, Map<u64, Vec<u64>>>,
        mut keys: impl FnMut(&[usize]) -> Result<Vec<Hash>>,
    ) -> Result<()> {
        for (columns, buckets) in &mut self.groups {
            let keys = keys(columns)?;
            if self.patch.as_ref().is_some_and(|p| rows.len() > p.remaining) {
                self.patch = None;
            }
            if let Some(patch) = &mut self.patch {
                patch.remaining -= rows.len();
                let pairs = patch.keys.entry(columns.clone()).or_default();
                for (&row, key) in rows.iter().zip(&keys) {
                    let pair = pairs.entry((block, row)).or_insert_with(|| (key.clone(), key.clone()));
                    pair.1.clone_from(key);
                }
            }
            for (fields, selected) in &mut buckets.projected {
                for (&row, key) in rows.iter().zip(&keys) {
                    if fields.iter().any(|field| {
                        changes
                            .get(field)
                            .and_then(|blocks| blocks.get(&block))
                            .is_some_and(|positions| positions.binary_search(&row).is_ok())
                    }) {
                        selected.insert(key.clone());
                    }
                }
            }
            buckets.all.extend(keys);
        }
        self.trim();
        Ok(())
    }

    pub fn save(self, tx: &dyn Transaction, epoch: u64, delta: &mut GroupDelta) -> Result<()> {
        delta.patch = self.patch;
        let index = |keys| tl_owner::select_buckets(tx, keys, epoch);
        for (grouping, buckets) in self.groups {
            for (fields, keys) in buckets.projected {
                // Every projected key is in the union, even when multiple rows
                // in the same bucket changed different values.
                if !keys.is_empty() && keys.len() < buckets.all.len() {
                    delta.projected_groups.push(((grouping.clone(), fields), index(keys)?));
                }
            }
            if !buckets.all.is_empty() {
                delta.groups.push((grouping, index(buckets.all)?));
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
pub struct GroupDelta {
    pub before: TableRoot,
    pub selection: WorkIndex,
    pub append: bool,
    /// A growing upsert changes old cells and appends complete new blocks.
    /// Combine these positions per observer before persisting the entry.
    #[serde(skip)]
    pub tail: Option<(Set<usize>, WorkIndex)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<(Vec<usize>, WorkIndex)>,
    pub groups: Vec<(Vec<usize>, WorkIndex)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub projected_groups: Vec<(GroupProjection, WorkIndex)>,
    /// Short-lived inputs to pending observers during this edit only.
    #[serde(skip)]
    pub patch: Option<GroupPatch>,
}
