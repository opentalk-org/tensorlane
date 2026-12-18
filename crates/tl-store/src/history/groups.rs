//! An editable source can feed several reductions with the same grouping
//! keys but different value dependencies. Hash each key once per snapshot.
use super::Delta;
use crate::{
    db::{Relation, Transaction},
    selections,
};
use tl_catalog::GroupProjection;
use tl_core::{Hash, Map, Result, Set};
use tl_graph::NodeId;

fn field_key(source: &NodeId) -> String {
    format!("fields:{}", source.0)
}

pub(super) fn register_fields(tx: &dyn Transaction, source: &NodeId, fields: Vec<usize>) -> Result<()> {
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
pub(crate) fn field_sets(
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

pub(super) fn register(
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
pub(crate) struct Groups {
    groups: Map<Vec<usize>, Buckets>,
    patch: Option<Patch>,
}

pub(super) type Position = (u64, u64);
type Pair = (Hash, Hash);

/// Bound the extra work for consecutive edits independently of the size
/// of the immediate delta. The latter remains available without this patch.
pub(crate) struct Patch {
    remaining: usize,
    pub(super) fields: Set<usize>,
    pub(super) cells: Map<Position, Map<usize, Pair>>,
    pub(super) keys: Map<Vec<usize>, Map<Position, Pair>>,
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
        let patch = (!fields.is_empty()).then(|| Patch {
            remaining: 256,
            fields,
            cells: Map::new(),
            keys: Map::new(),
        });
        Ok(Self { groups, patch })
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
        Ok(())
    }

    pub fn save(self, tx: &dyn Transaction, epoch: u64, delta: &mut Delta) -> Result<()> {
        delta.patch = self.patch;
        let index = |keys| selections::buckets(tx, keys, epoch);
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
