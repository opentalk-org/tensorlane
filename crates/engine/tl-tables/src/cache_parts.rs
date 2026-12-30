//! What the unit cache takes, and which operations computed that.
use tl_core::{Hash, Map, Result};
use tl_storage::SlabTier;
use tl_types::{Completion, decode_cbor};

use crate::commit::table_version;
use crate::store::TableStore;
use crate::walk::{Parts, Tree};

impl TableStore {
    /// `add_parts` for all results that the unit cache can still give to a run. Returns the new bytes of each operation.
    /// `known` has the operations behind versions of tables, for entries that do not name theirs.
    pub async fn add_cache_parts_by_op(
        &self,
        known: &Map<Hash, Hash>,
        parts: &mut Parts,
    ) -> Result<Map<Option<Hash>, u64>> {
        let (store, mut found) = (self.with_origins(&[]), Map::<_, u64>::new());
        let Some(root) = store.cache_root().await?.0 else { return Ok(found) };
        let mut credit = |op_hash: Option<Hash>, new: Parts| {
            let bytes = found.entry(op_hash).or_default();
            *bytes = bytes.saturating_add(new.bytes());
        };
        let mut queue = vec![(Tree::Cache, root)];
        while !queue.is_empty() {
            let leaves = store.next_leaves(&mut queue, &mut parts.walked).await?;
            for (key, value) in leaves.into_iter().flat_map(|(_, entries)| entries) {
                if let Some(extents) = store.reuse_extents(&key, &value, SlabTier::Bypass).await? {
                    for (extent, op_hash) in extents {
                        credit(op_hash, store.add_extent(&extent, parts));
                    }
                    continue;
                }
                let mut unit: Completion = decode_cbor(&value)?;
                let mut op_hash = unit.op_hash.take();
                for port in &unit.ports {
                    if op_hash.is_none() {
                        op_hash = known.get(&table_version(&port.table)?).cloned();
                    }
                }
                parts.walked.chunks = Some(Map::new());
                store.reach_unit(unit, &mut parts.walked).await?;
                credit(op_hash, parts.gather());
            }
        }
        Ok(found)
    }

    /// The same, whatever computed it.
    pub async fn add_cache_parts(&self, parts: &mut Parts) -> Result<u64> {
        let found = self.add_cache_parts_by_op(&Map::new(), parts).await?;
        Ok(found.into_values().fold(0, u64::saturating_add))
    }
}
