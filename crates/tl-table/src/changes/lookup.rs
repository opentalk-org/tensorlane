//! Resolve rows only against live membership of the authorized source.
//! A requested _id never allocates a new identity.
use crate::{
    changes::{Affected, Error, Map, Result, Set, Table, invalid},
    identity,
    tables::Tables,
};
use arrow_array::StringArray;
use tl_storage::ObjectStore;

/// Matched input rows by block, then by position within that block.
type Grouped = Map<u64, Map<u64, u64>>;

impl<S: ObjectStore> Tables<'_, S> {
    fn lookup_ids(self, t: &Table, keys: &[String], delete: bool) -> Result<Grouped> {
        let mut pending = Map::<&str, u64>::new();
        for (row, key) in keys.iter().enumerate() {
            if key.len() != 32 || !key.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')) {
                return Err(invalid("expected a 32-digit lowercase hexadecimal _id"));
            }
            pending.insert(key.as_str(), row as u64);
        }
        let mut grouped = Map::<u64, Map<u64, u64>>::new();
        if t.identities.is_none() {
            // Dense IDs invert to their allocation positions. One read finds
            // each position's block by binary search over block starts.
            let mut wanted = Map::new();
            for (key, row) in std::mem::take(&mut pending) {
                let mut id = [0; 16];
                for (i, byte) in id.iter_mut().enumerate() {
                    *byte = u8::from_str_radix(&key[2 * i..2 * i + 2], 16).map_err(|_| Error::PlanStale)?;
                }
                if let Some(position) = tl_columns::dense_position(&t.namespace, &id) {
                    wanted.insert(position, (key, row));
                } else {
                    pending.insert(key, row);
                }
            }
            self.owner.check_grants()?;
            self.owner.read(|tx, _| {
                for (position, (key, row)) in wanted {
                    if let Some((block, offset)) = locate(tx, t, position)? {
                        grouped.entry(block).or_default().insert(offset, row);
                    } else {
                        pending.insert(key, row);
                    }
                }
                Ok(())
            })?;
        } else {
            self.walk_ids(t, &mut pending, &mut grouped)?;
        }
        if !delete && !pending.is_empty() {
            return Err(invalid("unknown or deleted _id"));
        }
        Ok(grouped)
    }
    /// Expansion children keep their parent's identities in a tree, so a
    /// hashed ID cannot be inverted: walk bounded metadata pages, never payloads.
    fn walk_ids(self, t: &Table, pending: &mut Map<&str, u64>, grouped: &mut Grouped) -> Result<()> {
        for start in (0..t.root.blocks).step_by(32) {
            self.owner.check_grants()?;
            self.owner.read(|tx, _| {
                for i in start..(start + 32).min(t.root.blocks) {
                    let positions = t.block(tx, i)?.row_ids(tx)?;
                    let values = identity::display_ids(tx, t, &positions)?;
                    let ids = values.as_any().downcast_ref::<StringArray>().ok_or(Error::PlanStale)?;
                    for (pos, id) in ids.iter().enumerate() {
                        if let Some(row) = pending.remove(id.ok_or(Error::PlanStale)?) {
                            grouped.entry(i).or_default().insert(pos as u64, row);
                        }
                    }
                    if pending.is_empty() {
                        break;
                    }
                }
                Ok(())
            })?;
            if pending.is_empty() {
                break;
            }
        }
        Ok(())
    }
    pub fn edit_keys(
        self,
        t: &Table,
        keys: &[String],
        delete: bool,
        by_id: bool,
    ) -> Result<(Grouped, Vec<u64>)> {
        if by_id {
            return Ok((self.lookup_ids(t, keys, delete)?, Vec::new()));
        }
        let mut grouped = Map::<u64, Map<u64, u64>>::new();
        let mut new = Vec::new();
        self.owner.read(|tx, _| {
            for (batch, chunk) in keys.chunks(tl_owner::LOOKUP_BATCH).enumerate() {
                let found = t.keys.get_many(tx, chunk)?;
                for (offset, value) in found.into_iter().enumerate() {
                    let row = (batch * tl_owner::LOOKUP_BATCH + offset) as u64;
                    let value = value.unwrap_or_default();
                    if value.is_empty() {
                        if !delete {
                            new.push(row);
                        }
                        continue;
                    }
                    let (b, p) = value.split_once(':').ok_or(Error::PlanStale)?;
                    grouped
                        .entry(b.parse().map_err(|_| Error::PlanStale)?)
                        .or_default()
                        .insert(p.parse().map_err(|_| Error::PlanStale)?, row);
                }
            }
            Ok(())
        })?;
        Ok((grouped, new))
    }
    pub fn remember(self, affected: &mut Affected, keys: &[String]) -> Result<()> {
        if keys.iter().collect::<Set<_>>().len() != keys.len() {
            return Err(invalid("duplicate edit key"));
        }
        // The common one-batch case needs no scratch index. For a longer
        // stream, retain only the last batch and a paged set of earlier keys.
        if !affected.prior.is_empty() {
            self.owner.write(|tx, _| {
                let prior = std::mem::take(&mut affected.prior);
                affected.seen.update(tx, prior.into_iter().map(|k| (k, "1".into())).collect())?;
                for chunk in keys.chunks(tl_owner::LOOKUP_BATCH) {
                    if affected.seen.get_many(tx, chunk)?.iter().any(Option::is_some) {
                        return Err(invalid("duplicate edit key"));
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

/// The block and offset of a live position. Blocks are ordered by their first
/// live position, so a binary search reads O(log blocks) metadata pages.
fn locate(tx: &dyn tl_db::Transaction, t: &Table, position: u64) -> Result<Option<(u64, u64)>> {
    let (mut low, mut high) = (0, t.root.blocks);
    while low < high {
        let middle = low + (high - low) / 2;
        if t.block(tx, middle)?.start <= position { low = middle + 1 } else { high = middle }
    }
    let Some(index) = low.checked_sub(1) else { return Ok(None) };
    let block = t.block(tx, index)?;
    let offset = match (&block.ids, &block.visibility) {
        (None, None) => position.checked_sub(block.start).filter(|o| *o < block.rows),
        _ => block.row_ids(tx)?.binary_search(&position).ok().map(|o| o as u64),
    };
    Ok(offset.map(|o| (index, o)))
}
