//! Catalog layout of the value index: one bounded record per segment, keyed
//! by operation prefix and a sequence number, so no record grows with the
//! number of segments or rows. Keys sort oldest first.
use super::segment::ValueSegment;
use tl_core::{Result, digest};
use tl_db::{Relation, Transaction};

/// One small record per executable: the per-row cost it last measured.
/// Outside the segment prefix, so segment listings never see it.
pub(super) fn cost(op: &str) -> String {
    digest("value-cost-v1", [op])
}

/// Set once segments of an executable were dropped, so that an absent key can
/// have had an entry.
fn dropped(op: &str) -> String {
    digest("value-dropped-v1", [op])
}

pub(super) fn is_partial(tx: &dyn Transaction, op: &str) -> Result<bool> {
    Ok(tx.lookup(Relation::ValueSegment, &dropped(op))?.is_some())
}

pub(super) fn mark_partial(tx: &dyn Transaction, op: &str) -> Result<()> {
    tx.put(Relation::ValueSegment, &dropped(op), &true)
}

fn prefix(op: &str) -> String {
    format!("{}/", digest("value-index-v3", [op]))
}

/// Record keys of an operation's segments, oldest first.
pub(super) fn keys(tx: &dyn Transaction, op: &str) -> Result<Vec<String>> {
    let prefix = prefix(op);
    let mut keys: Vec<String> = Vec::new();
    loop {
        let after = keys.last().cloned().unwrap_or_default();
        let page = tx.page(Relation::ValueSegment, &prefix, &after)?;
        if page.is_empty() {
            return Ok(keys);
        }
        keys.extend(page);
    }
}

/// Segments with their record keys, oldest first.
pub(super) fn entries(tx: &dyn Transaction, op: &str) -> Result<Vec<(String, ValueSegment)>> {
    let mut out = Vec::new();
    for key in keys(tx, op)? {
        if let Some(segment) = tx.get(Relation::ValueSegment, &key)? {
            out.push((key, segment));
        }
    }
    Ok(out)
}

pub fn value_segments(tx: &dyn Transaction, op: &str) -> Result<Vec<ValueSegment>> {
    Ok(entries(tx, op)?.into_iter().map(|(_, s)| s).collect())
}

/// Append segments after every existing one, in the same transaction.
pub(super) fn append(tx: &dyn Transaction, op: &str, segments: &[ValueSegment]) -> Result<()> {
    let prefix = prefix(op);
    let last = keys(tx, op)?.last().and_then(|k| sequence(&prefix, k)).map_or(0, |s| s + 1);
    for (i, segment) in segments.iter().enumerate() {
        tx.put(Relation::ValueSegment, &format!("{prefix}{:016x}", last + i as u64), segment)?;
    }
    Ok(())
}

/// Replace `old` (still all present) by `shards`, keeping their place in
/// the order. Returns false, changing nothing, if any `old` key is gone.
pub(super) fn replace(
    tx: &dyn Transaction,
    op: &str,
    old: &[String],
    shards: &[ValueSegment],
) -> Result<bool> {
    let prefix = prefix(op);
    let present = keys(tx, op)?;
    let Some(first) = old.first().and_then(|k| sequence(&prefix, k)) else { return Ok(false) };
    if !old.iter().all(|k| present.contains(k)) {
        return Ok(false);
    }
    for key in old {
        tx.remove(Relation::ValueSegment, key)?;
    }
    // `{first}.{i}` sorts after `{first}` and before `{first + 1}`.
    for (i, shard) in shards.iter().enumerate() {
        tx.put(Relation::ValueSegment, &format!("{prefix}{first:016x}.{i:04x}"), shard)?;
    }
    Ok(true)
}

/// Drop the oldest segments beyond `keep`.
pub(super) fn trim(tx: &dyn Transaction, op: &str, keep: usize) -> Result<()> {
    let keys = keys(tx, op)?;
    for key in &keys[..keys.len().saturating_sub(keep)] {
        tx.remove(Relation::ValueSegment, key)?;
    }
    mark_partial(tx, op)
}

fn sequence(prefix: &str, key: &str) -> Option<u64> {
    u64::from_str_radix(key.strip_prefix(prefix)?.get(..16)?, 16).ok()
}
