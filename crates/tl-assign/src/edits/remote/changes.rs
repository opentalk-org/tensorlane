//! The owner checks ordinal scope and feeds the same group and column
//! indexes as local edits. No raw cells cross the coordinator.
use crate::edits::remote::{Error, Part, Result, Schema, Table};
use tl_owner::Owner;
use tl_stream::{EditChanges, Membership, changed_rows, removed_rows};
use tl_table::Affected;

// A row ID can remove a key only at its authenticated prior location.
pub(super) fn retire<S>(
    changes: &EditChanges,
    store: &Owner<S>,
    table: &Table,
    part: &mut Part,
) -> Result<()> {
    if !table.schema.iter().any(|f| f.key) {
        return Ok(());
    }
    let positions = removed_rows(part.block.rows, &part.indices);
    if changes.retired.len() != positions.len() {
        return Err(Error::PlanStale);
    }
    store.read(|tx, _| {
        for (keys, positions) in
            changes.retired.chunks(tl_owner::LOOKUP_BATCH).zip(positions.chunks(tl_owner::LOOKUP_BATCH))
        {
            let found = table.keys.get_many(tx, keys)?;
            for (value, p) in found.into_iter().zip(positions) {
                if value != Some(format!("{}:{p}", part.index)) {
                    return Err(Error::PlanStale);
                }
            }
        }
        Ok(())
    })?;
    part.removed.clone_from(&changes.retired);
    Ok(())
}

pub(super) fn record(
    changes: EditChanges,
    part: &Part,
    schema: &Schema,
    affected: &mut Affected,
) -> Result<Vec<usize>> {
    let index = part.index;
    let append = part.block.rows == 0;
    let delete = part.indices.len() < part.block.rows as usize;
    let take = |mut hashes: Membership, len: usize| {
        move |g: &[usize]| {
            let i = hashes.iter().position(|(k, _)| k == g).ok_or(Error::PlanStale)?;
            let (_, values) = hashes.swap_remove(i);
            if values.len() != len || values.iter().any(|h| blake3::Hash::from_hex(h).is_err()) {
                return Err(Error::PlanStale);
            }
            Ok(values)
        }
    };
    if delete || append {
        if !changes.fields.is_empty() {
            return Err(Error::PlanStale);
        }
        if delete {
            let rows = removed_rows(part.block.rows, &part.indices);
            affected.groups.membership(take(changes.before, rows.len()))?;
            if affected.groups.columns().next().is_some() {
                affected.deleted(index, part.block.rows, &rows.into_iter().collect());
            }
        } else {
            affected.groups.membership(take(changes.after, part.indices.len()))?;
        }
        return Ok(changes.inline);
    }
    let rows = changed_rows(&changes.fields);
    if rows.iter().any(|&p| part.indices.get(p as usize).is_none_or(|&v| v < part.block.rows)) {
        return Err(Error::PlanStale);
    }
    if changes.cells.is_none() {
        affected.groups.discard_patch();
    }
    for (i, changed) in changes.fields {
        if schema.get(i).is_none_or(|f| f.key)
            || changed.is_empty()
            || changed.windows(2).any(|p| p[0] >= p[1])
        {
            return Err(Error::PlanStale);
        }
        if let Some(cells) = &changes.cells {
            if let Some(pairs) = cells.get(&i) {
                if pairs.len() != changed.len() {
                    return Err(Error::PlanStale);
                }
                affected.groups.capture(index, i, &changed, &vec![true; changed.len()], |_, j| {
                    let (old, new) = &pairs[j];
                    if blake3::Hash::from_hex(old).is_err() || blake3::Hash::from_hex(new).is_err() {
                        return Err(Error::PlanStale);
                    }
                    Ok(pairs[j].clone())
                })?;
            } else if affected.groups.tracks_field(i) {
                return Err(Error::PlanStale);
            }
        }
        let marks = affected.columns.entry(i).or_default().entry(index).or_default();
        marks.extend(changed);
        marks.sort_unstable();
    }
    if !rows.is_empty() {
        for keys in [changes.before, changes.after] {
            affected.groups.track(index, &rows, &affected.columns, take(keys, rows.len()))?;
        }
        let marks = affected.rows.entry(index).or_default();
        marks.extend(rows);
        marks.sort_unstable();
    }
    Ok(changes.inline)
}
