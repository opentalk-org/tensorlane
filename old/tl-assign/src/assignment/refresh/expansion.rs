//! The owner chooses each retained parent range from sealed offsets.
//! Workers read those ranges in logical order and insert the corresponding
//! values between newly computed parents. The owner independently splices
//! child IDs, offsets and routing tags while checking the returned counts.
use crate::{
    assignment::refresh::{joined::Selection, *},
    edits::block_reads,
};
use tl_stream::RetainedCopies;
use tl_table::{BLOCK_ROWS, Ranges, Table};

impl Selection {
    pub(super) fn expand<S: ObjectStore>(
        store: &Owner<S>,
        driver: &TableRoot,
        replacement: &Replacement,
    ) -> Result<Self> {
        // Appended parents follow those of the prior result, which has no values for them.
        let covered = replacement.prior.coverage.scopes;
        if covered > driver.rows {
            return Err(Error::PlanStale);
        }
        if driver.rows > 65536 {
            return Err(invalid("joined selection exceeds parent budget"));
        }
        let mut selected = Self::default();
        let mut actions = vec![0i8; driver.rows as usize];
        let t = store.read(|tx, _| Table::open(tx, &driver.content))?;
        let mut starts = Map::new();
        let mut at = 0;
        for start in (0..t.root.blocks).step_by(64) {
            store.read(|tx, _| {
                for index in start..(start + 64).min(t.root.blocks) {
                    let rows = t.block(tx, index)?.rows;
                    if rows != 0 {
                        starts.insert(index, at);
                    }
                    at += rows;
                }
                Ok(())
            })?;
        }
        let mut mark = |m: &Positions, value: i8| -> Result<()> {
            let mut page = 0;
            while let Some((block, rows)) = m.load(store, page)? {
                let start = *starts.get(&block).ok_or(Error::PlanStale)?;
                for &row in rows.iter() {
                    let item = actions.get_mut((start + row) as usize).ok_or(Error::PlanStale)?;
                    if *item != 0 {
                        return Err(Error::PlanStale);
                    }
                    *item = value;
                }
                if value == 1 {
                    selected.blocks.insert(block);
                    selected.plain.rows.push(rows.to_vec());
                }
                page += 1;
            }
            Ok(())
        };
        mark(&replacement.selected, 1)?;
        if let Some((_, undo)) = &replacement.undo {
            mark(undo, -1)?;
        }
        let appended = actions.split_off(covered as usize);
        if !replacement.selected.more && appended.iter().any(|&action| action != 1) {
            return Err(Error::PlanStale);
        }
        let mut budget = 512usize;
        for port in replacement.prior.ports.keys() {
            let mut copies = RetainedCopies::default();
            let original = replacement.undo.as_ref().map(|(completion, _)| completion);
            for (source, choice) in std::iter::once((&replacement.prior, 0)).chain(original.map(|s| (s, -1)))
            {
                let (t, mut offsets) = store.read(|tx, _| {
                    let root = source.ports.get(port).ok_or(Error::PlanStale)?;
                    Ok((Table::open(tx, &root.content)?, Ranges::open(tx, source, port)?))
                })?;
                let mut before = 0;
                for (i, &action) in actions.iter().enumerate() {
                    if action == 1 {
                        before += 1;
                    }
                    if action != choice {
                        continue;
                    }
                    // Each child can move to a new physical cut. Preserve
                    // only its source row range, without loading the value.
                    offsets.seek(store, i as u64)?;
                    let mut span = offsets.next(store)?;
                    while !span.is_empty() {
                        let block = span.start / BLOCK_ROWS as u64;
                        let key = block * 2 + u64::from(choice == -1);
                        let from = span.start as usize % BLOCK_ROWS;
                        let n = (BLOCK_ROWS - from).min((span.end - span.start) as usize);
                        if let std::collections::btree_map::Entry::Vacant(slot) = copies.reads.entry(key) {
                            let old = store.read(|tx, _| t.block(tx, block))?;
                            if !old.slices.is_empty() {
                                return Err(invalid("joined replay requires materialized blocks"));
                            }
                            budget = budget
                                .checked_sub(old.columns.len())
                                .ok_or_else(|| invalid("joined replay exceeds signed range budget"))?;
                            for (id, field) in old.columns.iter().zip(&t.schema) {
                                if field.ty.holds_descriptors() {
                                    selected.approved.insert(id.0.clone());
                                }
                            }
                            slot.insert(block_reads(store, &old)?);
                        }
                        if let Some((prev, source, slice, last)) = copies.steps.last_mut()
                            && *last + 1 == i
                            && *prev == before
                            && *source == key
                            && slice.end == from
                        {
                            *last = i;
                            slice.end += n;
                        } else {
                            copies.steps.push((before, key, from..from + n, i));
                        }
                        span.start += n as u64;
                    }
                }
            }
            copies.steps.sort_by_key(|s| s.3);
            selected.plain.copies.insert(port.clone(), copies);
        }
        Ok(selected)
    }
}
