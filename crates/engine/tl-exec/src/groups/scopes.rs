//! Which groups or windows of a call read the same rows as before. Each one
//! gets a digest of its key and of its argument rows in input order, so the
//! result does not depend on how either input was stored or produced.
use super::{Pages, key, rows};
use crate::values::append;
use arrow_array::ArrayRef;
use std::{collections::HashMap, sync::Arc};
use tl_core::{Map, Result, invalid};
use tl_graph::{CallSpec, InvocationScope, SlotKey};

type Digest = [u8; 32];

struct Group {
    /// The key as the first row of the group writes it. Equal keys can differ
    /// in the sign of a zero, and the result carries the first one.
    first: Digest,
    /// Rows so far in each domain.
    rows: Vec<u64>,
    /// One digest per domain for each window. A group has a single one.
    windows: Vec<Vec<Digest>>,
}

#[derive(Default)]
pub(super) struct Scopes {
    positions: HashMap<Arc<[u8]>, usize>,
    groups: Vec<Group>,
}

impl Scopes {
    /// Domains are read one after the other, as the call orders its groups.
    pub(super) fn of(call: &CallSpec, domains: &[&SlotKey], batches: &Pages) -> Result<Self> {
        let (keys, width) = match call.scope {
            InvocationScope::Keyed { keys } => (keys as usize, u64::MAX),
            InvocationScope::Window { keys, count } if count > 0 => (keys as usize, count.into()),
            _ => return Err(invalid("expected groups or windows")),
        };
        let collected = call.collected();
        let mut scopes = Self::default();
        for (index, domain) in domains.iter().enumerate() {
            let columns = collected[*domain]
                .iter()
                .map(|slot| batches.get(slot).map(|batch| batch.column(0).clone()))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| invalid("missing group column"))?;
            scopes.add(index, domains.len(), &columns, keys, width, rows(batches, domain)?)?;
        }
        Ok(scopes)
    }

    fn add(
        &mut self,
        domain: usize,
        domains: usize,
        columns: &[ArrayRef],
        keys: usize,
        width: u64,
        rows: usize,
    ) -> Result<()> {
        let (names, values) = columns.split_at(keys);
        let mut encoded = Vec::new();
        for row in 0..rows {
            key(names, row, &mut encoded)?;
            let position = match self.positions.get(encoded.as_slice()) {
                Some(&position) => position,
                None => {
                    let position = self.groups.len();
                    self.positions.insert(encoded.as_slice().into(), position);
                    let first = chain(&[0; 32], names, row, &mut encoded)?;
                    self.groups.push(Group { first, rows: vec![0; domains], windows: Vec::new() });
                    position
                }
            };
            let group = &mut self.groups[position];
            let window = (group.rows[domain] / width) as usize;
            group.rows[domain] += 1;
            if window == group.windows.len() {
                group.windows.push(vec![group.first; domains]);
            }
            let digest = &mut group.windows[window][domain];
            *digest = chain(digest, values, row, &mut encoded)?;
        }
        Ok(())
    }

    /// Every scope in result order, with its key and window.
    pub(super) fn ordinals(&self) -> Map<(&[u8], u64), usize> {
        let mut keys = vec![&[][..]; self.groups.len()];
        for (key, &position) in &self.positions {
            keys[position] = key;
        }
        let windows = keys
            .iter()
            .zip(&self.groups)
            .flat_map(|(key, group)| (0..group.windows.len() as u64).map(move |window| (*key, window)));
        windows.enumerate().map(|(ordinal, scope)| (scope, ordinal)).collect()
    }

    pub(super) fn same(&self, other: &Self, key: &[u8], window: u64) -> bool {
        self.window(key, window).is_some_and(|digests| other.window(key, window) == Some(digests))
    }

    fn window(&self, key: &[u8], window: u64) -> Option<&[Digest]> {
        let group = &self.groups[*self.positions.get(key)?];
        group.windows.get(usize::try_from(window).ok()?).map(Vec::as_slice)
    }
}

fn chain(state: &Digest, columns: &[ArrayRef], row: usize, buffer: &mut Vec<u8>) -> Result<Digest> {
    buffer.clear();
    buffer.extend(state);
    for column in columns {
        append(column.as_ref(), row, buffer, usize::MAX)?;
    }
    Ok(tl_core::raw_hash(buffer))
}

#[cfg(test)]
#[path = "scopes_tests.rs"]
mod tests;
