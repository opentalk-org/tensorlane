//! Edits of rows by their row ID, which finds them in tables without a key too.
use arrow_array::RecordBatch;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_storage::{SlabTier, TreeEdit};

use super::Editor;
use super::keys::key_bytes;
use super::upsert::Known;
use crate::blocks::{BLOCK_ROWS, split};
use crate::manifest::Index;
use crate::manifest::entry::{Place, RowBlock, block_key, block_number, decode};
use crate::manifest::spans::Span;
use crate::manifest::visible::{live, positions};
use crate::scan::Unit;

const LOOKUPS: usize = 32;

/// One operation that changes a row twice has no order in which its changes apply.
fn distinct(ids: &[u64]) -> Result<()> {
    let known: Set<_> = ids.iter().collect();
    if known.len() == ids.len() { Ok(()) } else { Err(invalid("duplicate _id in one edit")) }
}

impl Editor<'_> {
    /// Hide rows. Those that are gone already stay so.
    pub(super) async fn delete_ids(&mut self, ids: Vec<&[u64]>) -> Result<()> {
        let ids: Set<_> = ids.into_iter().flatten().copied().collect();
        let ids: Vec<_> = ids.into_iter().collect();
        let gone: Vec<_> = self.visible(&ids).await?.into_iter().flatten().collect();
        if let Some(column) = self.indexed.filter(|_| !gone.is_empty()) {
            self.unindex(column, &gone).await?;
        }
        self.hide(gone).await
    }

    /// Replace rows, which keep their place and their ID. Of several changes to a row the last one stays.
    pub(super) async fn upsert_ids(&mut self, changes: Vec<(&[u64], RecordBatch)>) -> Result<()> {
        for (mut ids, batch) in changes {
            distinct(ids)?;
            if ids.len() != batch.num_rows() {
                return Err(invalid("an edit by _id needs one ID for each row"));
            }
            for batch in split(vec![batch])? {
                let (here, rest) = ids.split_at(batch.num_rows());
                ids = rest;
                let places = self.visible(here).await?.into_iter().collect::<Option<Vec<_>>>();
                let places = places.ok_or_else(|| invalid("unknown or deleted _id"))?;
                if let Some(column) = self.indexed {
                    let keys = key_bytes(batch.column(column))?;
                    let lookups = keys.into_iter().map(|key| (Index::Keys(column), key)).collect();
                    for (place, known) in places.iter().zip(self.get_all(lookups).await?) {
                        if known.map(|known| decode::<Place>(&known)).transpose()?.as_ref() != Some(place) {
                            return Err(invalid("an edit by _id cannot change the primary key"));
                        }
                    }
                }
                let mut known = Known::new();
                for (row, place) in (0..).zip(places) {
                    known.entry(place.block).or_default().push((place.row.into(), row));
                }
                if self.indexed.is_none() {
                    self.drawn.add(&batch, &known);
                }
                self.draw(self.indexed, &batch, known).await?;
            }
        }
        Ok(())
    }

    /// Take rows out of the key index.
    async fn unindex(&mut self, column: usize, gone: &[Place]) -> Result<()> {
        let index = Index::Keys(column);
        let mut blocks: Map<u64, Set<u64>> = Map::new();
        for place in gone {
            blocks.entry(place.block).or_default().insert(place.row.into());
        }
        let lookups = blocks
            .keys()
            .flat_map(|&block| [Index::Rows, Index::Column(column)].map(|index| (index, block_key(block))));
        let entries = self.manifest.get_all(self.store, &lookups.collect::<Vec<_>>()).await?;
        let (mut units, mut shown, mut fresh) = (Vec::new(), Vec::new(), Set::new());
        for ((block, rows), entry) in blocks.into_iter().zip(entries.chunks(2)) {
            let [Some(row), Some(chunk)] = entry else {
                fresh.insert(block);
                continue;
            };
            let row: RowBlock = decode(row)?;
            shown.push((rows, positions(&row.visibility, row.rows)?));
            let keep = 0..live(&row.visibility, row.rows);
            units.push(Unit { block, row, columns: vec![decode(chunk)?], keep });
        }
        let mut keys = Vec::new();
        let mut shown = shown.into_iter();
        for units in units.chunks(LOOKUPS) {
            for (_, columns) in self.store.load(units.to_vec(), SlabTier::Demand).await? {
                let (rows, live) = shown.next().ok_or_else(|| runtime("a key chunk was read twice"))?;
                let all = key_bytes(&columns[0])?.into_iter().enumerate();
                keys.extend(all.filter_map(|(i, key)| {
                    let row = live.as_ref().map_or(i as u64, |live| live[i]);
                    rows.contains(&row).then_some(key)
                }));
            }
        }
        // The rows of this edit cannot be read back yet, but their keys are still at hand.
        if !fresh.is_empty() {
            let gone: Set<_> = gone.iter().collect();
            for (key, place) in self.pending.get(&index).into_iter().flatten() {
                if let Some(place) = place
                    && gone.contains(&decode::<Place>(place)?)
                {
                    keys.push(key.clone());
                }
            }
        }
        let edits = keys.into_iter().map(|key| TreeEdit { key, value: None });
        self.reindex(column, edits.collect()).await.map(drop)
    }

    /// Where the rows with these IDs are, in the same order. `None` for one that the table does not show.
    async fn visible(&self, ids: &[u64]) -> Result<Vec<Option<Place>>> {
        // Full blocks put neighbors here into one block, so that a search finds all of them.
        let mut groups: Map<u64, Vec<(u64, usize)>> = Map::new();
        for (i, &id) in ids.iter().enumerate() {
            groups.entry(id / BLOCK_ROWS as u64).or_default().push((id, i));
        }
        let mut fresh = Vec::new();
        for (key, entry) in self.pending.get(&Index::Rows).into_iter().flatten() {
            if let (false, Some(entry)) = (key.is_empty(), entry) {
                fresh.push(Span::new(block_number(key)?, entry)?);
            }
        }
        let fresh = &fresh;
        let searches = groups.into_values().map(|mut wanted| async move {
            wanted.sort_unstable();
            let (mut found, mut span) = (Vec::new(), None::<Span>);
            for (id, i) in wanted {
                if span.and_then(|span| span.place(id)).is_none() {
                    let at = fresh.partition_point(|span| span.first <= id).checked_sub(1);
                    let own = at.map(|at| fresh[at]).filter(|span| span.place(id).is_some());
                    span = match own {
                        Some(span) => Some(span),
                        None => self.store.span(&self.manifest, self.header.next_block, id).await?,
                    };
                }
                found.extend(span.and_then(|span| span.place(id)).map(|place| (i, place)));
            }
            Ok::<_, Error>(found)
        });
        let searches: Vec<_> = searches.collect();
        let found: Vec<_> = stream::iter(searches).buffer_unordered(LOOKUPS).try_collect().await?;
        let mut places = vec![None; ids.len()];
        for (i, place) in found.into_iter().flatten() {
            places[i] = Some(place);
        }
        let blocks: Set<u64> = places.iter().flatten().map(|place| place.block).collect();
        let entries = blocks.iter().map(|&block| (Index::Rows, block_key(block))).collect();
        let mut shown = Map::new();
        for (block, entry) in blocks.into_iter().zip(self.get_all(entries).await?) {
            if let Some(entry) = entry {
                let row: RowBlock = decode(&entry)?;
                shown.insert(block, positions(&row.visibility, row.rows)?);
            }
        }
        for place in &mut places {
            *place = place.filter(|Place { block, row }| {
                let rows = shown.get(block);
                rows.is_some_and(|rows| {
                    rows.as_ref().is_none_or(|rows| rows.binary_search(&u64::from(*row)).is_ok())
                })
            });
        }
        Ok(places)
    }
}
