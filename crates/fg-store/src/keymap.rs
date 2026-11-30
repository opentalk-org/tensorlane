//! Key-map I/O. Runs travel in the tails of the files they index; the format and the page search
//! are `fg-model` and `fg-logic`. A probe holds each run's footer in memory (remembered when the
//! run is written) and fetches, for every run at once, the Bloom block and the one page the fence
//! keys pick: one parallel round when cold, none when the disk cache holds them. Runs merge
//! size-tiered with fan-in 8, streaming page by page.

use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::tables::{FileRef, file_path};
use bytes::Bytes;
use fg_model::formats::{Encoder, Footer, Loc, PAGE, Payload, TRAILER, decode_page};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use object_store::path::Path;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// Merges take this many runs of one size tier.
pub const FAN_IN: usize = 8;

/// A key-map run: the bytes `tail` of the object at `path`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Run {
    pub path: Path,
    pub tail: Range<u64>,
}

impl From<&FileRef> for Run {
    fn from(f: &FileRef) -> Run {
        Run {
            path: f.path.clone(),
            tail: f.tail.clone(),
        }
    }
}

fn name(path: &Path, start: u64) -> String {
    format!("{path}@{start}")
}

/// Keeps the footer of a run just written, so probing it needs no footer read.
pub(crate) fn remember<P: Payload>(
    store: &Store,
    path: &Path,
    start: u64,
    run: &[u8],
) -> Result<()> {
    let footer = Arc::new(Footer::decode::<P>(run)?);
    store
        .footers
        .lock()
        .unwrap()
        .insert(name(path, start), footer);
    Ok(())
}

/// The footer of `run`: from memory, else from the run's end.
async fn footer<P: Payload>(store: &Store, run: &Run) -> Result<Arc<Footer>> {
    if let Some(footer) = store
        .footers
        .lock()
        .unwrap()
        .get(&name(&run.path, run.tail.start))
    {
        return Ok(footer.clone());
    }
    let mut want = (PAGE as u64).min(run.tail.end - run.tail.start);
    let footer = loop {
        let end = store
            .get(&run.path, run.tail.end - want..run.tail.end)
            .await?;
        let len = Footer::len(&end)? as u64;
        if len <= want {
            break Arc::new(Footer::decode::<P>(&end)?);
        }
        want = len.max(TRAILER as u64);
    };
    store
        .footers
        .lock()
        .unwrap()
        .insert(name(&run.path, run.tail.start), footer.clone());
    Ok(footer)
}

/// Looks each of `keys` up in `runs`, newest first: the newest run holding a key wins.
pub async fn lookup<P: Payload>(
    store: &Store,
    runs: &[Run],
    keys: &[Key],
) -> Result<Vec<Option<P>>> {
    let footers = try_join_all(runs.iter().map(|r| footer::<P>(store, r))).await?;
    let footers: Vec<Footer> = footers.iter().map(|f| f.as_ref().clone()).collect();
    let mut need: Vec<(usize, Range<u64>)> = vec![];
    for key in keys {
        for (r, footer) in footers.iter().enumerate() {
            if let Some(page) = fg_logic::commit::page(footer, key) {
                need.extend([(r, footer.bloom_block(key)), (r, footer.page(page))]);
            }
        }
    }
    need.sort_by_key(|n| (n.0, n.1.start));
    need.dedup();
    let fetch = need.iter().map(|(r, range)| async move {
        let at = runs[*r].tail.start;
        let bytes = store
            .get(&runs[*r].path, at + range.start..at + range.end)
            .await?;
        Ok::<_, Error>(((*r, range.clone()), bytes))
    });
    let bytes: HashMap<(usize, Range<u64>), Bytes> =
        try_join_all(fetch).await?.into_iter().collect();
    keys.iter()
        .map(|k| fg_logic::commit::probe::<P>(&footers, k, |r, range| bytes[&(r, range)].to_vec()))
        .collect()
}

/// Cell-cache probe: where each cell key's value is stored.
pub async fn probe(store: &Store, runs: &[&FileRef], keys: &[Key]) -> Result<Vec<Option<Loc>>> {
    lookup::<Loc>(
        store,
        &runs.iter().map(|f| Run::from(*f)).collect::<Vec<_>>(),
        keys,
    )
    .await
}

/// The committed cache runs of cells under `op_keys`, newest first.
pub async fn cache_runs(store: &Store, catalog: &Catalog, op_keys: &[Key]) -> Result<Vec<Run>> {
    let run = |f: fg_model::record::File| Run {
        path: file_path(store, f.table_id, &format!("c{}", f.id.0)),
        tail: f.tail_start..f.tail_end,
    };
    Ok(catalog
        .cell_runs(op_keys)
        .await?
        .into_iter()
        .map(run)
        .collect())
}

/// Groups of `FAN_IN` runs to merge, by index into `sizes` (oldest first). A run's tier is the
/// base-4 log of its size in pages; a tier merges once it holds `FAN_IN` runs.
pub fn tiers(sizes: &[u64]) -> Vec<Vec<usize>> {
    let tier = |s: u64| (s / PAGE as u64).max(1).ilog(4);
    let mut by_tier: std::collections::BTreeMap<u32, Vec<usize>> = Default::default();
    sizes
        .iter()
        .enumerate()
        .for_each(|(i, s)| by_tier.entry(tier(*s)).or_default().push(i));
    let full = by_tier.into_values().flat_map(|runs| {
        let (groups, _) = runs.as_chunks::<FAN_IN>();
        groups.iter().map(|g| g.to_vec()).collect::<Vec<_>>()
    });
    full.collect()
}

/// One input of a merge: its current page and the next page to read.
struct Cursor<P> {
    footer: Arc<Footer>,
    next: usize,
    page: std::vec::IntoIter<(Key, P)>,
    head: Option<(Key, P)>,
}

impl<P: Payload> Cursor<P> {
    async fn advance(&mut self, store: &Store, run: &Run) -> Result<()> {
        self.head = self.page.next();
        if self.head.is_none() && self.next < self.footer.fences.len() {
            let page = self.footer.page(self.next);
            let at = run.tail.start;
            let bytes = store.get(&run.path, at + page.start..at + page.end).await?;
            (self.page, self.next) = (decode_page::<P>(&bytes)?.into_iter(), self.next + 1);
            self.head = self.page.next();
        }
        Ok(())
    }
}

/// Merges `runs` (newest first; the newest entry of a key wins) into a run at `path`, holding one
/// page per input and streaming the output.
pub async fn merge<P: Payload>(store: &Store, runs: &[Run], path: Path) -> Result<Run> {
    let footers = try_join_all(runs.iter().map(|r| footer::<P>(store, r))).await?;
    let mut cursors: Vec<Cursor<P>> = footers
        .iter()
        .map(|f| Cursor {
            footer: f.clone(),
            next: 0,
            page: vec![].into_iter(),
            head: None,
        })
        .collect();
    try_join_all(
        cursors
            .iter_mut()
            .zip(runs)
            .map(|(c, r)| c.advance(store, r)),
    )
    .await?;
    let mut encoder = Encoder::new::<P>(footers.iter().map(|f| f.count).sum());
    let mut sink = store.sink(path.clone());
    while let Some((_, (key, payload))) = cursors
        .iter()
        .enumerate()
        .filter_map(|(r, c)| Some((r, c.head?)))
        .min_by_key(|(r, (k, _))| (*k, *r))
    {
        sink.write(&encoder.push(key, payload)?).await?;
        for (c, run) in cursors.iter_mut().zip(runs) {
            if c.head.is_some_and(|h| h.0 == key) {
                c.advance(store, run).await?;
            }
        }
    }
    let tail = encoder.finish();
    sink.write(&tail).await?;
    let end = sink.finish().await?;
    let run = Run { path, tail: 0..end };
    remember::<P>(store, &run.path, 0, &tail)?;
    Ok(run)
}

#[cfg(test)]
#[path = "tests/keymap.rs"]
mod tests;
