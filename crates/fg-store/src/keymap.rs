//! Key-map I/O. Runs travel in the tails of the files they index; the format and the page search
//! are `fg-model` and `fg-logic`. A probe holds each run's footer in memory (remembered when the
//! run is written) and fetches, for every run at once, the Bloom block and the one page the fence
//! keys pick: one parallel round when cold, none when the disk cache holds them. Runs merge
//! size-tiered with fan-in 8, streaming page by page.

use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::tables::{FileRef, deletions, file_path, id_keys};
use arrow_array::StringArray;
use bytes::Bytes;
use fg_model::formats::Row;
use fg_model::formats::{Encoder, Footer, Loc, PAGE, Payload, decode_page};
use fg_model::ids::Key;
use fg_model::ids::{FileId, TableId};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use lance::Dataset;
use object_store::path::Path;
use std::collections::BTreeMap;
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
        Run { path: f.path.clone(), tail: f.tail.clone() }
    }
}

fn name(path: &Path, start: u64) -> String {
    format!("{path}@{start}")
}

/// Keeps the footer of a run just written, so probing it needs no footer read.
pub(crate) fn remember<P: Payload>(store: &Store, path: &Path, start: u64, run: &[u8]) -> Result<()> {
    let footer = Arc::new(Footer::decode::<P>(run)?);
    store.footers.lock().unwrap().insert(name(path, start), footer);
    Ok(())
}

/// Tails up to this size are read whole by a cold probe: footer, Bloom and pages in one GET.
const WHOLE: u64 = 64 << 10;

/// The end of a run read cold: its offset in the run and its bytes.
type Suffix = Option<(u64, Bytes)>;

/// The footer of `run`: from memory, else from the last `read` bytes of the run, which come back
/// too so a small run needs no second read.
async fn footer<P: Payload>(store: &Store, run: &Run, read: u64) -> Result<(Arc<Footer>, Suffix)> {
    if let Some(footer) = store.footers.lock().unwrap().get(&name(&run.path, run.tail.start)) {
        return Ok((footer.clone(), None));
    }
    let len = run.tail.end - run.tail.start;
    let mut want = read.min(len);
    loop {
        let end = store.get(&run.path, run.tail.end - want..run.tail.end).await?;
        let need = Footer::len(&end)? as u64;
        if need <= want {
            let footer = Arc::new(Footer::decode::<P>(&end)?);
            store.footers.lock().unwrap().insert(name(&run.path, run.tail.start), footer.clone());
            return Ok((footer, Some((len - want, end))));
        }
        want = need.min(len);
    }
}

/// Looks each of `keys` up in `runs`, newest first: the newest run holding a key wins. The Bloom
/// blocks and pages of every run are fetched in one parallel round.
pub async fn lookup<P: Payload>(store: &Store, runs: &[Run], keys: &[Key]) -> Result<Vec<Option<P>>> {
    let read = try_join_all(runs.iter().map(|r| footer::<P>(store, r, WHOLE))).await?;
    let footers: Vec<Footer> = read.iter().map(|f| f.0.as_ref().clone()).collect();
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
    let fetch = need.iter().map(|(r, range)| async {
        let (run, at) = (&runs[*r], runs[*r].tail.start);
        let whole = at + range.start..at + range.end;
        let bytes = match &read[*r].1 {
            Some((from, end)) if range.start >= *from => {
                let bytes = end.slice((range.start - from) as usize..(range.end - from) as usize);
                store.cache(&run.path, whole, &bytes);
                bytes
            }
            _ => store.get(&run.path, whole).await?,
        };
        Ok::<_, Error>(((*r, range.clone()), bytes))
    });
    let bytes: HashMap<(usize, Range<u64>), Bytes> = try_join_all(fetch).await?.into_iter().collect();
    keys.iter()
        .map(|k| fg_logic::commit::probe::<P>(&footers, k, |r, range| bytes[&(r, range)].to_vec()))
        .collect()
}

/// The live offsets per fragment of `ds` (table `t`) of the rows whose `_id` is one of `ids`: one
/// parallel probe of the fragments' `_id` runs (in `files`), newest first, then their deletion
/// vectors in parallel.
pub(crate) async fn find_ids(
    store: &Store,
    t: TableId,
    ds: &Dataset,
    files: &[File],
    ids: &[String],
) -> Result<BTreeMap<FileId, Vec<u32>>> {
    let live = |f: &&File| f.id == f.fragment && ds.fragments().iter().any(|g| g.id == f.id.0);
    let path = |f: &File| file_path(store, t, &format!("f{}", f.id.0));
    let runs: Vec<Run> = files
        .iter()
        .rev()
        .filter(live)
        .map(|f| Run { path: path(f), tail: f.tail_start..f.tail_end })
        .collect();
    let keys = id_keys(&StringArray::from_iter_values(ids))?;
    let mut found: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
    for row in lookup::<Row>(store, &runs, &keys).await?.into_iter().flatten() {
        found.entry(row.file).or_default().push(row.row);
    }
    let live = found.into_iter().map(|(id, mut offsets)| async move {
        let f = ds.fragments().iter().find(|f| f.id == id.0).expect("probed runs are live");
        let deleted = deletions(store, t, f).await?;
        offsets.retain(|o| !deleted.as_ref().is_some_and(|d| d.contains(*o)));
        offsets.sort();
        offsets.dedup();
        Ok::<_, Error>((id, offsets))
    });
    Ok(try_join_all(live).await?.into_iter().filter(|f| !f.1.is_empty()).collect())
}

/// Cell-cache probe: where each cell key's value is stored.
pub async fn probe(store: &Store, runs: &[&FileRef], keys: &[Key]) -> Result<Vec<Option<Loc>>> {
    lookup::<Loc>(store, &runs.iter().map(|f| Run::from(*f)).collect::<Vec<_>>(), keys).await
}

/// The committed cache runs of cells under `op_keys`, newest first.
pub async fn cache_runs(store: &Store, catalog: &Catalog, op_keys: &[Key]) -> Result<Vec<Run>> {
    let run = |f: fg_model::record::File| Run {
        path: file_path(store, f.table_id, &format!("c{}", f.id.0)),
        tail: f.tail_start..f.tail_end,
    };
    Ok(catalog.cell_runs(op_keys).await?.into_iter().map(run).collect())
}

/// Groups of `FAN_IN` runs to merge, by index into `sizes` (oldest first). A run's tier is the
/// base-4 log of its size in pages; a tier merges once it holds `FAN_IN` runs.
pub fn tiers(sizes: &[u64]) -> Vec<Vec<usize>> {
    let tier = |s: u64| (s / PAGE as u64).max(1).ilog(4);
    let mut by_tier: std::collections::BTreeMap<u32, Vec<usize>> = Default::default();
    sizes.iter().enumerate().for_each(|(i, s)| by_tier.entry(tier(*s)).or_default().push(i));
    let full = by_tier.into_values().flat_map(|runs| {
        let (groups, _) = runs.as_chunks::<FAN_IN>();
        groups.iter().map(|g| g.to_vec()).collect::<Vec<_>>()
    });
    full.collect()
}

/// One input of a merge: its current page and the next page to read.
struct Cursor<P> {
    run: Run,
    footer: Arc<Footer>,
    next: usize,
    page: std::vec::IntoIter<(Key, P)>,
    head: Option<(Key, P)>,
}

impl<P: Payload> Cursor<P> {
    async fn advance(&mut self, store: &Store) -> Result<()> {
        self.head = self.page.next();
        if self.head.is_none() && self.next < self.footer.fences.len() {
            let (page, at) = (self.footer.page(self.next), self.run.tail.start);
            let bytes = store.get(&self.run.path, at + page.start..at + page.end).await?;
            (self.page, self.next) = (decode_page::<P>(&bytes)?.into_iter(), self.next + 1);
            self.head = self.page.next();
        }
        Ok(())
    }
}

/// Merges `runs` (newest first; the newest entry of a key wins) into a run at `path`, holding one
/// page per input and streaming the output.
pub async fn merge<P: Payload + Send + 'static>(store: &Store, runs: &[Run], path: Path) -> Result<Run> {
    let footers = try_join_all(runs.iter().map(|r| footer::<P>(store, r, PAGE as u64))).await?;
    let mut encoder = Encoder::new::<P>(footers.iter().map(|f| f.0.count).sum());
    let mut sink = store.sink(path.clone());
    let (mut entries, mut last) = (merge_iter::<P>(store, runs.to_vec()), None);
    while let Some((key, payload)) = entries.try_next().await? {
        if last.replace(key) != Some(key) {
            sink.write(&encoder.push(key, payload)?).await?;
        }
    }
    let tail = encoder.finish();
    sink.write(&tail).await?;
    let end = sink.finish().await?;
    let run = Run { path, tail: 0..end };
    remember::<P>(store, &run.path, 0, &tail)?;
    Ok(run)
}

/// The entries of `runs` in key order, newest run first on equal keys, streamed page by page:
/// memory stays one page per run.
pub fn merge_iter<P: Payload + Send + 'static>(
    store: &Store,
    runs: Vec<Run>,
) -> BoxStream<'static, Result<(Key, P)>> {
    let store = store.clone();
    let open = async move {
        let footers = try_join_all(runs.iter().map(|r| footer::<P>(&store, r, PAGE as u64))).await?;
        let cursor = |(run, f): (Run, (Arc<Footer>, Suffix))| Cursor {
            run,
            footer: f.0,
            next: 0,
            page: vec![].into_iter(),
            head: None,
        };
        let mut cursors: Vec<Cursor<P>> = runs.into_iter().zip(footers).map(cursor).collect();
        try_join_all(cursors.iter_mut().map(|c| c.advance(&store))).await?;
        Ok::<_, Error>(stream::try_unfold((store, cursors), next))
    };
    stream::once(open).try_flatten().boxed()
}

type Cursors<P> = (Store, Vec<Cursor<P>>);

async fn next<P: Payload>((store, mut cursors): Cursors<P>) -> Result<Option<((Key, P), Cursors<P>)>> {
    let heads = cursors.iter().enumerate().filter_map(|(r, c)| Some((r, c.head?)));
    let Some((r, entry)) = heads.min_by_key(|(r, (k, _))| (*k, *r)) else { return Ok(None) };
    cursors[r].advance(&store).await?;
    Ok(Some((entry, (store, cursors))))
}

#[cfg(test)]
#[path = "tests/keymap.rs"]
mod tests;
