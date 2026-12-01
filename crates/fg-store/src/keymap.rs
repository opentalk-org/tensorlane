//! Key-map I/O; the format and page search are `fg-model` and `fg-logic`. Runs travel in the tails
//! of the files they index. A probe holds each footer in memory and fetches every run's Bloom block and
//! fenced page in one parallel round (none when cached). Runs merge size-tiered, fan-in 8, streaming.

use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::tables::{FileRef, file_path};
use bytes::Bytes;
use fg_logic::commit::CellLoc;
use fg_model::formats::{Encoder, Footer, Loc, PAGE, Payload, decode_page};
use fg_model::ids::Key;
use fg_model::part::{MapKind, TailRun};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet, HashMap};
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

/// Keeps a run just written: its footer in memory and its pages and Bloom blocks in the disk cache.
pub(crate) fn remember<P: Payload>(store: &Store, path: &Path, start: u64, run: &[u8]) -> Result<()> {
    let footer = Arc::new(Footer::decode::<P>(run)?);
    let body = footer.ranges().map(|r| r.end).max().unwrap_or(0) as usize;
    if body + Footer::len(run)? == run.len() {
        // `run` is the whole run (a merge hands only its end).
        for r in footer.ranges() {
            store.cache(path, start + r.start..start + r.end, &run[r.start as usize..r.end as usize]);
        }
        let at = bloom_at(&footer); // read as one range, which the per-block cache keys miss
        let bloom = Bytes::copy_from_slice(&run[at.start as usize..at.end as usize]);
        if std::env::var_os("FG_LKDBG_NOKEEP").is_none() {
            store.blooms.lock().unwrap().put(name(path, start), bloom, BLOOMS); // LKDBG temporary
        }
    }
    if std::env::var_os("FG_LKDBG_NOKEEP").is_none() {
        store.footers.lock().unwrap().insert(name(path, start), footer); // LKDBG temporary
    }
    Ok(())
}

/// Tails up to this size are read whole by a cold probe: footer, Bloom and pages in one GET.
const WHOLE: u64 = 64 << 10;

/// The end of a run read cold: its offset in the run and its bytes.
type Suffix = Option<(u64, Bytes)>;

/// The footer of `run`: from memory, else from its last `read` bytes, returned too for small runs.
pub(crate) async fn footer<P: Payload>(store: &Store, run: &Run, read: u64) -> Result<(Arc<Footer>, Suffix)> {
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

/// Bloom filters and key-map pages kept in memory up to `BLOOMS` bytes; past it the least recent go.
#[derive(Default)]
pub(crate) struct Blooms {
    by_run: HashMap<String, (Bytes, u64)>,
    used: BTreeMap<u64, String>,
    bytes: usize,
    tick: u64,
}

/// Bytes of Bloom filters kept: at about 10 bits a key, some 200M keys.
const BLOOMS: usize = 256 << 20;

impl Blooms {
    fn get(&mut self, run: &str) -> Option<Bytes> {
        let (bytes, at) = self.by_run.get_mut(run)?;
        self.tick += 1;
        self.used.remove(at);
        (*at, self.tick) = (self.tick, self.tick);
        self.used.insert(self.tick, run.to_owned());
        Some(bytes.clone())
    }

    fn put(&mut self, run: String, bytes: Bytes, cap: usize) {
        if let Some((old, at)) = self.by_run.remove(&run) {
            (self.bytes, _) = (self.bytes - old.len(), self.used.remove(&at));
        }
        while self.bytes + bytes.len() > cap
            && let Some((_, old)) = self.used.pop_first()
        {
            self.bytes -= self.by_run.remove(&old).map_or(0, |b| b.0.len());
        }
        (self.tick, self.bytes) = (self.tick + 1, self.bytes + bytes.len());
        self.used.insert(self.tick, run.clone());
        self.by_run.insert(run, (bytes, self.tick));
    }
}

/// The byte range of a run's Bloom filter (its Bloom blocks, after the pages).
fn bloom_at(f: &Footer) -> Range<u64> {
    let mut blocks = f.ranges().skip(f.fences.len());
    let first = blocks.next().unwrap_or(0..0);
    first.start..blocks.last().map_or(first.end, |b| b.end)
}

/// `run`'s Bloom filter and start, from memory or the suffix read with its footer; `None` takes a read.
fn held_bloom(store: &Store, run: &Run, f: &Footer, end: &Suffix) -> Option<(Bytes, u64)> {
    let (at, name) = (bloom_at(f), name(&run.path, run.tail.start));
    if let Some(b) = store.blooms.lock().unwrap().get(&name) {
        return Some((b, at.start));
    }
    let bytes = match end {
        _ if at.is_empty() => Bytes::new(),
        Some((from, end)) if at.start >= *from => {
            end.slice((at.start - from) as usize..(at.end - from) as usize)
        }
        _ => return None,
    };
    store.blooms.lock().unwrap().put(name, bytes.clone(), BLOOMS);
    Some((bytes, at.start))
}

type Held = Option<(Bytes, u64)>;

/// `held_bloom`, else read once and kept in memory if no bigger than the `pages` bytes the probe
/// reads anyway: a probe of a few keys never reads a filter that grows with the run. `None` admits all.
async fn bloom(store: &Store, run: &Run, f: &Footer, held: Held, pages: u64) -> Result<Held> {
    let at = bloom_at(f);
    if held.is_some() || at.end - at.start > pages {
        return Ok(held);
    }
    let bytes = store.get(&run.path, run.tail.start + at.start..run.tail.start + at.end).await?;
    store.blooms.lock().unwrap().put(name(&run.path, run.tail.start), bytes.clone(), BLOOMS);
    Ok(Some((bytes, at.start)))
}

/// Looks each of `keys` up in `runs`, newest first (the newest holder wins). Bloom filters and pages
/// stay in memory (`Blooms`); a page is read only for a key its Bloom block may hold, all in one
/// parallel round beside the Bloom filters not yet held that are worth reading (`bloom`).
pub async fn lookup<P: Payload>(store: &Store, runs: &[Run], keys: &[Key]) -> Result<Vec<Option<P>>> {
    let read = try_join_all(runs.iter().map(|r| footer::<P>(store, r, WHOLE))).await?;
    let footers: Vec<&Footer> = read.iter().map(|f| f.0.as_ref()).collect();
    let held: Vec<_> = runs.iter().zip(&read).map(|(r, (f, end))| held_bloom(store, r, f, end)).collect();
    let slice = |(b, at): &(Bytes, u64), range: Range<u64>| {
        b.slice((range.start - at) as usize..(range.end - at) as usize)
    };
    // Distinct (run, page) pairs a held Bloom block admits (every fence page of a run whose Bloom
    // filter is still to read): their count is pages, not keys times runs.
    let mut need: BTreeSet<(usize, u64, u64)> = BTreeSet::new();
    for key in keys {
        for (r, footer) in footers.iter().enumerate() {
            let admits = |b| fg_model::formats::bloom_has(&slice(b, footer.bloom_block(key)), key);
            if let Some(page) = fg_logic::commit::page(footer, key)
                && held[r].as_ref().is_none_or(admits)
            {
                need.insert((r, footer.page(page).start, footer.page(page).end));
            }
        }
    }
    let mut pages = vec![0; runs.len()];
    need.iter().for_each(|n| pages[n.0] += PAGE as u64);
    let blooms = runs.iter().zip(&read).zip(held).zip(pages);
    let blooms = blooms.map(|(((r, (f, _)), h), p)| bloom(store, r, f, h, p));
    let need: Vec<(usize, Range<u64>)> = need.into_iter().map(|(r, lo, hi)| (r, lo..hi)).collect();
    let fetch = need.iter().map(|(r, range)| async {
        let (run, at) = (&runs[*r], runs[*r].tail.start);
        let (whole, page) = (at + range.start..at + range.end, format!("{}#{}", run.path, at + range.start));
        let kept = store.blooms.lock().unwrap().get(&page);
        let bytes = match (kept, &read[*r].1) {
            (Some(bytes), _) => bytes,
            (None, Some((from, end))) if range.start >= *from => {
                let bytes = end.slice((range.start - from) as usize..(range.end - from) as usize);
                store.cache(&run.path, whole, &bytes);
                bytes
            }
            (None, _) => store.get(&run.path, whole).await?,
        };
        store.blooms.lock().unwrap().put(page, bytes.clone(), BLOOMS);
        Ok::<_, Error>(((*r, range.clone()), bytes))
    });
    let (blooms, pages) = futures::try_join!(try_join_all(blooms), try_join_all(fetch))?;
    let pages: HashMap<(usize, Range<u64>), Bytes> = pages.into_iter().collect();
    let block = |r: usize, range: Range<u64>| match &blooms[r] {
        Some(b) => slice(b, range),
        None => Bytes::from(vec![u8::MAX; (range.end - range.start) as usize]),
    };
    let fetch = |r: usize, range: Range<u64>| {
        pages.get(&(r, range.clone())).cloned().unwrap_or_else(|| block(r, range))
    };
    keys.iter().map(|k| fg_logic::commit::probe::<P, _>(&footers, k, fetch)).collect()
}

/// Cell-cache probe: where each cell key's value is stored.
pub async fn probe(store: &Store, runs: &[&FileRef], keys: &[Key]) -> Result<Vec<Option<Loc>>> {
    let runs: Vec<Run> = runs.iter().map(|f| Run::from(*f)).collect();
    Ok(lookup::<CellLoc>(store, &runs, keys).await?.into_iter().map(|c| c.map(|c| c.at)).collect())
}

/// The committed cache runs under `op_keys`, newest first: cell runs and 1→N runs in fragment tails.
pub async fn cache_runs(store: &Store, catalog: &Catalog, op_keys: &[Key]) -> Result<Vec<Run>> {
    Ok(catalog.cell_runs(op_keys).await?.iter().filter_map(|f| cache_run(store, f, op_keys)).collect())
}

/// The cache run of `f` under one of `op_keys`: a cell run's tail, or a fragment's `cache:<op>` run.
pub fn cache_run(store: &Store, f: &File, op_keys: &[Key]) -> Option<Run> {
    if f.column_name.is_some() {
        let path = file_path(store, f.table_id, &format!("c{}", f.id.0));
        return Some(Run { path, tail: f.tail_start..f.tail_end });
    }
    let extra: Vec<TailRun> = serde_json::from_str(&f.extra).ok()?;
    let run = extra.into_iter().find(|r| matches!(r.map, MapKind::Cache(k) if op_keys.contains(&k)))?;
    Some(Run { path: file_path(store, f.table_id, &format!("f{}", f.id.0)), tail: run.range })
}

/// Groups of `FAN_IN` runs to merge, by index into `sizes` (oldest first), tiered by base-4 log pages.
pub fn tiers(sizes: &[u64]) -> Vec<Vec<usize>> {
    let tier = |s: u64| (s / PAGE as u64).max(1).ilog(4);
    let mut by_tier: std::collections::BTreeMap<u32, Vec<usize>> = Default::default();
    sizes.iter().enumerate().for_each(|(i, s)| by_tier.entry(tier(*s)).or_default().push(i));
    by_tier.values().flat_map(|runs| runs.as_chunks::<FAN_IN>().0.iter().map(|g| g.to_vec())).collect()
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

/// Merges `runs` (newest first; its entry of a key wins) into a run at `path`, one page per input.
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

/// The entries of `runs` in key order, newest run first on equal keys, streamed with one page per run.
pub fn merge_iter<P: Payload + Send + 'static>(
    store: &Store,
    runs: Vec<Run>,
) -> BoxStream<'static, Result<(Key, P)>> {
    let store = store.clone();
    let open = async move {
        let footers = try_join_all(runs.iter().map(|r| footer::<P>(&store, r, PAGE as u64))).await?;
        let cursor = |(run, f): (Run, (_, Suffix))| Cursor {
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
