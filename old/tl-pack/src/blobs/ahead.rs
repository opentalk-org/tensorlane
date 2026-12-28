//! Sequential reads of values too large to prefetch whole: aligned windows
//! fetched ahead of the reader, continuing into the next large input.
use super::*;
use crate::PART_BYTES;
use crate::blobs::PACKED_BYTES;

/// Sequential reads of a value too large to prefetch whole are served from
/// aligned windows fetched `AHEAD` at a time ahead of the reader, so a scan
/// of a 1 GiB value pays one round trip per few windows instead of one per
/// read. Once a worker streams a value, the windows continue into the next
/// large input of its batch: rows of 16 MiB values then overlap their reads
/// instead of paying a grant and a GET round trip each, one after another.
/// Memory stays within the current window plus `AHEAD` in flight. A window
/// is at most one signed range (`PART`).
pub(super) const WINDOW: u64 = PART_BYTES;
pub(super) const AHEAD: usize = 3;

pub(super) type LocalRead =
    Box<dyn Fn(Operation) -> futures::future::BoxFuture<'static, Result<Vec<Bytes>>> + Send + Sync>;
type Fetch = futures::future::BoxFuture<'static, Result<Bytes>>;
/// A window: its value and its aligned start.
type Key = (Descriptor, u64);

/// Where windows come from: the local owner, or signed ranges granted by the
/// coordinator, one grant round trip for every `AHEAD` windows.
pub(super) enum Source<'s, 'a> {
    Local(&'s LocalRead),
    Joined(&'s BlobChannel<'a>, Option<crate::Residency>),
}

impl Source<'_, '_> {
    async fn start(&self, windows: Vec<(Descriptor, Range<u64>)>) -> Result<Vec<Fetch>> {
        match self {
            Source::Local(local) => Ok(windows
                .into_iter()
                .map(|(d, r)| {
                    let fetch = local(Operation::Read(d, r));
                    Box::pin(async move { fetch.await?.pop().ok_or(Error::PlanStale) }) as Fetch
                })
                .collect()),
            Source::Joined(channel, disk) => {
                let requests: Vec<_> =
                    windows.iter().map(|(d, r)| (super::read::hash(d), r.clone())).collect();
                let BlobReply::Reads(grants) = channel(BlobPacket::Read(requests.clone()), None).await?
                else {
                    return Err(Error::PlanStale);
                };
                if grants.len() != requests.len() {
                    return Err(Error::PlanStale);
                }
                let mut fetches = Vec::with_capacity(grants.len());
                for (mut grant, (id, r)) in grants.into_iter().zip(requests) {
                    if *grant.checksum() != id || grant.bytes() != r.end - r.start {
                        return Err(Error::PlanStale);
                    }
                    grant.disk = disk.clone();
                    fetches.push(Box::pin(async move { grant.partial().await }) as Fetch);
                }
                Ok(fetches)
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Ahead {
    value: Option<Descriptor>,
    /// Where the previous read of `value` ended; only a continuation streams.
    end: u64,
    current: Option<(Key, Bytes)>,
    windows: std::collections::VecDeque<(Key, tokio::task::JoinHandle<Result<Bytes>>)>,
}

impl Drop for Ahead {
    fn drop(&mut self) {
        self.windows.drain(..).for_each(|(_, task)| task.abort());
    }
}

impl Ahead {
    /// A read of a large value continuing exactly where the last one ended,
    /// or the start of a value whose first window is already in flight.
    /// A first read (a header sniff or tail seek) stays a bounded range.
    pub(super) fn sequential(&self, d: &Descriptor, range: &Range<u64>) -> bool {
        value_len(d) > PACKED_BYTES as u64
            && range.start < range.end
            && range.end <= value_len(d)
            && ((self.value.as_ref() == Some(d) && range.start == self.end)
                || (range.start == 0 && self.windows.front().is_some_and(|(key, _)| *key == (*d, 0))))
    }

    /// Record a direct read so that its continuation streams.
    pub(super) fn note(&mut self, d: Descriptor, end: u64) {
        if self.value != Some(d) {
            self.windows.drain(..).for_each(|(_, task)| task.abort());
            self.current = None;
            self.value = Some(d);
        }
        self.end = end;
    }

    /// Serve `range` of `d` from windows. `following` lists the large inputs
    /// after `d` in batch order, into which the windows may continue.
    pub(super) async fn read(
        &mut self,
        source: Source<'_, '_>,
        d: Descriptor,
        range: Range<u64>,
        following: &[Descriptor],
    ) -> Result<Bytes> {
        self.value = Some(d);
        let mut pieces = Vec::new();
        let mut at = range.start;
        while at < range.end {
            let base = at / WINDOW * WINDOW;
            let data = self.window(&source, (d, base), following).await?;
            let stop = range.end.min(base + data.len() as u64);
            if stop <= at {
                return Err(Error::PlanStale);
            }
            pieces.push(data.slice((at - base) as usize..(stop - base) as usize));
            at = stop;
        }
        self.end = range.end;
        Ok(match pieces.len() {
            1 => pieces.pop().ok_or(Error::PlanStale)?,
            _ => Bytes::from(pieces.concat()),
        })
    }

    async fn window(&mut self, source: &Source<'_, '_>, key: Key, following: &[Descriptor]) -> Result<Bytes> {
        if let Some((current, data)) = &self.current
            && *current == key
        {
            return Ok(data.clone());
        }
        // Windows are queued in read order: any before `key` were skipped.
        while self.windows.front().is_some_and(|(queued, _)| *queued != key) {
            if let Some((_, task)) = self.windows.pop_front() {
                task.abort();
            }
        }
        if self.windows.is_empty() {
            self.fill(source, key, following).await?;
        }
        let (start, task) = self.windows.pop_front().ok_or(Error::PlanStale)?;
        let data = task.await.map_err(tl_core::runtime)??;
        if data.len() as u64 != (start.1 + WINDOW).min(value_len(&start.0)) - start.1 {
            return Err(Error::PlanStale);
        }
        self.current = Some((start, data.clone()));
        // Refill only once the queue has drained to one window, so a joined
        // source pays one grant round trip per `AHEAD - 1` windows.
        if self.windows.len() <= 1 {
            let next = self.windows.back().map_or(start, |(queued, _)| *queued);
            if let Some(after) = successor(next, following) {
                self.fill(source, after, following).await?;
            }
        }
        Ok(data)
    }

    /// Keep `AHEAD` windows from `from` in flight, crossing into `following`.
    async fn fill(&mut self, source: &Source<'_, '_>, from: Key, following: &[Descriptor]) -> Result<()> {
        let mut ranges = Vec::new();
        let mut next = Some(from);
        while let Some(key @ (d, start)) = next
            && self.windows.len() + ranges.len() < AHEAD
        {
            ranges.push((key, d, start..(start + WINDOW).min(value_len(&d))));
            next = successor(key, following);
        }
        if ranges.is_empty() {
            return Ok(());
        }
        let keys: Vec<Key> = ranges.iter().map(|(key, ..)| *key).collect();
        let fetches = source.start(ranges.into_iter().map(|(_, d, r)| (d, r)).collect()).await?;
        for (key, fetch) in keys.into_iter().zip(fetches) {
            self.windows.push_back((key, tokio::spawn(fetch)));
        }
        Ok(())
    }
}

/// The window after `(d, start)`: the next one of `d`, else the first of the
/// next large value after `d` in batch order `following`.
fn successor((d, start): Key, following: &[Descriptor]) -> Option<Key> {
    if start + WINDOW < value_len(&d) {
        return Some((d, start + WINDOW));
    }
    let at = following.iter().position(|v| *v == d)? + 1;
    following[at..].iter().find(|v| value_len(v) > PACKED_BYTES as u64 && **v != d).map(|v| (*v, 0))
}

fn value_len(d: &Descriptor) -> u64 {
    u64::from_le_bytes(d[44..].try_into().unwrap())
}
