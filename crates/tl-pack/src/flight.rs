//! Concurrent reads of one extent share a single request. The jobs of a wide
//! DAG start together over the same input, and each would otherwise miss the
//! disposable cache at once (parity R5: 99 identical GETs of one range).
//!
//! A query also reads one extent once, whatever the timing: the sources of an
//! aligned scan may hold the same physical extent (an extension column equal
//! to its input), and a local read can finish before the next source asks for
//! it. A query's readers therefore keep the extents they asked for, oldest
//! first, up to `RETAINED` bytes, and drop them with the query.
use bytes::Bytes;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tl_core::{Error, Map, Result};
use tokio::sync::OnceCell;

/// Object key, generation tag and byte range of one physical extent.
type Extent = (String, String, u64, u64);
type Cell = Arc<OnceCell<Bytes>>;

/// Bytes one query keeps after reading them: the windows that two aligned
/// sources prefetch for one step (`data::reader` prefetches 16 MiB a source).
const RETAINED: u64 = 32 << 20;

#[derive(Clone, Default)]
pub struct Flights {
    /// Extents in flight in this process, retired once answered.
    active: Arc<Mutex<Map<Extent, Cell>>>,
    /// Extents this query asked for; absent outside a query.
    query: Option<Arc<Mutex<Retained>>>,
}

#[derive(Default)]
struct Retained {
    cells: Map<Extent, Cell>,
    order: VecDeque<Extent>,
    bytes: u64,
}

/// One reader's claim on an extent.
pub struct Flight {
    active: Arc<Mutex<Map<Extent, Cell>>>,
    extent: Extent,
    cell: Cell,
}

impl Flights {
    /// Flights that also keep this query's answered extents. Fetches still
    /// share in-flight requests with every other reader of the store.
    pub fn scoped(&self) -> Self {
        Self { active: self.active.clone(), query: Some(Arc::default()) }
    }

    /// Claims `extent` without waiting. Claims made in order by one query
    /// retain in that order, so which extents it reuses never depends on timing.
    pub fn join(&self, extent: Extent) -> Result<Flight> {
        let mut query = match &self.query {
            Some(query) => Some(query.lock().map_err(|_| Error::PlanStale)?),
            None => None,
        };
        if let Some(cell) = query.as_ref().and_then(|q| q.cells.get(&extent)) {
            return Ok(Flight { active: self.active.clone(), extent, cell: cell.clone() });
        }
        let cell =
            self.active.lock().map_err(|_| Error::PlanStale)?.entry(extent.clone()).or_default().clone();
        if let Some(query) = query.as_mut() {
            query.keep(&extent, &cell);
        }
        Ok(Flight { active: self.active.clone(), extent, cell })
    }
}

impl Retained {
    fn keep(&mut self, extent: &Extent, cell: &Cell) {
        let size = extent.3.saturating_sub(extent.2);
        if size > RETAINED {
            return;
        }
        self.cells.insert(extent.clone(), cell.clone());
        self.order.push_back(extent.clone());
        self.bytes += size;
        while self.bytes > RETAINED {
            let Some(old) = self.order.pop_front() else { break };
            self.cells.remove(&old);
            self.bytes -= old.3.saturating_sub(old.2);
        }
    }
}

impl Flight {
    /// Runs `fetch` once for every reader that asks while it is in flight. A
    /// failed or cancelled fetch hands the extent to the next waiting reader.
    pub async fn read<F: Future<Output = Result<Bytes>>>(self, fetch: impl FnOnce() -> F) -> Result<Bytes> {
        self.cell.get_or_try_init(fetch).await.cloned()
    }
}

impl Drop for Flight {
    /// Retires the flight once its claim ends, answered, failed, cancelled or
    /// unused: later readers outside this query go to the residency cache or
    /// storage and observe its current state. Readers still waiting keep the cell.
    fn drop(&mut self) {
        let Ok(mut active) = self.active.lock() else { return };
        if active.get(&self.extent).is_some_and(|current| Arc::ptr_eq(current, &self.cell)) {
            active.remove(&self.extent);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn concurrent_reads_of_one_extent_share_one_fetch() {
        let flights = Flights::default();
        let fetches = AtomicUsize::new(0);
        let (gate, open) = tokio::sync::watch::channel(false);
        let extent = || ("k".to_string(), "e".to_string(), 0, 3);
        let read = || {
            flights.join(extent()).unwrap().read(|| {
                let mut open = open.clone();
                let fetches = &fetches;
                async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    open.wait_for(|ready| *ready).await.map_err(|_| Error::PlanStale)?;
                    Ok(Bytes::from_static(b"abc"))
                }
            })
        };
        let readers = futures::future::join_all((0..16).map(|_| read()));
        let release = async {
            tokio::task::yield_now().await;
            gate.send(true).unwrap();
        };
        let (results, ()) = futures::join!(readers, release);
        assert!(results.iter().all(|r| r.as_deref() == Ok(&b"abc"[..])));
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // A finished flight is retired: the next read fetches again.
        assert_eq!(read().await.as_deref(), Ok(&b"abc"[..]));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_query_reads_each_extent_once_and_never_across_generations() -> Result<()> {
        let store = Flights::default();
        let query = store.scoped();
        let fetches = AtomicUsize::new(0);
        let read = |flights: &Flights, tag: &str, range: std::ops::Range<u64>| {
            let claim = flights.join(("k".into(), tag.into(), range.start, range.end));
            let fetches = &fetches;
            async move {
                claim?
                    .read(|| async move {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        Ok(Bytes::from_static(b"abc"))
                    })
                    .await
            }
        };
        // Sequential reads of one extent: the second finds the first answered.
        read(&query, "e", 0..3).await?;
        read(&query, "e", 0..3).await?;
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // Another generation or range of the object is another extent.
        read(&query, "f", 0..3).await?;
        read(&query, "e", 3..6).await?;
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
        // Neither the store nor another query keeps what this query read.
        read(&store, "e", 0..3).await?;
        read(&store.scoped(), "e", 0..3).await?;
        assert_eq!(fetches.load(Ordering::SeqCst), 5);
        Ok(())
    }

    #[tokio::test]
    async fn a_query_keeps_only_its_most_recent_extents() -> Result<()> {
        let query = Flights::default().scoped();
        let fetches = AtomicUsize::new(0);
        let read = |start: u64| {
            let claim = query.join(("k".into(), "e".into(), start, start + RETAINED / 2));
            let fetches = &fetches;
            async move {
                claim?
                    .read(|| async move {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        Ok(Bytes::new())
                    })
                    .await
            }
        };
        for start in [0, RETAINED, 2 * RETAINED] {
            read(start).await?;
        }
        // The first extent left to stay within `RETAINED`; the last two remain.
        read(2 * RETAINED).await?;
        read(RETAINED).await?;
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
        read(0).await?;
        assert_eq!(fetches.load(Ordering::SeqCst), 4);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_fetch_passes_the_extent_to_a_waiting_reader() {
        let flights = Flights::default();
        let extent = ("k".to_string(), "e".to_string(), 0, 1);
        let failed =
            flights.join(extent.clone()).unwrap().read(|| async { Err::<Bytes, _>(Error::PlanStale) }).await;
        assert_eq!(failed, Err(Error::PlanStale));
        let read = flights.join(extent).unwrap().read(|| async { Ok(Bytes::from_static(b"x")) }).await;
        assert_eq!(read.as_deref(), Ok(&b"x"[..]));
    }
}
