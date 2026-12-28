//! A worker frame joined across parents reaches the feed as a burst of
//! per-parent frames. A plain subscriber slot receives the burst's rows as
//! one page, so a downstream turn covers the burst instead of one parent.
//! Bursts never span worker frames: rows wait only for frames already here.
use super::*;

/// Pages held per (port index, slot index) while a burst is open.
type Held = Map<(usize, usize), Vec<RecordBatch>>;

#[derive(Default)]
pub(crate) struct Burst(std::sync::Mutex<Option<Held>>);

impl Feed {
    /// Ordered, windowed, routed and deferred subscribers count, window or
    /// route every page, so only plain slots receive bursts.
    pub(crate) async fn burst(&self, open: bool) -> Result<()> {
        if open {
            let plain = self.arrival.is_empty() && self.ready.is_none() && self.routes.is_none();
            if plain && self.deferred.is_none() {
                *self.burst.0.lock().map_err(|_| Error::PlanStale)? = Some(Map::new());
            }
            return Ok(());
        }
        let held = self.burst.0.lock().map_err(|_| Error::PlanStale)?.take().unwrap_or_default();
        let mut ports = Map::<usize, Vec<(usize, Vec<RecordBatch>)>>::new();
        for ((port, slot), pages) in held {
            ports.entry(port).or_default().push((slot, pages));
        }
        for (index, slots) in ports {
            let port = self.destinations().find(|p| p.index == index).ok_or(Error::PlanStale)?;
            // Small values stay inline in one frame and large ones are behind
            // descriptors in the next. Those cannot share a page. A reader
            // takes one page of every slot at a time, so all are cut alike.
            let mut start = 0;
            while let Some(run) = shared(&slots, start) {
                for (slot, pages) in &slots {
                    let (_, _, tx) = port.slots.get(*slot).ok_or(Error::PlanStale)?;
                    let pages = pages.get(start..start + run).ok_or(Error::PlanStale)?;
                    let page = match pages {
                        [page] => page.clone(),
                        pages => arrow_select::concat::concat_batches(&pages[0].schema(), pages)
                            .map_err(tl_core::runtime)?,
                    };
                    // A closed subscriber detached; the owner still checks its lease.
                    let _ = tx.send(Some(page)).await;
                }
                start += run;
            }
        }
        Ok(())
    }

    /// Holds `page` while a burst is open; otherwise returns it to send now.
    pub(crate) fn hold(&self, port: usize, slot: usize, page: RecordBatch) -> Result<Option<RecordBatch>> {
        let mut held = self.burst.0.lock().map_err(|_| Error::PlanStale)?;
        let Some(pages) = held.as_mut() else { return Ok(Some(page)) };
        pages.entry((port, slot)).or_default().push(page);
        Ok(None)
    }
}

/// How many pages from `start` keep their schema in every slot.
fn shared(slots: &[(usize, Vec<RecordBatch>)], start: usize) -> Option<usize> {
    let run = |pages: &[RecordBatch]| {
        let first = pages.first()?.schema_ref();
        Some(pages.iter().take_while(|page| page.schema_ref() == first).count())
    };
    slots.iter().filter_map(|(_, pages)| run(pages.get(start..)?)).min()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};

    fn page(start: i64, rows: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(start..start + rows));
        RecordBatch::try_from_iter([("v", column)]).unwrap()
    }

    fn values(page: &RecordBatch) -> Vec<i64> {
        page.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()
    }

    #[tokio::test]
    async fn a_burst_reaches_a_plain_slot_as_one_page_in_order() {
        let (tx, mut rx) = mpsc::channel(1);
        let port = FeedPort { slots: vec![("v".into(), Some(0), tx)], ..FeedPort::default() };
        let feed = Feed { ports: Map::from([(String::new(), port)]), ..Feed::default() };
        feed.burst(true).await.unwrap();
        for i in 0..3 {
            feed.push(Some(""), &page(i * 2, 2)).await.unwrap();
        }
        assert!(rx.try_recv().is_err(), "held until the burst closes");
        let (sent, received) = tokio::join!(feed.burst(false), rx.recv());
        sent.unwrap();
        assert_eq!(values(&received.unwrap().unwrap()), [0, 1, 2, 3, 4, 5]);
        // Outside a burst every page goes out at once.
        let last = page(6, 1);
        let (sent, received) = tokio::join!(feed.push(Some(""), &last), rx.recv());
        sent.unwrap();
        assert_eq!(values(&received.unwrap().unwrap()), [6]);
    }

    /// Regression: frames with small and large files could not be joined, and
    /// a reader that takes one page of every slot must not wait for the rest.
    #[tokio::test]
    async fn slots_with_mixed_layouts_are_cut_alike() {
        let (files, mut file) = mpsc::channel(1);
        let (numbers, mut number) = mpsc::channel(1);
        let slots = vec![("f".into(), Some(0), files), ("n".into(), Some(1), numbers)];
        let port = FeedPort { slots, ..FeedPort::default() };
        let feed = Feed { ports: Map::from([(String::new(), port)]), ..Feed::default() };
        feed.burst(true).await.unwrap();
        for (i, large) in [false, false, true, false, true].into_iter().enumerate() {
            let value: ArrayRef = if large {
                let ids = [[7u8; 52]].into_iter();
                Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter(ids).unwrap())
            } else {
                Arc::new(arrow_array::BinaryArray::from_iter_values([b"a"]))
            };
            let n: ArrayRef = Arc::new(Int64Array::from_iter_values([i as i64]));
            let page = RecordBatch::try_from_iter([("f", value), ("n", n)]).unwrap();
            feed.push(Some(""), &page).await.unwrap();
        }
        let read = async {
            let mut rows = Vec::new();
            for _ in 0..4 {
                let file = file.recv().await.unwrap().unwrap();
                rows.push((file.num_rows(), values(&number.recv().await.unwrap().unwrap())));
            }
            rows
        };
        let both = async { tokio::join!(feed.burst(false), read) };
        let limit = std::time::Duration::from_secs(20);
        let (sent, rows) = tokio::time::timeout(limit, both).await.expect("no slot waits for another");
        sent.unwrap();
        assert_eq!(rows, [(2, vec![0, 1]), (1, vec![2]), (1, vec![3]), (1, vec![4])]);
    }
}
