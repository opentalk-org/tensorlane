//! Two co-resident joined leases rendezvous using a one-use edge identifier.
//! The publisher and reader share Arrow arrays under the normal slot projection.
use super::*;
mod spool;
use bytes::Bytes;
use tl_core::Hash;
use tl_pack::{RetainedColumn, WorkerBlobs};
use tokio::sync::oneshot;

/// One edge between two assignments of the same run.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct FeedLink {
    pub id: Hash,
    pub columns: Map<SlotKey, Option<usize>>,
}

pub(crate) enum End {
    Reader(Readers),
    Writer(Feed),
}

#[derive(Default)]
pub struct FeedPipes(Mutex<Map<Hash, (End, oneshot::Sender<()>)>>, Mutex<Map<Hash, spool::Run>>);

impl FeedPipes {
    pub(crate) async fn publish(
        &self,
        link: FeedLink,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<()> {
        let End::Writer(feed) = self.pair(link, true).await? else { return Err(Error::PlanStale) };
        let mut rows = std::pin::pin!(rows);
        while let Some(page) = rows.try_next().await? {
            feed.push(Some(""), &page).await?;
        }
        feed.close().await;
        Ok(())
    }

    pub fn blobs_shared<'a>(
        &self,
        run: &str,
        temporary: Arc<std::sync::atomic::AtomicBool>,
        worker: WorkerBlobs<'a>,
    ) -> Result<WorkerBlobs<'a>> {
        Ok(worker.temporary_shared(self.pool(run)?, temporary))
    }
    fn pool(&self, run: &str) -> Result<tl_pack::Pool> {
        let mut jobs = self.1.lock().map_err(|_| Error::PlanStale)?;
        Ok(Self::run(&mut jobs, run)?.pool.clone())
    }
    fn run<'a>(jobs: &'a mut Map<Hash, spool::Run>, run: &str) -> Result<&'a mut spool::Run> {
        if jobs.len() >= 64 && !jobs.contains_key(run) {
            return Err(invalid("temporary run slots exhausted"));
        }
        Ok(jobs.entry(run.to_owned()).or_default())
    }
}

impl FeedPipes {
    pub(crate) async fn pair(&self, link: FeedLink, publisher: bool) -> Result<End> {
        let (end, ready) = {
            let mut queue = self.0.lock().map_err(|_| Error::PlanStale)?;
            queue.retain(|_, (_, tx)| !tx.is_closed());
            if let Some((other, signal)) = queue.remove(&link.id) {
                if matches!(other, End::Writer(_)) != publisher {
                    return Err(Error::PlanStale);
                }
                signal.send(()).map_err(|_| Error::PlanStale)?;
                return Ok(other);
            }
            let mut feed = Feed::default();
            let port = feed.port("", None);
            let mut readers = Readers::new();
            for (slot, column) in link.columns {
                let (tx, rx) = mpsc::channel(1);
                port.slots.push((slot.clone(), column, tx));
                readers.insert(slot, Mutex::new(Some(independent_reader(rx))));
            }
            let (mut current, mut other) = (End::Reader(readers), End::Writer(feed));
            if publisher {
                std::mem::swap(&mut current, &mut other);
            }
            let (signal, ready) = oneshot::channel();
            queue.insert(link.id, (other, signal));
            (current, ready)
        };
        ready.await.map_err(|_| Error::PlanStale)?;
        Ok(end)
    }
}

#[derive(Default)]
pub struct LinkedFeed {
    pub readers: Readers,
    pub feed: Option<Feed>,
}
impl LinkedFeed {
    pub(crate) fn open(&self, slot: &str) -> Result<Option<Reader>> {
        let Some(stream) = self.readers.get(slot) else { return Ok(None) };
        let reader = stream.lock().map_err(|_| Error::PlanStale)?.take().ok_or(Error::PlanStale)?;
        Ok(Some(reader))
    }
}
impl FeedPipes {
    /// A remote bridge occupies the opposite end of the local pipe. Send
    /// projected columns only. A complete row-count frame precedes each page.
    pub async fn export<F: Future<Output = Result<()>> + Send>(
        &self,
        run: &str,
        id: Hash,
        columns: Map<SlotKey, Option<usize>>,
        mut send: impl FnMut(Bytes) -> F + Send,
    ) -> Result<()> {
        let mut files = tl_pack::Bridge::new(self.pool(run)?);
        let End::Reader(readers) = self.pair(FeedLink { id, columns }, false).await? else {
            return Err(Error::PlanStale);
        };
        let mut streams = readers
            .into_values()
            .map(|r| r.into_inner().map_err(|_| Error::PlanStale)?.ok_or(Error::PlanStale))
            .collect::<Result<Vec<_>>>()?;
        loop {
            let mut rows = None;
            for stream in &mut streams {
                let Some(batch) = stream.try_next().await? else {
                    if rows.is_some() {
                        return Err(Error::PlanStale);
                    }
                    return send(Bytes::from_static(&[0])).await;
                };
                if rows.is_none() {
                    rows = Some(batch.num_rows());
                    send(Bytes::copy_from_slice(&(batch.num_rows() as u64).to_le_bytes())).await?;
                }
                if rows != Some(batch.num_rows()) {
                    return Err(Error::PlanStale);
                }
                if let Some(array) = batch.columns().first() {
                    send(tl_columns::encode_column(array.clone()).await?).await?;
                    files.send(array, &mut send).await?;
                }
            }
        }
    }

    pub async fn import<F: Future<Output = Result<Bytes>> + Send>(
        &self,
        run: &str,
        id: Hash,
        columns: Map<SlotKey, Option<usize>>,
        mut receive: impl FnMut() -> F + Send,
    ) -> Result<()> {
        let mut files = tl_pack::Bridge::new(self.pool(run)?);
        let End::Writer(feed) = self.pair(FeedLink { id, columns }, true).await? else {
            return Err(Error::PlanStale);
        };
        loop {
            let packet = receive().await?;
            match &*packet {
                [0] => {
                    feed.close().await;
                    return Ok(());
                }
                [1] => return Ok(()),
                _ => (),
            }
            let rows = u64::from_le_bytes(packet.as_ref().try_into().map_err(|_| Error::PlanStale)?);
            if !(1..=64 << 20).contains(&rows) {
                return Err(Error::PlanStale);
            }
            for (name, column, tx) in &feed.ports[""].slots {
                let batch = if column.is_some() {
                    let data = receive().await?;
                    if data.as_ref() == [1] {
                        return Ok(());
                    }
                    let array = tl_columns::decode_column(data).await?;
                    if array.len() as u64 != rows {
                        return Err(Error::PlanStale);
                    }
                    files.receive(&array, &mut receive).await?;
                    RecordBatch::try_from_iter([(name, array)]).map_err(tl_core::runtime)?
                } else {
                    tl_columns::count_batch(rows as usize)?
                };
                let _ = tx.send(Some(batch)).await;
            }
        }
    }
}

impl FeedPipes {
    // A deferred temporary projection needs the same file capability as
    // the live stream. Reject substituted column bytes before decoding any
    // descriptors or creating temporary files from peer data.
    async fn projected(
        &self,
        run: &str,
        hash: &str,
        column: Bytes,
    ) -> Result<(tl_pack::Bridge, arrow_array::ArrayRef)> {
        if blake3::hash(&column).to_hex().as_str() != hash {
            return Err(invalid("temporary column checksum mismatch"));
        }
        Ok((tl_pack::Bridge::new(self.pool(run)?), tl_columns::decode_column(column).await?))
    }

    pub async fn send_files<F: Future<Output = Result<()>> + Send>(
        &self,
        run: &str,
        hash: &str,
        column: Bytes,
        mut send: impl FnMut(Bytes) -> F + Send,
    ) -> Result<()> {
        let (mut files, array) = self.projected(run, hash, column).await?;
        files.send(&array, &mut send).await
    }

    pub async fn receive_files<F: Future<Output = Result<Bytes>> + Send>(
        &self,
        run: &str,
        hash: &str,
        column: Bytes,
        mut receive: impl FnMut() -> F + Send,
    ) -> Result<()> {
        let (mut files, array) = self.projected(run, hash, column).await?;
        files.receive(&array, &mut receive).await
    }
}
