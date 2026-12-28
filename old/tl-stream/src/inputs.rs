//! Everything one joined assignment may read: signed grants, live links and
//! the row selections its output must keep. The owner keeps every
//! capability beyond these grants out of this type.
pub(crate) mod deferred;
pub(crate) mod projection;
pub(crate) mod replay;
mod residency;
mod rows;
pub(crate) mod scopes;
pub(crate) mod selected;
pub(crate) mod sequence;
pub(crate) mod tasks;
pub(crate) use replay::RemoteReplay;
pub(crate) use selected::SelectedInput;

use crate::feed::{End, Feed, FeedLink, FeedPipes, LinkedFeed};
use arrow_array::RecordBatch;
use futures::{
    Stream, StreamExt,
    stream::{self, BoxStream},
};
use sequence::{SEQUENCE_PAGE, Sequence};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::{Field, Schema, SlotKey};
use tl_pack::{OutputFrame, WorkerBlobs};
use tl_work::Scan;

#[derive(Serialize, Deserialize)]
pub struct RemoteInputs {
    #[serde(skip)]
    pub disk: Option<tl_pack::Residency>,
    #[serde(skip)]
    pub blob_disk: Option<tl_pack::Residency>,
    #[serde(default, skip_serializing_if = "tl_core::Set::is_empty")]
    pub pinned: tl_core::Set<Hash>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pin_blobs: bool,
    pub completion_order: bool,
    pub ready_scope: Option<tl_graph::InvocationScope>,
    #[serde(skip)]
    pub deltas: Mutex<Vec<u8>>,
    pub subscribers: tl_core::Set<String>,
    pub outgoing: Option<FeedLink>,
    pub incoming: Option<FeedLink>,
    #[serde(skip)]
    pub pipes: LinkedFeed,
    pub closed_iterator: bool,
    pub recovery_size: Option<usize>,
    /// Keep the rows for a retry and publish nothing.
    pub holds_rows: bool,
    pub live_recovery: bool,
    pub replay: Option<RemoteReplay>,
    pub actor: Option<crate::actor::ActorAssignment>,
    pub bundle: bool,
    pub selected: Option<SelectedInput>,
    pub direct: Map<SlotKey, deferred::DeferredProjection>,
    pub ordered: Map<SlotKey, Vec<u32>>,
    pub gathered: Map<SlotKey, (tl_pack::QueryGrants, Vec<Vec<u64>>)>,
    pub selection: Option<tl_work::ChangedUnit>,
    pub widths: Vec<usize>,
    pub fields: Map<SlotKey, Field>,
    pub slots: Map<SlotKey, (Hash, Schema, Vec<usize>)>,
    pub grants: tl_pack::QueryGrants,
}

impl RemoteInputs {
    pub fn warm(
        &mut self,
        hub: &FeedPipes,
        run: &str,
        mut lookup: impl FnMut(&Hash) -> Option<bytes::Bytes>,
    ) -> Result<()> {
        for column in self.direct.values_mut().flatten().filter_map(|(_, column)| column.as_mut()) {
            column.cached =
                Some(hub.column(run, &column.hash)?.ok_or_else(|| invalid("missing deferred column"))?);
        }
        for grant in self.grants.columns() {
            grant.cached = lookup(grant.checksum());
        }
        Ok(())
    }

    pub fn checksums(&mut self) -> impl Iterator<Item = (&Hash, bool, bool)> {
        self.direct
            .values()
            .flatten()
            .filter_map(|(_, column)| column.as_ref().map(|c| (&c.hash, true, c.files)))
            .chain(self.grants.columns().take(8).map(|g| (g.checksum(), false, false)))
    }

    pub fn input(&self, slot: &str) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let stream = self.open_slot(slot)?;
        let projected = self.direct.contains_key(slot)
            || self.slots.get(slot).is_some_and(|(_, _, projection)| !projection.is_empty());
        let Some(order) = self.ordered.get(slot).filter(|_| projected) else {
            return Ok(stream);
        };
        let order = order.clone();
        Ok(sequence::reorder_frames(stream, order.len() as u64, move |start, end| {
            Ok(order[start as usize..end as usize].iter().map(|n| u64::from(*n)).collect())
        }))
    }
    pub fn delivery_order(&self, domain: &str, rows: usize) -> Result<Option<Vec<u32>>> {
        let Some(order) = self.ordered.get(domain) else { return Ok(None) };
        if order.len() != rows {
            return Err(Error::PlanStale);
        }
        Ok(Some(order.clone()))
    }
    fn open_slot(&self, slot: &str) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        if let Some(stream) = self.pipes.open(slot)? {
            return Ok(stream);
        }
        if let Some(pages) = self.direct.get(slot) {
            return Ok(deferred::open(slot.to_string(), pages.clone()));
        }
        let (root, schema, projection) = self.slots.get(slot).ok_or(Error::PlanStale)?;
        let (grant, mut rows) = match self.gathered.get(slot) {
            Some((grant, rows)) => (grant, rows.clone()),
            None => {
                let Some(selection) = self.selected.as_ref().filter(|s| s.slots.contains(slot)) else {
                    return Ok(self.grants.assigned(Scan { root, schema, projection }));
                };
                (&self.grants, selection.rows.clone())
            }
        };
        rows.retain(|p| !p.is_empty());
        Ok(grant
            .assigned(Scan { root, schema, projection })
            .enumerate()
            .map(move |(i, batch)| rows::take(&batch?, rows.get(i).ok_or(Error::PlanStale)?))
            .boxed())
    }

    pub fn deferred(&self, port: &str) -> bool {
        self.subscribers.contains(port) && self.outgoing.is_none()
    }
    pub async fn attach(&mut self, hub: &FeedPipes) -> Result<()> {
        let start = |link: Option<FeedLink>, publisher| async move {
            match link {
                Some(link) => hub.pair(link, publisher).await.map(Some),
                None => Ok(None),
            }
        };
        let (reader, writer) =
            futures::try_join!(start(self.incoming.take(), false), start(self.outgoing.clone(), true))?;
        if let Some(End::Reader(readers)) = reader {
            self.pipes.readers = readers;
        }
        if let Some(End::Writer(mut feed)) = writer {
            if self.completion_order {
                let port = feed.ports.remove("").ok_or(Error::PlanStale)?;
                feed.arrival.insert(self.ready_scope.ok_or(Error::PlanStale)?, port);
            }
            self.pipes.feed = Some(feed);
        } else if self.completion_order {
            self.pipes.feed = Some(Feed::default());
        }
        Ok(())
    }
    pub fn pipe<'a>(
        &'a self,
        batches: impl Stream<Item = Result<RecordBatch>> + Send + 'a,
    ) -> BoxStream<'a, Result<RecordBatch>> {
        match &self.pipes.feed {
            Some(feed) if !self.completion_order => feed.batches(batches).boxed(),
            _ => batches.boxed(),
        }
    }
    pub async fn close_pipe(&self) {
        if let Some(feed) = &self.pipes.feed {
            feed.close().await;
        }
    }

    pub fn links(&self) -> impl Iterator<Item = (&Hash, &Map<SlotKey, Option<usize>>, bool)> {
        self.incoming
            .iter()
            .map(|l| (&l.id, &l.columns, false))
            .chain(self.outgoing.iter().map(|l| (&l.id, &l.columns, true)))
    }

    /// Forward completions as they arrive and yield rows in input order.
    pub fn canonical<'a>(
        &'a self,
        frames: impl Stream<Item = Result<OutputFrame>> + Send + 'a,
    ) -> BoxStream<'a, Result<RecordBatch>> {
        stream::try_unfold((frames.boxed(), Sequence::default()), move |(mut frames, mut seq)| async move {
            let feed = self.pipes.feed.as_ref().ok_or(Error::PlanStale)?;
            let next = seq
                .next_frame(
                    &mut frames,
                    feed,
                    || Ok(()),
                    |seq| {
                        if seq.delivered > SEQUENCE_PAGE {
                            return Err(invalid("joined order exceeds metadata budget"));
                        }
                        if !seq.deltas.is_empty() {
                            *self.deltas.lock().map_err(|_| Error::PlanStale)? =
                                std::mem::take(&mut seq.deltas);
                        }
                        Ok(())
                    },
                )
                .await?;
            Ok(next.map(|batch| (batch, (frames, seq))))
        })
        .boxed()
    }

    pub fn completion(&self) -> Result<Vec<u8>> {
        Ok(std::mem::take(&mut *self.deltas.lock().map_err(|_| Error::PlanStale)?))
    }

    pub fn resuming(&self) -> bool {
        self.replay.is_some()
    }
    pub async fn resume_rows(&self, schema: Option<&Schema>) -> Result<Option<tl_pack::Replay>> {
        let Some(saved) = &self.replay else { return Ok(None) };
        saved.plan.read(schema, |scan| saved.grants.assigned(scan)).await.map(Some)
    }

    pub fn publisher<'a>(&self, worker: WorkerBlobs<'a>) -> WorkerBlobs<'a> {
        worker.publishing(self.subscribers.clone(), self.blob_disk.clone().or_else(|| self.disk.clone()))
    }
}

#[cfg(test)]
mod tests;
