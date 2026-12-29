//! Requests from other peers to this node.
use futures_util::{StreamExt, stream};
use tl_core::{Error, Result};
use tl_types::{Extent, PeerId};

use super::client::SERVING;
use super::locality::Announcement;
use super::protocol::{Reply, Request};
use super::{Handlers, Node};
use crate::credit::Credit;
use crate::payload::{PayloadRef, SpoolFrame};
use crate::wire::{
    Connection, Reader, Route, SendStream, Sender, Streams, Wire, largest, read_control, refuse, send_control,
};

/// Extents read ahead for one peer.
const READ_AHEAD: usize = 8;

impl Streams for Node {
    async fn stream(&self, route: Route, mut out: SendStream, mut input: Reader) {
        if route.to != self.config.peer_id {
            let error = Error::NotFound(format!("this is not peer {:?}", route.to));
            return refuse(&mut out, error).await;
        }
        self.members.hear(&route.from);
        let Ok(request) = read_control(&mut input).await else { return };
        // A peer that is gone by now does not need an answer.
        let _ = match request {
            Request::Fetch { extents, window } => self.send_extents(extents, window, out, input).await,
            Request::Shuffle { stage, partition, consumer, from, window } => {
                let position = super::shuffle::Position { stage, partition, consumer, from };
                self.send_partition(&route.from, &route.run_id, position, window, out, input).await
            }
            request => {
                let reply = self.answer(route, request).await;
                async { send_control(&mut out, &reply).await.and_then(|()| out.finish()) }.await
            }
        };
    }

    fn waiting(&self, _: PeerId, _: Connection) {
        // Only a relay forwards streams. Dropping the connection makes the peer look elsewhere.
    }
}

impl Node {
    async fn answer(&self, route: Route, request: Request) -> Result<Reply> {
        let Route { from, run_id, .. } = route;
        match request {
            Request::Heartbeat(info) if info.peer_id == from => self.members.beat(info),
            Request::Heartbeat(_) => {
                return Err(Error::PermissionDenied("a peer can only announce itself".into()));
            }
            Request::Packs { oldest, start, packs } => {
                let known = self.packs().learn(&from, Announcement { oldest, start, packs })?;
                return Ok(Reply::Known(known));
            }
            Request::Dispatch(unit) => self.handlers()?.service.dispatch(&from, *unit).await?,
            Request::Receipt(receipt) => self.handlers()?.service.receipt(&from, *receipt).await?,
            Request::UnitFailed(unit, error) => {
                self.handlers()?.service.unit_failed(&from, *unit, error).await?;
            }
            Request::Cancel => {
                return Ok(Reply::Cancelled(self.handlers()?.service.cancel(&from, &run_id).await?));
            }
            Request::Publish(commit) => {
                // A peer that leaves or is overloaded must not fail a commit that the inbox can take.
                return match self.batch(&from, *commit).await {
                    Ok(result) => Ok(result.map_or(Reply::Declined, Reply::Published)),
                    Err(error) => Err(error),
                };
            }
            Request::Leave { stage, partition, consumer } => {
                let position = super::shuffle::Position { stage, partition, consumer, from: 0 };
                self.shuffles.leave(&from, &run_id, &position)?;
            }
            Request::Fetch { .. } | Request::Shuffle { .. } => {
                return Err(tl_core::runtime("this request needs a stream"));
            }
        }
        Ok(Reply::Done)
    }

    async fn send_extents(
        &self,
        extents: Vec<Extent>,
        window: Credit,
        mut out: SendStream,
        input: Reader,
    ) -> Wire<()> {
        let Handlers { storage, .. } = match self.handlers() {
            Ok(handlers) => handlers,
            Err(error) => {
                refuse(&mut out, error).await;
                return Ok(());
            }
        };
        send_control(&mut out, &Ok::<_, Error>(Reply::Done)).await?;
        let limit = largest(window);
        let mut sender = Sender::new(out, input, window, 0)?;
        let count = extents.len() as u64;
        let read = |extent: Extent| {
            let own = extent.len <= limit && self.packs().serves(&extent);
            let storage = storage.clone();
            async move {
                // Only what this node announced: its credentials may reach further than the peer's.
                let wanted = std::slice::from_ref(&extent);
                let data = if own { SERVING.scope((), storage.read(wanted)).await.ok() } else { None };
                let data = data.and_then(|mut found| found.pop());
                data.map_or(PayloadRef::Stored(extent), PayloadRef::Bytes)
            }
        };
        let mut payloads = stream::iter(extents).map(read).buffered(READ_AHEAD).zip(stream::iter(0_u64..));
        while let Some((payload, seq)) = payloads.next().await {
            sender.send(&SpoolFrame { seq, payload, last: seq + 1 == count }).await?;
        }
        sender.finish(count).await
    }
}
