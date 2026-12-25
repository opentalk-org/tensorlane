//! Issue one mutual TLS ticket for an already authorized column read.
//! A relay forwards opaque records on the two outbound worker connections.
use super::*;
mod identity;
pub(super) use identity::{Links, grant};
use std::time::{SystemTime, UNIX_EPOCH};
use tl_core::{Hash, Map, digest};
use tl_job::PeerGrant;

#[derive(Clone)]
pub(super) struct Peer {
    pub ip: std::net::IpAddr,
    pub runs: Arc<Mutex<Map<String, std::sync::Weak<Links>>>>,
    pub relay: Option<relay::Hub>,
    pub lane: Arc<tokio::sync::Mutex<Lane>>,
}
type Locked = tokio::sync::OwnedMutexGuard<Lane>;

impl Peer {
    fn admit(&self, run: &str, sessions: &Arc<Links>) -> Result<()> {
        self.runs.lock().map_err(|_| Error::PlanStale)?.insert(run.to_owned(), Arc::downgrade(sessions));
        Ok(())
    }

    // All placement closures share one admission. Only after the last
    // closure has dropped can the worker retire the run's private spool.
    pub fn ack(&self) -> Result<Payload> {
        let mut closed = Vec::new();
        self.runs.lock().map_err(|_| Error::PlanStale)?.retain(|run, links| {
            if links.strong_count() == 0 {
                closed.push(run.clone());
                false
            } else {
                true
            }
        });
        if closed.is_empty() {
            return Ok(Payload::Bytes(Default::default()));
        }
        Ok(Payload::Bytes(serde_json::to_vec(&closed).map_err(runtime)?.into()))
    }
    // Both compute and SQL acquire peer lanes in one stable order. No
    // registry lock is held while a transfer ahead of us completes.
    async fn pair(&self, other: &Self) -> (Locked, Locked) {
        let a = self.lane.clone();
        let b = other.lane.clone();
        if Arc::as_ptr(&a) < Arc::as_ptr(&b) {
            (a.lock_owned().await, b.lock_owned().await)
        } else {
            let b = b.lock_owned().await;
            (a.lock_owned().await, b)
        }
    }
}

#[derive(Clone)]
pub(super) struct Peers {
    pub pool: Arc<Nodes>,
    pub trusted: bool,
    pub local: Peer,
    pub sessions: Arc<Links>,
    pub sources: Arc<Mutex<Map<(Hash, bool), Peer>>>,
    pub links: Arc<Mutex<Map<Hash, Peer>>>,
}

impl Peers {
    /// Reserve both peer lanes without waiting on the worker registry.
    /// Once the ranges split, losing either producer fails the whole lease.
    pub fn projection(
        &self,
        job: &tl_job::JobAssignment,
        inputs: &mut tl_store::IssuedInputs,
    ) -> Result<Option<impl Future<Output = Result<()>> + Send + 'static + use<>>> {
        let tl_job::JobTask::Execute(work) = &job.task else { return Ok(None) };
        let ordered = tl_coord::ordered_keys(&work.operation)?;
        if ordered.is_none() && work.operation.selection_slot() != Some("$in0") {
            return Ok(None);
        }
        let profile = work.operation.hints.get("profile");
        let Ok(b) = self.local.lane.clone().try_lock_owned() else { return Ok(None) };
        let candidate = self.pool.0.lock().unwrap().iter().find_map(|worker| {
            if worker.slots == 0
                || (self.trusted && !worker.trusted)
                || profile.is_some_and(|p| !worker.profiles.contains_key(p))
            {
                return None;
            }
            let a = worker.peer.lane.clone().try_lock_owned().ok()?;
            let slot = worker.query.clone().try_reserve_owned().ok()?;
            Some((a, slot, worker.peer.clone()))
        });
        let Some((a, slot, source)) = candidate else { return Ok(None) };
        let id = digest("sql-pipeline-v1", [serde_json::to_vec(&job.lease).map_err(runtime)?]);
        let Some(projection) = inputs.split_projection(&work.operation, &work.stage, id.clone(), ordered)
        else {
            return Ok(None);
        };
        let (mut offer, mut fetch) = grant(&job.lease.run, id.clone(), &id)?;
        offer.stream = Some(projection.channels().clone());
        fetch.stream.clone_from(&offer.stream);
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?;
        let task = QueryAssignment {
            id: id.clone(),
            expires_at_s: now.as_secs() + 900,
            request: tl_job::QueryTask::<(), (), (), _>::Projection(projection),
        };
        source.admit(&job.lease.run, &self.sessions)?;
        let terminal = Nodes::submit_task(slot, &task, None, None)?;
        let transfer = tokio::spawn(async move {
            let result = exchange(&a, &b, source.ip, source.relay.as_ref(), offer, fetch).await;
            if result.is_err() {
                a.cancel();
                b.cancel();
            }
            result
        });
        Ok(Some(async move {
            if !Nodes::small_reply(&id, terminal).await?.is_empty() {
                return Err(invalid("unexpected SQL partition payload"));
            }
            transfer.await.map_err(runtime)?
        }))
    }

    pub fn remember(&self, block: &tl_store::ReceivedBlock, required: bool) -> Result<()> {
        let mut sources = self.sources.lock().unwrap();
        for (hash, _) in block.block().ranges() {
            if !required && sources.len() >= 256 {
                continue;
            }
            if sources.len() >= 65536 {
                return Err(invalid("peer projection metadata exhausted"));
            }
            sources.insert((hash, required), self.local.clone());
        }
        Ok(())
    }

    pub async fn warm(
        &self,
        job: &tl_job::JobAssignment,
        inputs: &mut tl_stream::RemoteInputs,
    ) -> Result<()> {
        self.local.admit(&job.lease.run, &self.sessions)?;
        let mut sent = tl_core::Set::new();
        let mut groups = Vec::<(Peer, bool, Vec<(Hash, bool)>)>::new();
        for (hash, required, files) in inputs.checksums() {
            if files && !self.trusted {
                return Err(invalid("temporary files need an authorized node"));
            }
            if !sent.insert(hash.clone()) {
                continue;
            }
            let Some(source) = self.sources.lock().unwrap().get(&(hash.clone(), required)).cloned() else {
                if required {
                    return Err(invalid("missing temporary producer"));
                }
                continue;
            };
            if Arc::ptr_eq(&source.lane, &self.local.lane) {
                continue;
            }
            if let Some((_, _, ranges)) = groups.iter_mut().find(|(peer, need, chunks)| {
                chunks.len() < 256 && *need == required && Arc::ptr_eq(&peer.lane, &source.lane)
            }) {
                ranges.push((hash.clone(), files));
            } else {
                groups.push((source, required, vec![(hash.clone(), files)]));
            }
        }
        for (source, required, ranges) in groups {
            let (a, b) = if required {
                source.pair(&self.local).await
            } else {
                let Ok(a) = source.lane.clone().try_lock_owned() else { continue };
                let Ok(b) = self.local.lane.clone().try_lock_owned() else { continue };
                (a, b)
            };
            let scope = digest(
                "joined-projection-v1",
                [serde_json::to_vec(&(&job.lease, required, &ranges)).map_err(runtime)?],
            );
            let (mut offer, mut fetch) =
                self.sessions.grant(&source, &self.local, &job.lease.run, scope, &ranges[0].0)?;
            offer.retained = required;
            fetch.retained = required;
            offer.ranges = ranges.clone();
            fetch.ranges = ranges;
            // A cancelled reader must not leave the next pair of peers in
            // the middle of a handshake or a ciphertext frame sequence.
            tokio::spawn(async move {
                let ready = exchange(&a, &b, source.ip, source.relay.as_ref(), offer, fetch);
                let result = timeout(Duration::from_secs(30), ready).await.map_err(runtime).and_then(|r| r);
                if result.is_err() {
                    a.cancel();
                    b.cancel();
                }
                result
            })
            .await
            .map_err(runtime)??;
        }
        for (id, columns, writer) in inputs.links() {
            // Both leases were bound in the same admission. In-process
            // streams rendezvous directly in the worker's pipe registry.
            let (source, target) = {
                let mut links = self.links.lock().map_err(|_| tl_core::Error::PlanStale)?;
                let Some(other) = links.remove(id) else {
                    links.insert(id.clone(), self.local.clone());
                    continue;
                };
                if Arc::ptr_eq(&other.lane, &self.local.lane) {
                    continue;
                }
                if writer { (self.local.clone(), other) } else { (other, self.local.clone()) }
            };
            let scope = digest(
                "joined-stream-v1",
                [serde_json::to_vec(&(&job.lease, id, columns)).map_err(runtime)?],
            );
            let (mut offer, mut fetch) = grant(&job.lease.run, scope, id)?;
            offer.stream = Some(columns.clone());
            fetch.stream = Some(columns.clone());
            // Do not wait for EOF before dispatching the two compute jobs.
            tokio::spawn(async move {
                let (a, b) = source.pair(&target).await;
                if exchange(&a, &b, source.ip, source.relay.as_ref(), offer, fetch).await.is_err() {
                    a.cancel();
                    b.cancel();
                }
            });
        }
        Ok(())
    }
}

async fn packet(lane: &Lane) -> Result<Payload> {
    let d = lane.receive().await?.ok_or_else(|| runtime("peer disconnected"))?;
    let Payload::Bytes(data) = &*d else { return Err(invalid("unexpected peer frame")) };
    Ok(Payload::Bytes(data.clone()))
}

async fn exchange(
    a: &Lane,
    b: &Lane,
    ip: std::net::IpAddr,
    relay: Option<&relay::Hub>,
    mut offer: PeerGrant,
    mut fetch: PeerGrant,
) -> Result<()> {
    let pair = match relay {
        Some(hub) => {
            let (pair, [left, right]) = hub.reserve()?;
            offer.relay = Some(left);
            fetch.relay = Some(right);
            Some(pair)
        }
        None => None,
    };
    a.send(Payload::Bytes(serde_json::to_vec(&offer).map_err(runtime)?.into())).await?;
    let Payload::Bytes(port) = packet(a).await? else { return Err(invalid("expected peer port")) };
    let Some((port, resume)) = serde_json::from_slice::<Option<(u16, bool)>>(&port).map_err(runtime)? else {
        return Ok(()); // Cache eviction. The original signed range is still valid.
    };
    fetch.address = Some(SocketAddr::new(ip, port).to_string());
    fetch.resume = resume;
    b.send(Payload::Bytes(serde_json::to_vec(&fetch).map_err(runtime)?.into())).await?;
    let route = packet(b).await?;
    let dedicated = matches!(&route, Payload::Bytes(bytes) if bytes.as_ref() == [0]);
    a.send(route).await?;
    if let Some(pair) = pair.filter(|_| dedicated) {
        let control = frames(a, b);
        tokio::pin!(control);
        let closed = tokio::select! {
            result = &mut control => return result,
            pump = pair.forward() => pump,
        };
        // A worker can close its transport immediately after verifying the
        // final frame. Only its independent control acknowledgment proves
        // completion. A truncated tunnel without that proof always fails.
        return match timeout(Duration::from_secs(3), control).await {
            Ok(result) => result,
            Err(_) => closed.and(Err(runtime("unconfirmed relay transfer"))),
        };
    }
    frames(a, b).await
}

async fn frames(a: &Lane, b: &Lane) -> Result<()> {
    loop {
        tokio::select! {
            data=packet(a)=>b.send(data?).await?,
            data=packet(b)=>{
                let data=data?;
                if data.size()==0{break;}
                a.send(data).await?;
            }
        }
    }
    a.send(Payload::Bytes(Default::default())).await?;
    while packet(a).await?.size() != 0 {}
    b.send(Payload::Bytes(Default::default())).await
}

// The query lanes send only a content digest per bucket. Give the
// opposite node a scoped ticket for that exact result.
async fn receipt(stream: &mut mpsc::Receiver<Payload>) -> Result<Hash> {
    let Some(Payload::Bytes(frame)) = stream.recv().await else {
        return Err(runtime("lost SQL shuffle producer"));
    };
    if frame.first() != Some(&0) {
        let (_, status): (String, Result<()>) = serde_json::from_slice(&frame).map_err(runtime)?;
        status?;
    }
    if frame.len() != 65 || !frame[1..].iter().all(u8::is_ascii_hexdigit) {
        return Err(invalid("expected SQL shuffle receipt"));
    }
    String::from_utf8(frame[1..].to_vec()).map_err(runtime)
}

pub(super) async fn shuffle(
    id: String,
    peers: Vec<Peer>,
    streams: &mut [mpsc::Receiver<Payload>],
) -> Result<()> {
    let [a, b] = streams else {
        return Err(invalid("expected two shuffle streams"));
    };
    let (a, b) = tokio::try_join!(receipt(a), receipt(b))?;
    let [left, right] = peers.as_slice() else {
        return Err(invalid("expected two SQL workers"));
    };
    let (x, y) = left.pair(right).await;
    let relay = left.relay.clone();
    let (left, right) = (left.ip, right.ip);
    tokio::spawn(async move {
        let pair = async {
            for (from, to, ip, hash) in [(&x, &y, left, a), (&y, &x, right, b)] {
                let scope = digest("sql-shuffle-ticket-v1", [&id, &hash]);
                let (offer, fetch) = grant(&id, scope, &hash)?;
                exchange(from, to, ip, relay.as_ref(), offer, fetch).await?;
            }
            Ok(())
        };
        let result = timeout(Duration::from_secs(45), pair).await.map_err(runtime).and_then(|r| r);
        if result.is_err() {
            x.cancel();
            y.cancel();
        }
        result
    })
    .await
    .map_err(runtime)?
}
