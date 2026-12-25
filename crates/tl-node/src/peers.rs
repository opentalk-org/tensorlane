//! Ephemeral encoded columns can satisfy a second worker's scoped read.
//! Signed storage grants remain authoritative and verify the checksum.
use bytes::Bytes;
use std::{collections::BTreeMap, sync::Mutex, time::Duration};
use tl_core::{Hash, Map, Result, invalid, runtime};
use tl_job::PeerGrant;
use tl_net::{Carrier, Channel, Credit, Endpoint, Payload, PeerStream, PeerTicket};
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    time::timeout,
};
type Lane = Channel<Payload>;
const WINDOW: Credit = Credit { frames: 1, bytes: 64 << 20 };
const DEADLINE: Duration = Duration::from_secs(3);

mod leases;
mod projection;
mod tunnel;
use tunnel::{relay, route};
type Incoming = (String, tokio::sync::oneshot::Sender<(Hash, Bytes)>);

#[derive(Default)]
pub(crate) struct Cache {
    columns: Mutex<Columns>,
    incoming: Mutex<Option<Incoming>>,
    pub(crate) pipes: tl_stream::FeedPipes,
    reservations: leases::Reservations,
    listener: Option<TcpListener>,
}

const MAX_CACHE_BYTES: usize = 128 << 20;
const MAX_CACHE_ENTRIES: usize = 4096;
type ColumnKey = (String, Hash, bool);

#[derive(Default)]
struct Columns {
    generation: u64,
    artifacts: tl_core::Set<tl_run::ArtifactId>,
    data: Map<ColumnKey, (u64, Bytes)>,
    order: BTreeMap<u64, ColumnKey>,
    clock: u64,
    size: usize,
}

impl Columns {
    fn touch(&mut self, key: &ColumnKey) -> Option<Bytes> {
        let (tick, value) = self.data.get_mut(key)?;
        self.order.remove(tick);
        self.clock = self.clock.wrapping_add(1);
        *tick = self.clock;
        self.order.insert(*tick, key.clone());
        Some(value.clone())
    }
    fn insert(&mut self, key: ColumnKey, value: Bytes) {
        let len = value.len();
        if len > MAX_CACHE_BYTES {
            return;
        }
        if let Some((old, prev)) = self.data.remove(&key) {
            self.order.remove(&old);
            self.size -= prev.len();
        }
        while self.size + len > MAX_CACHE_BYTES || self.data.len() >= MAX_CACHE_ENTRIES {
            let Some((_, oldest)) = self.order.pop_first() else { break };
            self.size -= self.data.remove(&oldest).map_or(0, |(_, v)| v.len());
        }
        self.clock = self.clock.wrapping_add(1);
        self.size += len;
        self.order.insert(self.clock, key.clone());
        self.data.insert(key, (self.clock, value));
    }
}

impl Cache {
    pub async fn bind() -> Result<Self> {
        let mut cache = Self::default();
        if std::env::var_os("TL_PEER_RELAY").is_none() {
            cache.listener = match std::env::var("TL_PEER_ADDR") {
                Ok(address) => {
                    let ip =
                        address.parse::<std::net::IpAddr>().map_err(|_| invalid("invalid TL_PEER_ADDR"))?;
                    Some(TcpListener::bind((ip, 0)).await.map_err(runtime)?)
                }
                Err(std::env::VarError::NotPresent) => TcpListener::bind("0.0.0.0:0").await.ok(),
                Err(_) => return Err(invalid("invalid TL_PEER_ADDR")),
            };
        }
        Ok(cache)
    }
    pub fn peer_addr(&self) -> Result<String> {
        match &self.listener {
            Some(socket) => socket.local_addr().map(|addr| addr.to_string()).map_err(runtime),
            None => Ok(String::new()),
        }
    }

    pub fn bytes(&self) -> u64 {
        self.columns.lock().unwrap().size as u64
    }

    // At most one SQL query occupies this worker's query lane. A late
    // transfer from a cancelled query cannot satisfy its successor.
    pub fn shuffle(
        &self,
        id: &str,
        hash: Hash,
        data: Bytes,
    ) -> tokio::sync::oneshot::Receiver<(Hash, Bytes)> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.incoming.lock().unwrap() = Some((id.into(), tx));
        self.retain(id, vec![(hash, data)], false);
        rx
    }
    fn receive(&self, run: &str, hash: Hash, data: Bytes) {
        if let Some((_, tx)) = self.incoming.lock().unwrap().take_if(|(id, _)| id == run) {
            let _ = tx.send((hash, data));
        } else {
            self.retain(run, vec![(hash, data)], true);
        }
    }
    pub fn retain(&self, run: &str, items: Vec<(Hash, Bytes)>, incoming: bool) {
        let mut cache = self.columns.lock().unwrap();
        for (hash, value) in items {
            cache.insert((run.into(), hash, incoming), value);
        }
    }

    pub fn lookup(&self, run: &str, hash: &Hash, incoming: bool) -> Option<Bytes> {
        self.columns.lock().unwrap().touch(&(run.into(), hash.clone(), incoming))
    }
}

async fn packet(lane: &Lane) -> Result<Bytes> {
    let d = lane.receive().await?.ok_or_else(|| runtime("peer control disconnected"))?;
    let Payload::Bytes(data) = &*d else { return Err(invalid("unexpected peer frame")) };
    Ok(data.clone())
}

async fn exchange(
    cache: &Cache,
    lane: &Lane,
    grant: PeerGrant,
    warm: &mut Option<projection::Direct>,
) -> Result<()> {
    let bad = || invalid("invalid peer credential");
    let reusable = !grant.ranges.is_empty();
    let prior = warm.take().filter(|s| reusable && grant.other == s.peer && grant.run == s.run);
    let ranges = if grant.ranges.is_empty() {
        vec![(grant.checksum.clone(), false)]
    } else {
        if grant.ranges.len() > 256 || grant.stream.is_some() {
            return Err(bad());
        }
        grant.ranges
    };
    let ca = grant.ca.into();
    let ca_pin = tl_net::spki_pin(&ca)?;
    // The owner creates a new CA for each pair. The abstract name is
    // rendezvous only; TLS authenticates the principals and kernel PIDs.
    let local = format!("\0tl-{}", ca_pin);
    let force_relay = std::env::var_os("TL_PEER_RELAY").is_some();
    let endpoint = Endpoint::new(
        ca,
        vec![grant.cert.into()],
        grant.key.try_into().map_err(|_| bad())?,
        grant.verifier,
        "localhost".try_into().map_err(|_| bad())?,
        WINDOW,
        DEADLINE,
    )?;
    if let Some(address) = grant.address {
        let address: std::net::SocketAddr = address.parse().map_err(|_| bad())?;
        let ticket = PeerTicket {
            peer: grant.other,
            peer_addr: address.to_string(),
            ca_pin,
            token: grant.signature,
            relay_fallback: None,
            expires_at_s: grant.expires_at_s,
        };
        if grant.resume
            && !force_relay
            && let Some(previous) = prior
        {
            lane.send(Payload::Bytes(Bytes::from_static(&[3]))).await?;
            previous.endpoint.request_next(&previous.stream, &ticket, &grant.scope).await?;
            projection::receive(cache, &previous.stream, &grant.run, &ranges, grant.retained).await?;
            *warm = Some(previous);
        } else if grant.stream.is_none()
            && ranges.iter().all(|(_, files)| !*files)
            && !force_relay
            && address.port() != 0
            && let Ok(socket) = UnixStream::connect(&local).await
            && socket.peer_cred().is_ok_and(|c| c.uid() == rustix::process::geteuid().as_raw())
        {
            lane.send(Payload::Bytes(Bytes::from_static(&[2]))).await?;
            let file = endpoint.receive_shared(socket, &ticket, &grant.scope).await?;
            let chunks = projection::split(
                Bytes::from_owner(memmap2::Mmap::map_if_safe(file.file()).map_err(runtime)?),
                ranges.len(),
            )?;
            for ((hash, _), chunk) in ranges.iter().zip(chunks) {
                cache.import(&grant.run, hash.clone(), chunk, grant.retained).await?;
            }
        } else {
            let socket = if address.port() == 0 || force_relay {
                None
            } else {
                timeout(DEADLINE, TcpStream::connect(address)).await.ok().and_then(|r| r.ok())
            };
            lane.send(Payload::Bytes(Bytes::from(vec![u8::from(socket.is_some())]))).await?;
            let (socket, carrier, tunnel) = route(socket, grant.relay).await?;
            let fetch = async {
                let mut channels =
                    endpoint.connect_stream(socket, carrier, &ticket, &grant.scope, &[WINDOW]).await?;
                let channel = channels.remove(0);
                if let Some(columns) = grant.stream.clone() {
                    cache
                        .pipes
                        .import(&grant.run, grant.checksum.clone(), columns, || packet(&channel))
                        .await?;
                    return Ok(());
                }
                projection::receive(cache, &channel, &grant.run, &ranges, grant.retained).await?;
                if reusable && carrier == Carrier::Tls {
                    *warm = Some(projection::Direct {
                        endpoint,
                        stream: channel,
                        run: grant.run.clone(),
                        peer: ticket.peer.clone(),
                    });
                }
                Ok::<_, tl_core::Error>(())
            };
            tokio::select! {
                data=fetch=>data?,
                done=relay(lane,tunnel)=>{done?;return Err(invalid("incomplete peer read"))},
            }
        };
        lane.send(Payload::Bytes(Bytes::new())).await?;
        while !packet(lane).await?.is_empty() {}
    } else {
        let mut data = Vec::new();
        if grant.stream.is_none() {
            for (hash, _) in &ranges {
                let column = if grant.retained {
                    cache.pipes.column(&grant.run, hash)?
                } else {
                    cache.lookup(&grant.run, hash, false).map(tl_pack::RetainedColumn::Memory)
                };
                let Some(column) = column else {
                    return lane.send(Payload::Bytes(Bytes::from_static(b"null"))).await;
                };
                data.push(column);
            }
        }
        let listener = cache.listener.as_ref();
        let port = listener
            .as_ref()
            .map(|l| l.local_addr().map(|a| a.port()))
            .transpose()
            .map_err(runtime)?
            .unwrap_or(0);
        let size = data.iter().map(|b| b.size() + 8).sum::<usize>();
        let shared = (port != 0
            && data.iter().all(|c| matches!(c, tl_pack::RetainedColumn::Memory(_)))
            && (4096..=64 << 20).contains(&size)
            && ranges.iter().all(|(_, files)| !*files))
        .then(|| UnixListener::bind(local).ok())
        .flatten();
        lane.send(Payload::Bytes(serde_json::to_vec(&(port, prior.is_some())).map_err(runtime)?.into()))
            .await?;
        let socket = match &*packet(lane).await? {
            [0] => None,
            [1] => Some(
                timeout(DEADLINE, listener.ok_or_else(bad)?.accept())
                    .await
                    .map_err(runtime)?
                    .map_err(runtime)?
                    .0,
            ),
            [3] => {
                let previous = prior.ok_or_else(bad)?;
                previous
                    .endpoint
                    .admit_next(&previous.stream, &grant.other, &grant.scope, grant.expires_at_s)
                    .await?;
                projection::send(cache, &previous.stream, &grant.run, &ranges, data).await?;
                relay(lane, None).await?;
                *warm = Some(previous);
                return lane.send(Payload::Bytes(Bytes::new())).await;
            }
            [2] => {
                let socket = shared.ok_or_else(bad)?.accept().await.map_err(runtime)?.0;
                let file = projection::seal(data)?;
                endpoint.send_shared(socket, &grant.other, &grant.scope, &file).await?;
                relay(lane, None).await?;
                return lane.send(Payload::Bytes(Bytes::new())).await;
            }
            _ => return Err(bad()),
        };
        let (socket, carrier, tunnel) = route(socket, grant.relay).await?;
        let offer = async {
            let mut channels =
                endpoint.accept_stream(socket, &grant.other, &grant.scope, &[WINDOW], carrier).await?;
            let stream = channels.remove(0);
            if let Some(columns) = grant.stream {
                if cache
                    .pipes
                    .export(&grant.run, grant.checksum, columns, |bytes| stream.send(Payload::Bytes(bytes)))
                    .await
                    .is_err()
                {
                    stream.send(Payload::Bytes(Bytes::from_static(&[1]))).await?;
                }
            } else {
                projection::send(cache, &stream, &grant.run, &ranges, data).await?;
                if reusable && carrier == Carrier::Tls {
                    *warm = Some(projection::Direct {
                        endpoint,
                        stream,
                        run: grant.run.clone(),
                        peer: grant.other.clone(),
                    });
                }
            }
            std::future::pending::<Result<()>>().await
        };
        tokio::select! {
            result=offer=>result?,
            result=relay(lane,tunnel)=>result?,
        };
        lane.send(Payload::Bytes(Bytes::new())).await?;
    }
    Ok(())
}

pub(crate) async fn serve(cache: &Cache, lane: &Lane) -> Result<()> {
    let mut warm = None;
    loop {
        let data = tokio::select! {
            data=packet(lane)=>data?,
            _=tokio::time::sleep(Duration::from_secs(30)), if warm.is_some()=>{warm=None;continue}
        };
        let grant: PeerGrant = serde_json::from_slice(&data).map_err(|_| invalid("invalid peer grant"))?;
        if grant.stream.is_some() {
            exchange(cache, lane, grant, &mut warm).await?;
        } else {
            timeout(Duration::from_secs(30), exchange(cache, lane, grant, &mut warm))
                .await
                .map_err(runtime)??;
        }
    }
}
