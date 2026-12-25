//! An actor session over HTTP. The owner is the worker's client here and
//! `tl_node::process::service` its other end. Between two calls the session
//! waits for the caller's next request, as a paused edit does (`parked`).
use super::{Hosted, Lane, http::Exchange, port::Port};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::path::Path;
use tl_api::{ActorPeer, OpenActor};
use tl_coord::Project;
use tl_core::{Error, Result, invalid, runtime};
use tl_net::{Endpoint, HostSocket, Payload, PeerStream, PeerTicket, Socket};
use tl_run::Caller;
use tl_storage::ObjectStore;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream},
    net::UnixStream,
    sync::{Notify, mpsc, oneshot},
};

/// The largest frame, as in the worker.
const LIMIT: usize = 64 << 20;
/// How long a method waits for the next values of its input.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(300);

/// What the caller asks of an open session.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum Step {
    Call {
        method: String,
        args: Vec<Box<RawValue>>,
        #[serde(default)]
        kwargs: Option<Box<RawValue>>,
        /// The argument whose values follow in `Feed` requests.
        #[serde(default)]
        input: Option<String>,
    },
    Close,
}

#[derive(Serialize)]
enum Event<'a> {
    /// How many calls this lifetime has made, and what can be called.
    Actor {
        position: u64,
        methods: &'a RawValue,
    },
    Feed(&'a str),
    Yield(&'a RawValue),
    Returned(&'a RawValue),
    Raised {
        r#type: String,
        message: String,
    },
}

/// Values for the input of a running call.
pub(crate) enum Fed {
    Values(Vec<Box<RawValue>>),
    End,
}

/// The far end of a hosted actor's TLS records.
pub(crate) enum Client<'a> {
    /// A `tl` session, which may instead reach the node itself.
    Lane(&'a Lane),
    /// This process, always through the node's own connection.
    Relay { stream: DuplexStream, announced: bool, open: bool },
}

impl Client<'_> {
    /// Whether it may speak before the actor is ready.
    pub(crate) fn eager(&self) -> bool {
        matches!(self, Client::Lane(_))
    }

    pub(crate) async fn receive(&mut self) -> Result<Bytes> {
        let (stream, announced, open) = match self {
            Client::Lane(lane) => {
                let packet = lane.receive().await?.ok_or(Error::PlanStale)?;
                let Payload::Bytes(data) = &*packet else { return Err(Error::PlanStale) };
                return Ok(data.clone());
            }
            Client::Relay { stream, announced, open } => (stream, announced, open),
        };
        if !*announced {
            *announced = true;
            return Ok(Bytes::from_static(b"T\0"));
        }
        let mut record = vec![b'T'; 65537];
        while *open {
            match stream.read(&mut record[1..]).await.map_err(runtime)? {
                0 => *open = false,
                read => {
                    record.truncate(read + 1);
                    return Ok(record.into());
                }
            }
        }
        std::future::pending().await
    }

    /// Pass on one record, which starts with its tag.
    pub(crate) async fn send(&mut self, record: &Bytes) -> Result<()> {
        match self {
            Client::Lane(lane) => lane.send(Payload::Bytes(record.clone())).await,
            Client::Relay { stream, .. } => {
                // The worker's own end may follow that of the conversation,
                // which has already said how it went.
                let _ = stream.write_all(&record[1..]).await;
                Ok(())
            }
        }
    }
}

pub(super) async fn open<S: ObjectStore + Clone + 'static>(
    exchange: &Exchange,
    owner: &Project<S>,
    caller: &Caller,
    request: OpenActor,
    hosted: Option<Hosted<'_>>,
) -> Result<()> {
    let (ready, peer) = oneshot::channel::<ActorPeer>();
    let notify = |peer| async move { ready.send(peer).map_err(|_| runtime("actor session closed")) };
    let peer = async { peer.await.map_err(|_| runtime("the actor did not start")) };
    let Some((nodes, authority)) = hosted else {
        let session = async {
            let peer = peer.await?;
            let (folder, name) = Path::new(&peer.address)
                .parent()
                .zip(Path::new(&peer.address).file_name().and_then(|name| name.to_str()))
                .ok_or_else(|| invalid("invalid actor address"))?;
            let socket = UnixStream::connect(HostSocket::named(folder, name)?).await.map_err(runtime)?;
            converse(exchange, socket, &peer.ticket, || owner.crowd().wanted()).await
        };
        return tokio::try_join!(owner.start_actor(caller, request, notify), session).map(drop);
    };
    let (near, far) = tokio::io::duplex(128 << 10);
    let client = Client::Relay { stream: far, announced: false, open: true };
    let session = async {
        let peer = peer.await?;
        let ticket = peer.ticket.clone();
        // Either the project's own share or the node may be full.
        let wanted = || async {
            tokio::select! {
                () = owner.crowd().wanted() => {}
                () = nodes.crowd().wanted() => {}
            }
        };
        converse(exchange, tunnel(peer, near).await?, &ticket, wanted).await
    };
    tokio::try_join!(nodes.actor(owner, caller, authority, request, client, notify), session).map(drop)
}

async fn tunnel(mut peer: ActorPeer, socket: DuplexStream) -> Result<Socket> {
    let route = peer.route.take().ok_or_else(|| invalid("missing hosted actor ticket"))?;
    let ticket = PeerTicket {
        peer: route.other,
        peer_addr: peer.address,
        ca_pin: tl_net::spki_pin(&route.ca.clone().into())?,
        token: route.signature,
        relay_fallback: None,
        expires_at_s: route.expires_at_s,
    };
    let endpoint = Endpoint::tunnel(route.ca, route.cert, route.key, route.verifier)?;
    endpoint.open_tunnel(Box::new(socket), &ticket, &route.scope).await
}

async fn converse<W: Future<Output = ()>>(
    exchange: &Exchange,
    socket: impl AsyncRead + AsyncWrite + Send,
    ticket: &str,
    wanted: impl Fn() -> W,
) -> Result<()> {
    let (mut from, mut to) = tokio::io::split(socket);
    to.write_all(ticket.as_bytes()).await.map_err(runtime)?;
    let mut position = from.read_u64().await.map_err(runtime)?;
    let (b'M', methods) = frame(&mut from).await? else { return Err(invalid("missing actor methods")) };
    let methods: &RawValue = serde_json::from_slice(&methods).map_err(runtime)?;
    let known: tl_core::Map<String, serde::de::IgnoredAny> =
        serde_json::from_str(methods.get()).map_err(runtime)?;
    to.write_all(b"S").await.map_err(runtime)?;
    exchange.event(&Event::Actor { position, methods }).await?;
    loop {
        let (method, args, kwargs, input) = match Port::Http(exchange).step_until(wanted()).await? {
            None | Some(Step::Close) => {
                // A relayed worker learns of the end only from what is sent to
                // it. It may close first, which ends the session just as well.
                let _ = to.shutdown().await;
                return Ok(());
            }
            Some(Step::Call { method, args, kwargs, input }) => (method, args, kwargs, input),
        };
        if !known.contains_key(&method) {
            return Err(Error::NotFound(format!("the actor has no method {method:?}")));
        }
        let kwargs = kwargs.as_deref().map_or("{}", RawValue::get);
        let head = serde_json::to_string(&(position, method, args)).map_err(runtime)?;
        let head = &head[..head.len() - 1];
        let Some(field) = input else {
            send(&mut to, b'C', format!("{head},{kwargs}]").as_bytes()).await?;
            answer(exchange, &mut from, position, None).await?;
            position += 1;
            continue;
        };
        let field = serde_json::to_string(&field).map_err(runtime)?;
        send(&mut to, b'N', format!("{head},{kwargs},{field}]").as_bytes()).await?;
        let (feed, values) = exchange.feed()?;
        exchange.event(&Event::Feed(feed.id())).await?;
        let stop = Notify::new();
        tokio::try_join!(answer(exchange, &mut from, position, Some(&stop)), supply(&mut to, values, &stop))?;
        position += 1;
    }
}

/// Write the input until the caller ends it or the method wants no more.
async fn supply(
    to: &mut (impl AsyncWrite + Unpin),
    mut values: mpsc::Receiver<Fed>,
    stop: &Notify,
) -> Result<()> {
    loop {
        let fed = tokio::select! {
            biased;
            _ = stop.notified() => Fed::End,
            fed = tokio::time::timeout(PATIENCE, values.recv()) => {
                fed.ok().flatten().ok_or_else(|| runtime("the actor's input was not continued"))?
            }
        };
        let Fed::Values(values) = fed else { return send(to, b'Z', b"0").await };
        for value in values {
            send(to, b'I', format!("[{}]", value.get()).as_bytes()).await?;
        }
    }
}

/// Pass on what one call yields, then how it ended.
async fn answer(
    exchange: &Exchange,
    from: &mut (impl AsyncRead + Unpin),
    position: u64,
    stop: Option<&Notify>,
) -> Result<()> {
    let wrong = |_| invalid("invalid actor reply");
    let own = |sequence| if sequence == position { Ok(()) } else { Err(invalid("out-of-order actor reply")) };
    loop {
        let (tag, body) = frame(from).await?;
        match tag {
            b'Y' | b'V' => {
                let (sequence, value): (u64, &RawValue) = serde_json::from_slice(&body).map_err(wrong)?;
                own(sequence)?;
                if tag == b'V' {
                    return exchange.event(&Event::Returned(value)).await;
                }
                exchange.event(&Event::Yield(value)).await?;
            }
            b'E' => {
                let (sequence, r#type, message) = serde_json::from_slice(&body).map_err(wrong)?;
                own(sequence)?;
                return exchange.event(&Event::Raised { r#type, message }).await;
            }
            b'Q' => stop.ok_or_else(|| invalid("unexpected actor reply"))?.notify_one(),
            _ => return Err(invalid("unexpected actor reply")),
        }
    }
}

async fn send(to: &mut (impl AsyncWrite + Unpin), tag: u8, body: &[u8]) -> Result<()> {
    if body.len() > LIMIT {
        return Err(invalid("actor arguments exceed 64 MiB"));
    }
    to.write_u8(tag).await.map_err(runtime)?;
    to.write_u32(body.len() as u32).await.map_err(runtime)?;
    to.write_all(body).await.map_err(runtime)?;
    to.flush().await.map_err(runtime)
}

async fn frame(from: &mut (impl AsyncRead + Unpin)) -> Result<(u8, Vec<u8>)> {
    let ended = |_| runtime("the actor stopped");
    let tag = from.read_u8().await.map_err(ended)?;
    let len = from.read_u32().await.map_err(ended)? as usize;
    if !(1..=LIMIT).contains(&len) {
        return Err(invalid("invalid actor reply size"));
    }
    let mut body = vec![0; len];
    from.read_exact(&mut body).await.map_err(ended)?;
    Ok((tag, body))
}
