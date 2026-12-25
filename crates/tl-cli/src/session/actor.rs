//! Keep authorization alive only while the SDK owns this pipe. For a hosted
//! handle, terminate the pinned tunnel in the CLI and expose one private socket.
use super::{Item, Lane, Session, control, receive};
use std::io::{Read, Write};
use std::time::Duration;
use tl_api::{ActorPeer, OpenActor, Operation, Reply};
use tl_core::{Result, invalid, runtime};
use tl_net::{Endpoint, Payload, PeerStream, PeerTicket, Socket};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    net::{TcpStream, UnixListener},
    time::timeout,
};

fn announce(peer: &ActorPeer) -> Result<()> {
    if peer.route.is_some() {
        return Err(invalid("unexpected actor route"));
    }
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, &peer).map_err(runtime)?;
    writeln!(&mut out).map_err(runtime)?;
    out.flush().map_err(runtime)
}

async fn forward(lane: &Lane, mut relay: DuplexStream) -> Result<()> {
    let mut buffer = vec![0; 65537];
    buffer[0] = b'T';
    let mut open = true;
    loop {
        tokio::select! {
            frame=receive(lane)=>{
                let frame=frame?;
                if let Payload::Bytes(data)=&*frame && let Some(record)=data.strip_prefix(b"T"){
                    if record.is_empty() || record.len()>65536{return Err(invalid("invalid actor relay record"))}
                    relay.write_all(record).await.map_err(runtime)?;
                }else{
                    return match control(&frame)? {
                        Reply::Done=>Ok(()),
                        Reply::Failed(error)=>Err(error),
                        _=>Err(invalid("unexpected actor control event")),
                    }
                }
            }
            n=relay.read(&mut buffer[1..]),if open=>{
                let n=n.map_err(runtime)?;
                if n==0{open=false;continue}
                lane.send(Payload::Bytes(buffer[..=n].to_vec().into())).await?;
            }
        }
    }
}

async fn tunnel(lane: &Lane, mut peer: ActorPeer) -> Result<()> {
    let route = peer.route.take().ok_or_else(|| invalid("missing hosted actor ticket"))?;
    let address = peer.address.parse::<std::net::SocketAddr>().map_err(|_| invalid("invalid actor route"))?;
    let ticket = PeerTicket {
        peer: route.other,
        peer_addr: address.to_string(),
        ca_pin: tl_net::spki_pin(&route.ca.clone().into())?,
        token: route.signature,
        relay_fallback: None,
        expires_at_s: route.expires_at_s,
    };
    let scope = route.scope;
    let endpoint = Endpoint::tunnel(route.ca, route.cert, route.key, route.verifier)?;
    let private = tempfile::tempdir().map_err(runtime)?;
    let listener = UnixListener::bind(tl_net::HostSocket::new(private.path())?).map_err(runtime)?;
    peer.address =
        private.path().join("host.sock").to_str().ok_or_else(|| invalid("non-UTF8 actor socket"))?.to_owned();
    let direct = if std::env::var_os("TL_PEER_RELAY").is_some() || address.port() == 0 {
        None
    } else {
        timeout(Duration::from_secs(3), TcpStream::connect(address)).await.ok().and_then(|r| r.ok())
    };
    lane.send(Payload::Bytes(vec![b'T', u8::from(direct.is_some())].into())).await?;
    let (tunnel, relay) = tokio::io::duplex(128 << 10);
    let agent = async move {
        let socket: Socket = if let Some(socket) = direct {
            drop(tunnel);
            socket.set_nodelay(true).map_err(runtime)?;
            Box::new(socket)
        } else {
            Box::new(tunnel)
        };
        let mut stream = endpoint.open_tunnel(socket, &ticket, &scope).await?;
        announce(&peer)?;
        let (mut client, _) =
            timeout(Duration::from_secs(10), listener.accept()).await.map_err(runtime)?.map_err(runtime)?;
        if client.peer_cred().map_err(runtime)?.uid() != rustix::process::geteuid().as_raw() {
            return Err(invalid("actor peer uid mismatch"));
        }
        tokio::io::copy_bidirectional(&mut client, &mut stream).await.map_err(runtime)?;
        Ok(())
    };
    tokio::try_join!(agent, forward(lane, relay))?;
    Ok(())
}

impl Session {
    pub(crate) async fn actor(self, request: OpenActor) -> Result<()> {
        let mut response = self.request(Operation::OpenActor(Box::new(request.with(Into::into)))).await?;
        let (closed, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .spawn(move || {
                let _ = std::io::stdin().read(&mut [0u8]);
                let _ = closed.send(());
            })
            .map_err(runtime)?;
        tokio::select! {
            _=rx=>Ok(()),
            result=async {
                let Some(Item::Control(Reply::Actor(peer))) = response.next().await? else {
                    return Err(invalid("missing actor readiness"));
                };
                if self.hosted {
                    let lane=response.lane.take().ok_or_else(||runtime("actor lane closed"))?;
                    tunnel(&lane,peer).await
                }else{
                    announce(&peer)?;
                    response.end("unexpected actor control event").await
                }
            }=>result,
        }
    }
}
