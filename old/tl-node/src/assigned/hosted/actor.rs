//! The authenticated SDK connection is independent of the owner log channel.
//! If direct TCP is unavailable both peers tunnel TLS over their control lanes.
use super::*;
use std::time::Duration;
use tl_job::{JobUpdate, PeerGrant};
use tl_net::{Endpoint, Socket};
use tl_stream::{ActorSession, LogMessage, LogReply};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    net::{TcpListener, UnixStream},
    sync::oneshot,
    time::timeout,
};

type Request = (LogMessage, oneshot::Sender<LogReply>);

async fn control(
    lane: &Lane<'_>,
    mut requests: mpsc::Receiver<Request>,
    mut relay: DuplexStream,
    route: oneshot::Sender<bool>,
) -> Result<()> {
    let mut buffer = vec![0u8; 65537];
    buffer[0] = b'T';
    let mut route = Some(route);
    let mut open = true;
    let mut active = true;
    let mut pending: Option<oneshot::Sender<LogReply>> = None;
    while open || active {
        tokio::select! {
            request=requests.recv(),if active && pending.is_none()=>{
                let Some((request,reply))=request else{active=false;continue};
                let mut data=vec![b'J'];
                serde_json::to_writer(&mut data,&request).map_err(runtime)?;
                lane.stream.send(Payload::Bytes(data.into())).await?;
                pending=Some(reply);
            }
            packet=lane.receive()=>{
                let packet=packet?;
                match packet.as_ref(){
                    [b'J',reply @ ..]=>{
                        let reply=serde_json::from_slice(reply).map_err(|_|invalid("invalid actor journal reply"))?;
                        pending.take().ok_or_else(||invalid("unsolicited actor reply"))?.send(reply).map_err(|_|runtime("actor stopped"))?;
                    }
                    [b'T',flag @ (0|1)] if route.is_some()=>{
                        route.take().unwrap().send(*flag==1).map_err(|_|runtime("actor route closed"))?;
                    }
                    [b'T',ciphertext @ ..] if route.is_none() && open && !ciphertext.is_empty()=>{
                        relay.write_all(ciphertext).await.map_err(runtime)?;
                    }
                    _=>return Err(invalid("unexpected actor control frame"))
                }
            }
            n=relay.read(&mut buffer[1..]),if open=>{
                let n=n.map_err(runtime)?;
                if n==0{open=false;continue}
                lane.stream.send(Payload::Bytes(bytes::Bytes::copy_from_slice(&buffer[..=n]))).await?;
            }
        }
    }
    Ok(())
}

pub(super) async fn run(
    lane: &Lane<'_>,
    capacity: &Capacity,
    cache: &crate::peers::Cache,
    header: &[u8],
) -> Result<JobEvent> {
    let (job, length, values, offer, ticket, log): (
        JobAssignment,
        u64,
        Map<String, tl_job::SecretGrant>,
        PeerGrant,
        String,
        ActorSession,
    ) = serde_json::from_slice(header).map_err(|_| invalid("invalid actor assignment"))?;
    job.validate()?;
    let JobTask::StartActor { id, .. } = &job.task else { return Err(invalid("expected actor assignment")) };
    if offer.run != job.lease.run || &offer.checksum != id || ticket.len() != 32 {
        return Err(invalid("wrong actor ticket"));
    }
    let (_directory, _, source) = dispatch::unpack(lane, job.git_sha.clone(), length).await?;
    let _reservation = cache.claim(capacity, &job).await?;
    let lease = job.lease.clone();
    let actor = id.clone();
    let resources = job.resources.clone();
    let endpoint = Endpoint::tunnel(offer.ca, offer.cert, offer.key, offer.verifier)?;
    let (ready, rx) = oneshot::channel();
    let (choose, route) = oneshot::channel();
    let (log_tx, log_rx) = mpsc::channel(1);
    let (tunnel, relay) = tokio::io::duplex(128 << 10);
    let (mut client, mut bridge) = UnixStream::pair().map_err(runtime)?;
    let connect = async move {
        ready.send(()).map_err(|_| runtime("actor service dropped"))?;
        let mut proof = [0; 32];
        timeout(Duration::from_secs(30), client.read_exact(&mut proof))
            .await
            .map_err(runtime)?
            .map_err(runtime)?;
        if ticket.as_bytes() != proof {
            return Err(invalid("wrong actor proof"));
        }
        Ok(client)
    };
    let (_keep, stop) = watch::channel(false);
    let task = crate::process::serve_actor(Arc::new(job), source, connect, log.connect(log_tx), stop);
    let service = crate::with_secrets(Arc::new(values), crate::process::limits::enforce(resources, task));
    let bridge = async move {
        rx.await.map_err(|_| runtime("actor did not start"))?;
        let listener = TcpListener::bind("0.0.0.0:0").await.map_err(runtime)?;
        let address = listener.local_addr().map_err(runtime)?.port().to_string();
        let event = JobEvent { lease, sequence: 0, update: JobUpdate::ActorReady { actor, address } };
        send(lane, Ok(event)).await?;
        let socket: Socket = if route.await.map_err(runtime)? {
            drop(tunnel);
            let (socket, _) = listener.accept().await.map_err(runtime)?;
            socket.set_nodelay(true).map_err(runtime)?;
            Box::new(socket)
        } else {
            Box::new(tunnel)
        };
        drop(listener);
        let mut stream = endpoint.accept_tunnel(socket, &offer.other, &offer.scope).await?;
        tokio::io::copy_bidirectional(&mut bridge, &mut stream).await.map_err(runtime)?;
        Ok(())
    };
    let (event, _, _) = tokio::try_join!(service, bridge, control(lane, log_rx, relay, choose))?;
    Ok(event)
}
