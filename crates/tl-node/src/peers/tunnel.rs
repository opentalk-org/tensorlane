//! Peer records travel over a direct socket, the dedicated relay or, as a
//! last resort, tunnelled through the server on the node's peer lane.
use super::{DEADLINE, Lane, packet};
use bytes::Bytes;
use tl_core::{Result, invalid, runtime};
use tl_net::{Carrier, Payload, PeerStream, Socket};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    net::TcpStream,
    time::timeout,
};

/// A tunnel packet: one frame of the peer lane's window.
const TUNNEL_PACKET: usize = (tl_net::TUNNEL_WINDOW.bytes / tl_net::TUNNEL_WINDOW.frames as u64) as usize;

// The tunnel carries end-to-end TLS records only. A zero-length control
// frame is the owner's confirmation that the receiving worker finished.
pub(super) async fn relay(lane: &Lane, mut io: Option<DuplexStream>) -> Result<()> {
    let Some(ref mut stream) = io else {
        return if packet(lane).await?.is_empty() { Ok(()) } else { Err(invalid("unexpected relay")) };
    };
    let mut buffer = vec![0; TUNNEL_PACKET];
    loop {
        tokio::select! {
            data=packet(lane)=>{
                let data=data?;
                if data.is_empty(){return Ok(());}
                stream.write_all(&data).await.map_err(runtime)?;
            }
            n=stream.read(&mut buffer)=>{
                let mut n=n.map_err(runtime)?;
                if n==0{return Err(runtime("relay closed early"));}
                // Each packet takes one frame of the lane's credit: send
                // everything already readable together. End of stream
                // surfaces on the next read.
                while n < buffer.len() {
                    match futures::FutureExt::now_or_never(stream.read(&mut buffer[n..])) {
                        Some(Ok(0)) | None => break,
                        Some(Ok(more)) => n += more,
                        Some(Err(error)) => return Err(runtime(error)),
                    }
                }
                lane.send(Payload::Bytes(Bytes::copy_from_slice(&buffer[..n]))).await?;
            }
        }
    }
}

pub(super) async fn route(
    socket: Option<TcpStream>,
    relay: Option<tl_job::RelayGrant>,
) -> Result<(Socket, Carrier, Option<DuplexStream>)> {
    if let Some(socket) = socket {
        socket.set_nodelay(true).map_err(runtime)?;
        Ok((Box::new(socket), Carrier::Tls, None))
    } else if let Some(grant) = relay {
        let address = grant.address.parse::<std::net::SocketAddr>().map_err(runtime)?;
        timeout(DEADLINE, async {
            let mut socket =
                tl_net::dial(address.ip().to_string(), address.port(), Some(&grant.cert), None).await?;
            socket.write_all(&grant.token).await.map_err(runtime)?;
            socket.flush().await.map_err(runtime)?;
            Ok((socket, Carrier::Relay, None))
        })
        .await
        .map_err(runtime)?
    } else {
        let (a, b) = tokio::io::duplex(TUNNEL_PACKET);
        Ok((Box::new(a), Carrier::Relay, Some(b)))
    }
}

#[cfg(test)]
#[tokio::test]
async fn tunnelled_records_fill_the_peer_lane_window() -> Result<()> {
    // Regression: 64 KiB tunnel packets under a four-frame window moved a
    // 256 MiB relay transfer at about 1 MB/s over a 200 ms path.
    let (near, far) = tokio::io::duplex(8 << 20);
    let window = [tl_net::TUNNEL_WINDOW];
    let near = tl_net::session(Box::new(near), &window)?.remove(0);
    let far = tl_net::session(Box::new(far), &window)?.remove(0);
    let (mut tls, tunnel) = tokio::io::duplex(TUNNEL_PACKET);
    let data: Vec<u8> = (0..3 << 20).map(|i: u32| (i % 251) as u8).collect();
    let writer = async {
        tls.write_all(&data).await.map_err(runtime)?;
        tls.flush().await.map_err(runtime)
    };
    let reader = async {
        let (mut received, mut packets) = (Vec::new(), 0);
        while received.len() < data.len() {
            received.extend_from_slice(&packet(&far).await?);
            packets += 1;
        }
        far.send(Payload::Bytes(Bytes::new())).await?;
        Ok::<_, tl_core::Error>((received, packets))
    };
    let (_, (received, packets), ()) = tokio::try_join!(writer, reader, relay(&near, Some(tunnel)))?;
    assert!(received == data, "tunnel reordered or corrupted bytes");
    assert!(packets <= 12, "{packets} packets for 3 MiB: the tunnel must coalesce readable bytes");
    Ok(())
}
