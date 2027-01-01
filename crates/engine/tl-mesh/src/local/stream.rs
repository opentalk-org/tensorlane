//! Packets and their bytes one after the other on a stream socket. macOS has no Unix sockets that keep packets
//! apart and no memory that can be sealed.
use std::io::{self, ErrorKind};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream as StdStream;
use std::sync::Arc;

use bytes::Bytes;
use rustix::net::sockopt;
use tl_core::{Error, Result, runtime};
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use super::SealedMemfd;
use crate::payload::MAX_PAYLOAD;

/// Two lengths in front of each packet: its own, and that of the bytes that follow it.
const HEAD: usize = 12;
/// Stands for no bytes, which differs from zero of them.
const NONE: u64 = u64::MAX;
/// Packets that wait for the socket. The windows of their channels bound their bytes.
const WAITING: usize = 16;
/// What the kernel holds in each direction. macOS would give 8 KiB, and wake both ends for each of these.
const BUFFER: usize = 1 << 20;

pub struct Carrier {
    socket: Arc<UnixStream>,
    outbox: mpsc::Sender<Outgoing>,
    broken: watch::Receiver<Option<Error>>,
    writer: JoinHandle<()>,
}

struct Outgoing {
    /// With its lengths in front.
    packet: Vec<u8>,
    body: Bytes,
    written: oneshot::Sender<io::Result<()>>,
}

fn closed() -> Error {
    runtime("the other process closed the local transport")
}

impl Carrier {
    pub fn pair() -> Result<(OwnedFd, OwnedFd)> {
        let (near, far) = StdStream::pair().map_err(runtime)?;
        for socket in [&near, &far] {
            sockopt::set_socket_send_buffer_size(socket, BUFFER).map_err(runtime)?;
            sockopt::set_socket_recv_buffer_size(socket, BUFFER).map_err(runtime)?;
            // A write to a closed socket is an error and no signal.
            #[cfg(target_vendor = "apple")]
            sockopt::set_socket_nosigpipe(socket, true).map_err(runtime)?;
        }
        Ok((near.into(), far.into()))
    }

    /// Fails if the other end belongs to another user.
    pub fn new(socket: OwnedFd) -> Result<Self> {
        let socket = StdStream::from(socket);
        socket.set_nonblocking(true).map_err(runtime)?;
        let socket = Arc::new(UnixStream::from_std(socket).map_err(runtime)?);
        if socket.peer_cred().map_err(runtime)?.uid() != rustix::process::geteuid().as_raw() {
            return Err(Error::PermissionDenied("the other process belongs to another user".into()));
        }
        let (outbox, waiting) = mpsc::channel(WAITING);
        let (report, broken) = watch::channel(None);
        let writer = tokio::spawn({
            let socket = socket.clone();
            async move {
                let error = write_all(&socket, waiting).await;
                report.send_replace(Some(error));
            }
        });
        Ok(Self { socket, outbox, broken, writer })
    }

    /// Wait until nothing can be sent any more, and return why. What the other process sent may still arrive.
    pub async fn broken(&self) -> Error {
        let mut broken = self.broken.clone();
        let error = broken.wait_for(Option::is_some).await.ok().and_then(|error| error.clone());
        error.unwrap_or_else(closed)
    }

    /// Calls `taken` once the packet is sure to be sent, even if the caller stops waiting. A task of its own
    /// writes, or a caller that stops in the middle of a packet would leave half of it on the stream.
    pub async fn send(
        &self,
        packet: Vec<u8>,
        memfd: Option<&SealedMemfd>,
        taken: impl FnOnce() + Send,
    ) -> Result<()> {
        let body = memfd.map(SealedMemfd::map).transpose()?;
        let size = u32::try_from(packet.len()).map_err(runtime)?;
        let length = body.as_ref().map_or(NONE, |body| body.len() as u64);
        let packet = [&size.to_le_bytes()[..], &length.to_le_bytes(), &packet].concat();
        let place = self.outbox.reserve().await.map_err(|_| closed())?;
        let (written, done) = oneshot::channel();
        place.send(Outgoing { packet, body: body.unwrap_or_default(), written });
        taken();
        done.await.map_err(|_| closed())?.map_err(runtime)
    }

    /// Put the next packet into `buffer`. `admit` checks it and the length of the bytes that follow, before any
    /// memory is spent on them. Fails at the end of the stream.
    pub async fn recv<T>(
        &self,
        buffer: &mut [u8],
        admit: impl FnOnce(&[u8], Option<u64>) -> Result<T>,
    ) -> Result<(T, Option<SealedMemfd>)> {
        let mut head = [0; HEAD];
        self.fill(&mut head).await?;
        let (size, length) = head.split_at(4);
        let size = u32::from_le_bytes(size.try_into().map_err(runtime)?) as usize;
        let length = u64::from_le_bytes(length.try_into().map_err(runtime)?);
        let length = (length != NONE).then_some(length);
        let packet = buffer.get_mut(..size).filter(|_| length.is_none_or(|length| length <= MAX_PAYLOAD));
        let packet = packet.ok_or_else(|| runtime("local transport packet is too large"))?;
        self.fill(packet).await?;
        let admitted = admit(packet, length)?;
        let Some(length) = length else { return Ok((admitted, None)) };
        // The system provides these pages only as they fill.
        let mut body = vec![0; usize::try_from(length).map_err(runtime)?];
        self.fill(&mut body).await?;
        Ok((admitted, Some(seal(body)?)))
    }

    async fn fill(&self, room: &mut [u8]) -> Result<()> {
        let mut at = 0;
        while at < room.len() {
            self.socket.readable().await.map_err(runtime)?;
            match self.socket.try_read(&mut room[at..]) {
                Ok(0) => return Err(closed()),
                Ok(read) => at += read,
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
                Err(e) => return Err(runtime(e)),
            }
        }
        Ok(())
    }
}

impl Drop for Carrier {
    fn drop(&mut self) {
        self.writer.abort();
    }
}

#[cfg(not(target_os = "linux"))]
fn seal(body: Vec<u8>) -> Result<SealedMemfd> {
    Ok(Bytes::from(body).into())
}

/// For the tests on Linux.
#[cfg(target_os = "linux")]
fn seal(body: Vec<u8>) -> Result<SealedMemfd> {
    SealedMemfd::new(&body)
}

/// Ends with the first failure, after which the other end could not tell where a packet starts.
async fn write_all(socket: &UnixStream, mut waiting: mpsc::Receiver<Outgoing>) -> Error {
    while let Some(Outgoing { packet, body, written }) = waiting.recv().await {
        let result = async {
            write(socket, &packet).await?;
            write(socket, &body).await
        };
        let result = result.await;
        let failure = result.as_ref().err().map(runtime);
        // The caller may have stopped waiting.
        let _ = written.send(result);
        if let Some(failure) = failure {
            return failure;
        }
    }
    closed()
}

async fn write(socket: &UnixStream, mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        socket.writable().await?;
        match socket.try_write(data) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(written) => data = &data[written..],
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::pin::pin;
    use std::time::Duration;

    use super::*;

    const LARGE: usize = 8 << 20;

    fn pair() -> (Carrier, Carrier) {
        let (a, b) = Carrier::pair().unwrap();
        (Carrier::new(a).unwrap(), Carrier::new(b).unwrap())
    }

    async fn next(carrier: &Carrier) -> Result<(Vec<u8>, Option<Bytes>)> {
        let mut buffer = vec![0; 100];
        let received = tokio::time::timeout(
            Duration::from_secs(20),
            carrier.recv(&mut buffer, |packet, _| Ok(packet.to_vec())),
        );
        let (packet, body) = received.await.expect("nothing arrived")?;
        Ok((packet, body.map(|body| body.map().unwrap())))
    }

    #[tokio::test]
    async fn packets_stay_apart_and_keep_their_bytes() {
        let (a, b) = pair();
        let data: Vec<u8> = (0..LARGE).map(|i| (i / 7) as u8).collect();
        let (large, empty) = (SealedMemfd::new(&data).unwrap(), SealedMemfd::new(b"").unwrap());
        let send = async {
            a.send(b"one".to_vec(), Some(&large), || ()).await.unwrap();
            a.send(b"two".to_vec(), None, || ()).await.unwrap();
            a.send(b"three".to_vec(), Some(&empty), || ()).await.unwrap();
        };
        let receive = async {
            assert!(next(&b).await.unwrap() == (b"one".to_vec(), Some(data.clone().into())));
            assert_eq!(next(&b).await.unwrap(), (b"two".to_vec(), None));
            assert_eq!(next(&b).await.unwrap(), (b"three".to_vec(), Some(Bytes::new())));
        };
        tokio::join!(send, receive);
        drop(a);
        assert!(next(&b).await.is_err(), "the end of the stream");
    }

    #[tokio::test]
    async fn a_sender_that_gives_up_within_a_packet_leaves_the_stream_whole() {
        let (a, b) = pair();
        let (large, mut taken) = (SealedMemfd::new(&vec![1; LARGE]).unwrap(), false);
        {
            let mut send = pin!(a.send(b"one".to_vec(), Some(&large), || taken = true));
            assert!(tokio::time::timeout(Duration::from_millis(20), &mut send).await.is_err());
        }
        assert!(taken, "its credit is spent, as the packet still arrives");
        let (sent, received) = tokio::join!(a.send(b"two".to_vec(), None, || ()), async {
            (next(&b).await.unwrap(), next(&b).await.unwrap())
        });
        sent.unwrap();
        assert_eq!((received.0.1.unwrap().len(), received.1), (LARGE, (b"two".to_vec(), None)));
    }

    #[tokio::test]
    async fn false_lengths_and_cut_packets_are_errors() {
        let head = |size: u32, length: u64| [&size.to_le_bytes()[..], &length.to_le_bytes()].concat();
        let sound = [head(1, 2), b"pxy".to_vec()].concat();
        for (data, accepted) in [
            (sound.clone(), true),
            (sound[..sound.len() - 1].to_vec(), false),
            (head(101, NONE), false),
            ([head(1, MAX_PAYLOAD + 1), b"p".to_vec()].concat(), false),
            (vec![0; HEAD - 1], false),
        ] {
            let (near, far) = Carrier::pair().unwrap();
            let carrier = Carrier::new(far).unwrap();
            StdStream::from(near).write_all(&data).unwrap();
            assert_eq!(next(&carrier).await.is_ok(), accepted, "{data:?}");
        }
    }

    #[tokio::test]
    async fn a_refused_packet_never_waits_for_its_bytes() {
        let (near, far) = Carrier::pair().unwrap();
        let (carrier, mut buffer) = (Carrier::new(far).unwrap(), [0; 100]);
        // Its bytes never follow.
        let head = [&1_u32.to_le_bytes()[..], &MAX_PAYLOAD.to_le_bytes(), b"p"].concat();
        StdStream::from(near.try_clone().unwrap()).write_all(&head).unwrap();
        let refuse = |packet: &[u8], length| {
            assert_eq!((packet, length), (&b"p"[..], Some(MAX_PAYLOAD)));
            Err::<(), _>(runtime("refused"))
        };
        let received = tokio::time::timeout(Duration::from_secs(20), carrier.recv(&mut buffer, refuse));
        assert!(received.await.unwrap().unwrap_err().to_string().contains("refused"));
    }

    #[tokio::test]
    async fn a_failed_writer_is_reported_even_if_its_caller_left() {
        let (a, b) = pair();
        assert!(tokio::time::timeout(Duration::from_millis(20), a.broken()).await.is_err(), "nothing failed");
        // On Linux SHUT_RD fails peer writes immediately; on Darwin closing `b` delivers EPIPE.
        #[cfg(target_os = "linux")]
        rustix::net::shutdown(&*b.socket, rustix::net::Shutdown::Read).unwrap();
        #[cfg(not(target_os = "linux"))]
        drop(b);
        let _left = tokio::time::timeout(Duration::ZERO, a.send(b"p".to_vec(), None, || ())).await;
        tokio::time::timeout(Duration::from_secs(20), a.broken()).await.expect("nobody heard of it");
    }

    #[tokio::test]
    async fn a_send_to_a_closed_end_fails() {
        let (a, b) = pair();
        drop(b);
        let large = SealedMemfd::new(&vec![1; LARGE]).unwrap();
        for _ in 0..2 {
            let send = a.send(b"p".to_vec(), Some(&large), || ());
            assert!(tokio::time::timeout(Duration::from_secs(20), send).await.unwrap().is_err());
        }
    }
}
