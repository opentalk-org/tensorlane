//! Peer identity is the SHA-256 SPKI pin, independent of the route. A relay
//! only forwards ciphertext. The caller supplies the authorized scope digest
//! (including grants, stream order, generation and resume position) on both ends.
mod resume;
mod tunnel;
use super::{Carrier, Channel, Connect, Credit, Payload, PeerTicket, wire};
use aws_lc_rs::{digest, signature};
use std::fmt::Write;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tl_core::{Digest, Error, Hash, Result, invalid, runtime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        crypto::aws_lc_rs::default_provider,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName},
        server::WebPkiClientVerifier,
    },
};

/// Reuse the TLS configuration across connections. Each connection carries
/// one or more independent streams for a single authorized scope.
#[derive(Clone)]
pub struct Endpoint {
    client: TlsConnector,
    server: TlsAcceptor,
    ca: Hash,
    identity: Hash,
    issuer: [u8; 32],
    name: ServerName<'static>,
    window: Credit,
    deadline: Duration,
}

fn denied() -> Error {
    Error::PermissionDenied("peer identity or ticket rejected".into())
}

pub(super) fn check_expiry(expiry: u64) -> Result<()> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs();
    if now >= expiry { Err(denied()) } else { Ok(()) }
}

pub fn spki_pin(cert: &CertificateDer<'_>) -> Result<Hash> {
    let anchor = webpki::anchor_from_trusted_cert(cert).map_err(|_| denied())?;
    let hash = digest::digest(&digest::SHA256, &webpki::spki_for_anchor(&anchor));
    let mut pin = String::with_capacity(64);
    for b in hash.as_ref() {
        write!(pin, "{b:02x}").unwrap();
    }
    Ok(pin)
}

/// The authority signs the ASCII digest using Ed25519. The ticket token is
/// the hex-encoded signature. Worker endpoints only hold its verification key.
pub fn ticket_digest(client: &str, server: &str, ca: &str, scope: &str, expires_at_s: u64) -> Hash {
    let mut message = Digest::new("tl-net/ticket/1");
    for field in [client, server, ca, scope] {
        message.add(field.as_bytes());
    }
    message.add(&expires_at_s.to_be_bytes());
    message.finish()
}

fn decode(token: &str) -> Result<[u8; 64]> {
    if token.len() != 128 || !token.is_ascii() {
        return Err(denied());
    }
    let mut bytes = [0; 64];
    for (i, b) in bytes.iter_mut().enumerate() {
        *b = u8::from_str_radix(&token[i * 2..i * 2 + 2], 16).map_err(|_| denied())?;
    }
    Ok(bytes)
}

impl Endpoint {
    pub fn new(
        ca: CertificateDer<'static>,
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        issuer: [u8; 32],
        name: ServerName<'static>,
        window: Credit,
        deadline: Duration,
    ) -> Result<Self> {
        let identity = spki_pin(chain.first().ok_or_else(denied)?)?;
        let pin = spki_pin(&ca)?;
        let mut roots = RootCertStore::empty();
        roots.add(ca).map_err(|_| denied())?;
        let provider = Arc::new(default_provider());
        let clients = WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), provider.clone())
            .build()
            .map_err(|_| denied())?;
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(runtime)?
            .with_client_cert_verifier(clients)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(|_| denied())?;
        let mut client = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(runtime)?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|_| denied())?;
        client.alpn_protocols = vec![b"tl-net/1".to_vec()];
        server.alpn_protocols = client.alpn_protocols.clone();
        Ok(Self {
            client: TlsConnector::from(Arc::new(client)),
            server: TlsAcceptor::from(Arc::new(server)),
            ca: pin,
            identity,
            issuer,
            name,
            window,
            deadline,
        })
    }

    fn verify(&self, client: &str, server: &str, scope: &str, expiry: u64, signature: &[u8]) -> Result<()> {
        check_expiry(expiry)?;
        if scope.is_empty() {
            return Err(denied());
        }
        let message = ticket_digest(client, server, &self.ca, scope, expiry);
        signature::UnparsedPublicKey::new(&signature::ED25519, self.issuer)
            .verify(message.as_bytes(), signature)
            .map_err(|_| denied())
    }

    /// The caller authorizes this exact scope before admission. For relayed
    /// sessions supply the producer's outbound socket to the paired relay.
    pub async fn accept(
        &self,
        socket: TcpStream,
        expected_client: &str,
        scope: &str,
        windows: &[Credit],
        route: Carrier,
    ) -> Result<Vec<Channel<Payload>>> {
        socket.set_nodelay(true).map_err(runtime)?;
        self.accept_stream(Box::new(socket), expected_client, scope, windows, route).await
    }

    pub async fn accept_stream(
        &self,
        socket: super::Socket,
        expected_client: &str,
        scope: &str,
        windows: &[Credit],
        route: Carrier,
    ) -> Result<Vec<Channel<Payload>>> {
        let protocol = wire::protocol(windows)?;
        let (_, streams) = self
            .admit(socket, expected_client, scope, route, |proof| {
                if proof != protocol.as_bytes() {
                    return Err(invalid("transport version or window mismatch"));
                }
                Ok((0, windows))
            })
            .await?;
        Ok(streams)
    }

    pub(super) async fn admit<'a>(
        &self,
        socket: impl super::Duplex + 'static,
        expected_client: &str,
        scope: &str,
        route: Carrier,
        select: impl FnOnce(&[u8]) -> Result<(usize, &'a [Credit])>,
    ) -> Result<(usize, Vec<Channel<Payload>>)> {
        if !matches!(route, Carrier::Tls | Carrier::Relay) {
            return Err(invalid("expected TLS peer or relay"));
        }
        let ((index, windows), tls) = self.incoming(socket, expected_client, scope, select).await?;
        let (r, w) = tokio::io::split(tls);
        Ok((index, wire::start(r, w, route, windows)?))
    }

    async fn incoming<S: super::Duplex, T>(
        &self,
        socket: S,
        expected_client: &str,
        scope: &str,
        select: impl FnOnce(&[u8]) -> Result<T>,
    ) -> Result<(T, tokio_rustls::server::TlsStream<S>)> {
        timeout(self.deadline, async {
            let mut tls = self.server.accept(socket).await.map_err(|_| denied())?;
            let session = tls.get_ref().1;
            let cert = session.peer_certificates().and_then(|chain| chain.first()).ok_or_else(denied)?;
            if session.alpn_protocol() != Some(b"tl-net/1") || spki_pin(cert)? != expected_client {
                return Err(denied());
            }
            let mut proof = [0; 136];
            tls.read_exact(&mut proof).await.map_err(|_| denied())?;
            let expiry = u64::from_be_bytes(proof[..8].try_into().unwrap());
            self.verify(expected_client, &self.identity, scope, expiry, &proof[8..72])?;
            let selected = select(&proof[72..])?;
            tls.write_all(b"Y").await.map_err(runtime)?;
            tls.flush().await.map_err(runtime)?;
            Ok((selected, tls))
        })
        .await
        .map_err(|_| runtime("incoming peer handshake timed out"))?
    }

    /// Retry with a fresh ticket and a newly authorized resume position after
    /// interruption. Never transparently replay frames or weaken TLS on failure.
    pub async fn connect(
        &self,
        ticket: PeerTicket<Hash>,
        scope: &Hash,
        windows: &[Credit],
    ) -> Result<Vec<Channel<Payload>>> {
        let protocol = wire::protocol(windows)?;
        self.dial(&ticket, scope, windows, &protocol).await
    }

    pub(super) async fn dial(
        &self,
        ticket: &PeerTicket<Hash>,
        scope: &str,
        windows: &[Credit],
        protocol: &str,
    ) -> Result<Vec<Channel<Payload>>> {
        self.validate(ticket, scope)?;
        let (socket, route) = match timeout(self.deadline, TcpStream::connect(&ticket.peer_addr)).await {
            Ok(Ok(socket)) => (socket, Carrier::Tls),
            _ => {
                let address = ticket.relay_fallback.as_deref().ok_or_else(|| runtime("peer unreachable"))?;
                let socket = timeout(self.deadline, TcpStream::connect(address))
                    .await
                    .map_err(|_| runtime("relay connection timed out"))?
                    .map_err(runtime)?;
                (socket, Carrier::Relay)
            }
        };
        socket.set_nodelay(true).map_err(runtime)?;
        self.open_stream(Box::new(socket), route, ticket, windows, protocol).await
    }

    fn validate(&self, ticket: &PeerTicket<Hash>, scope: &str) -> Result<()> {
        if self.ca != ticket.ca_pin {
            return Err(denied());
        }
        let signature = decode(&ticket.token)?;
        self.verify(&self.identity, &ticket.peer, scope, ticket.expires_at_s, &signature)?;
        Ok(())
    }

    /// The relay only forwards opaque TLS records. The same pinned identities,
    /// signed scope and protocol are checked on both routes.
    pub async fn connect_stream(
        &self,
        socket: super::Socket,
        route: Carrier,
        ticket: &PeerTicket<Hash>,
        scope: &str,
        windows: &[Credit],
    ) -> Result<Vec<Channel<Payload>>> {
        self.validate(ticket, scope)?;
        let protocol = wire::protocol(windows)?;
        self.open_stream(socket, route, ticket, windows, &protocol).await
    }

    async fn open_stream(
        &self,
        socket: super::Socket,
        route: Carrier,
        ticket: &PeerTicket<Hash>,
        windows: &[Credit],
        protocol: &str,
    ) -> Result<Vec<Channel<Payload>>> {
        if !matches!(route, Carrier::Tls | Carrier::Relay) {
            return Err(denied());
        }
        let tls = self.outgoing(socket, ticket, protocol).await?;
        let (r, w) = tokio::io::split(tls);
        wire::start(r, w, route, windows)
    }

    async fn outgoing<S: super::Duplex>(
        &self,
        socket: S,
        ticket: &PeerTicket<Hash>,
        protocol: &str,
    ) -> Result<tokio_rustls::client::TlsStream<S>> {
        let signature = decode(&ticket.token)?;
        timeout(self.deadline, async {
            let mut tls = self.client.connect(self.name.clone(), socket).await.map_err(|_| denied())?;
            let session = tls.get_ref().1;
            let cert = session.peer_certificates().and_then(|chain| chain.first()).ok_or_else(denied)?;
            if session.alpn_protocol() != Some(b"tl-net/1") || spki_pin(cert)? != ticket.peer {
                return Err(denied());
            }
            let mut proof = [0; 136];
            proof[..8].copy_from_slice(&ticket.expires_at_s.to_be_bytes());
            proof[8..72].copy_from_slice(&signature);
            proof[72..].copy_from_slice(protocol.as_bytes());
            tls.write_all(&proof).await.map_err(runtime)?;
            tls.flush().await.map_err(runtime)?;
            if tls.read_u8().await.map_err(|_| denied())? != b'Y' {
                return Err(denied());
            }
            Ok(tls)
        })
        .await
        .map_err(|_| runtime("outgoing peer handshake timed out"))?
    }
}

#[cfg(target_os = "linux")]
impl Endpoint {
    // Include kernel credentials in the authenticated transcript. A proxy
    // relaying TLS cannot become the recipient of the descriptor afterwards.
    fn shared_protocol(&self, socket: &tokio::net::UnixStream, client: bool) -> Result<Hash> {
        let remote = socket.peer_cred().map_err(runtime)?;
        let own = tokio::net::UnixStream::pair().map_err(runtime)?.0.peer_cred().map_err(runtime)?;
        if own.uid() != remote.uid() {
            return Err(denied());
        }
        let me = own.pid().ok_or_else(denied)?;
        let peer = remote.pid().ok_or_else(denied)?;
        let (a, b) = if client { (me, peer) } else { (peer, me) };
        let mut digest = Digest::new("tl-net/sealed/1");
        digest.add(wire::protocol(&[self.window])?.as_bytes());
        digest.add(&own.uid().to_be_bytes());
        digest.add(&a.to_be_bytes());
        digest.add(&b.to_be_bytes());
        Ok(digest.finish())
    }

    pub async fn send_shared(
        &self,
        socket: tokio::net::UnixStream,
        client: &str,
        scope: &str,
        data: &super::Sealed,
    ) -> Result<()> {
        let protocol = self.shared_protocol(&socket, false)?;
        if data.size() > self.window.bytes {
            return Err(invalid("shared frame exceeds window"));
        }
        let ((), mut tls) = self
            .incoming(socket, client, scope, |proof| {
                if proof != protocol.as_bytes() {
                    return Err(denied());
                }
                Ok(())
            })
            .await?;
        timeout(self.deadline, async {
            tls.write_u64(data.size()).await.map_err(runtime)?;
            tls.flush().await.map_err(runtime)?;
            // Wait until the receiver has consumed the last TLS record.
            // Otherwise a buffered read could discard the ancillary handle.
            if tls.read_u8().await.map_err(runtime)? != b'F' {
                return Err(denied());
            }
            data.send(&tls.into_inner().0).await.map_err(runtime)
        })
        .await
        .map_err(runtime)?
    }

    pub async fn receive_shared(
        &self,
        socket: tokio::net::UnixStream,
        ticket: &PeerTicket<Hash>,
        scope: &str,
    ) -> Result<super::Sealed> {
        self.validate(ticket, scope)?;
        let protocol = self.shared_protocol(&socket, true)?;
        let mut tls = self.outgoing(socket, ticket, &protocol).await?;
        timeout(self.deadline, async {
            let size = tls.read_u64().await.map_err(runtime)?;
            if size > self.window.bytes {
                return Err(invalid("shared frame exceeds window"));
            }
            tls.write_u8(b'F').await.map_err(runtime)?;
            tls.flush().await.map_err(runtime)?;
            super::Sealed::receive(&tls.into_inner().0, size).await
        })
        .await
        .map_err(runtime)?
    }
}

impl Connect<Hash> for Endpoint {
    type Stream = Channel<Payload>;
    async fn open(&self, ticket: PeerTicket<Hash>, stream: &Hash) -> Result<Self::Stream> {
        let mut streams = self.connect(ticket, stream, &[self.window]).await?;
        Ok(streams.remove(0))
    }
}
