//! Mutual TLS 1.3 between the peers of one cluster. The certificate of a peer names its peer ID.
use std::sync::{Arc, PoisonError, RwLock};

use rustls::client::{ResolvesClientCert, verify_server_name};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::server::{ClientHello, ParsedCertificate, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore, ServerConfig, SignatureScheme};
use tl_core::{Error, Result, invalid, runtime};
use tl_types::PeerId;

/// The dialer opens streams.
pub(crate) const FORWARD: &[u8] = b"tl-mesh/1";
/// The dialer accepts streams: a peer without a reachable address waits at a relay.
pub(crate) const REVERSE: &[u8] = b"tl-mesh-reverse/1";

/// DER certificates and key of one peer. Every certificate that `cluster_ca` signed is a member.
#[derive(Clone)]
pub struct PeerIdentity {
    pub peer_id: PeerId,
    pub cluster_ca: Vec<u8>,
    /// Leaf first. Its subject alternative name must be `peer_id` as a DNS name.
    pub certificates: Vec<Vec<u8>>,
    /// PKCS#8.
    pub key: Vec<u8>,
}

/// The certificate that a peer shows in every handshake from now on.
#[derive(Debug)]
struct Shown(RwLock<Arc<CertifiedKey>>);

impl Shown {
    fn current(&self) -> Arc<CertifiedKey> {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

impl ResolvesServerCert for Shown {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }
}

impl ResolvesClientCert for Shown {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(self.current())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// The certificate and key of `identity`, if they are what its peer needs.
fn certified(identity: &PeerIdentity, provider: &CryptoProvider) -> Result<Arc<CertifiedKey>> {
    let chain: Vec<_> = identity.certificates.iter().cloned().map(CertificateDer::from).collect();
    let leaf = chain.first().ok_or_else(|| invalid("a peer needs a certificate"))?;
    check_name(leaf, &identity.peer_id)?;
    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(identity.key.clone()));
    CertifiedKey::from_der(chain, key, provider).map(Arc::new).map_err(tls)
}

/// TLS settings for both roles.
pub(crate) struct Tls {
    pub peer_id: PeerId,
    cluster_ca: Vec<u8>,
    shown: Arc<Shown>,
    pub forward: Arc<ClientConfig>,
    pub reverse: Arc<ClientConfig>,
    pub server: Arc<ServerConfig>,
}

impl Tls {
    pub fn new(identity: PeerIdentity) -> Result<Self> {
        let provider = provider();
        let shown = Arc::new(Shown(RwLock::new(certified(&identity, &provider)?)));
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(identity.cluster_ca.clone())).map_err(tls)?;
        let roots = Arc::new(roots);
        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone());
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&TLS13])
            .map_err(tls)?
            .with_client_cert_verifier(verifier.build().map_err(tls)?)
            .with_cert_resolver(shown.clone());
        server.alpn_protocols = vec![FORWARD.to_vec(), REVERSE.to_vec()];
        let mut forward = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&TLS13])
            .map_err(tls)?
            .with_root_certificates(roots)
            .with_client_cert_resolver(shown.clone());
        forward.alpn_protocols = vec![FORWARD.to_vec()];
        let mut reverse = forward.clone();
        reverse.alpn_protocols = vec![REVERSE.to_vec()];
        let (forward, reverse) = (Arc::new(forward), Arc::new(reverse));
        let PeerIdentity { peer_id, cluster_ca, .. } = identity;
        Ok(Self { peer_id, cluster_ca, shown, forward, reverse, server: Arc::new(server) })
    }

    /// Show another certificate of the same peer and cluster from now on. Open connections stay.
    pub fn renew(&self, identity: &PeerIdentity) -> Result<()> {
        if identity.peer_id != self.peer_id || identity.cluster_ca != self.cluster_ca {
            return Err(invalid("the new certificate is for another peer or cluster"));
        }
        let fresh = certified(identity, &provider())?;
        *self.shown.0.write().unwrap_or_else(PoisonError::into_inner) = fresh;
        Ok(())
    }
}

fn provider() -> Arc<CryptoProvider> {
    #[expect(deprecated, reason = "post-quantum key exchange needs aws-lc-rs, which is not a dependency")]
    let provider = rustls::crypto::ring::default_provider();
    Arc::new(provider)
}

fn tls(error: impl std::fmt::Display) -> Error {
    runtime(format!("peer TLS: {error}"))
}

pub(crate) fn server_name(peer: &str) -> Result<ServerName<'static>> {
    let name = ServerName::try_from(peer.to_owned());
    name.map_err(|_| invalid(format!("peer ID {peer:?} is not a DNS name")))
}

/// Check that a verified certificate belongs to `peer`.
pub(crate) fn check_name(certificate: &CertificateDer<'_>, peer: &str) -> Result<()> {
    let parsed = ParsedCertificate::try_from(certificate).map_err(tls)?;
    verify_server_name(&parsed, &server_name(peer)?)
        .map_err(|_| Error::PermissionDenied(format!("the peer's certificate is not for {peer:?}")))
}
