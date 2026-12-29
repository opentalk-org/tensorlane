//! Who may take part in the cluster of a store. A peer proves itself with a certificate that soon expires.
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use serde::{Deserialize, Serialize};
use tl_core::{Result, runtime};
use tl_engine::ProjectStore;
use tl_mesh::PeerIdentity;
use tl_server::Wiped;

use crate::keys::kek;

/// Name of the sealed document in the store.
const CA: &str = "ca";
/// The clock of another peer may be behind by this.
const SKEW: Duration = Duration::from_secs(300);

/// Certifies the peers of one store. Its key is sealed in the store, so every replica of the server has it.
pub struct Authority {
    issuer: Issuer<'static, KeyPair>,
    certificate: Vec<u8>,
    /// How long a certificate is valid. A peer that is still welcome gets another one in time.
    pub lifetime: Duration,
}

#[derive(Serialize, Deserialize)]
struct Sealed {
    certificate: Vec<u8>,
    key: Vec<u8>,
}

/// A new authority: its certificate and its key.
fn fresh() -> Result<Sealed> {
    let mut params = CertificateParams::new(Vec::new()).map_err(runtime)?;
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let pair = KeyPair::generate().map_err(runtime)?;
    let certificate = params.self_signed(&pair).map_err(runtime)?.der().to_vec();
    Ok(Sealed { certificate, key: pair.serialize_der() })
}

impl Authority {
    pub async fn of(store: &ProjectStore, lifetime: Duration) -> Result<Self> {
        let (kek, owner) = (kek(&store.id)?, &store.id.0);
        let mut found = store.document(CA).await?;
        if found.body.is_none() {
            let plain = Wiped::from(serde_json::to_vec(&fresh()?).map_err(runtime)?);
            let sealed = kek.seal(CA, owner, &plain)?;
            // Another replica may be faster. Whatever is there afterwards counts.
            store.swap_document(CA, found.version.as_deref(), sealed.into()).await?;
            found = store.document(CA).await?;
        }
        let sealed = found.body.ok_or_else(|| runtime("the store lost the authority of its peers"))?;
        let plain = kek.open(CA, owner, &sealed)?;
        Self::new(serde_json::from_slice(&plain).map_err(|_| runtime("the authority is damaged"))?, lifetime)
    }

    fn new(Sealed { certificate, key }: Sealed, lifetime: Duration) -> Result<Self> {
        let pair = KeyPair::try_from(key).map_err(runtime)?;
        let issuer = Issuer::from_ca_cert_der(&certificate.as_slice().into(), pair).map_err(runtime)?;
        Ok(Self { issuer, certificate, lifetime })
    }

    pub fn certify(&self, peer: &str) -> Result<Identity> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?;
        let key = KeyPair::generate().map_err(runtime)?;
        let mut params = CertificateParams::new(vec![peer.to_owned()]).map_err(runtime)?;
        let epoch = rcgen::date_time_ymd(1970, 1, 1);
        (params.not_before, params.not_after) =
            (epoch + now.saturating_sub(SKEW), epoch + now + self.lifetime);
        let certificate = params.signed_by(&key, &self.issuer).map_err(runtime)?;
        Ok(Identity {
            peer: peer.to_owned(),
            authority: self.certificate.clone(),
            certificate: certificate.der().to_vec(),
            key: key.serialize_der(),
        })
    }
}

/// What a peer proves itself with.
#[derive(Clone, Serialize, Deserialize)]
pub struct Identity {
    pub peer: String,
    authority: Vec<u8>,
    certificate: Vec<u8>,
    key: Vec<u8>,
}

impl From<Identity> for PeerIdentity {
    fn from(own: Identity) -> Self {
        let Identity { peer, authority, certificate, key } = own;
        Self { peer_id: peer, cluster_ca: authority, certificates: vec![certificate], key }
    }
}

#[cfg(test)]
mod tests {
    use rustls::RootCertStore;
    use rustls::client::WebPkiServerVerifier;
    use rustls::client::danger::ServerCertVerifier;
    use rustls::pki_types::{ServerName, UnixTime};

    use super::*;

    #[test]
    fn a_certificate_is_for_one_peer_and_a_short_time() {
        const DAY: u64 = 24 * 3600;
        let authority = Authority::new(fresh().unwrap(), Duration::from_secs(7 * DAY)).unwrap();
        let own = authority.certify("node-1").unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(own.authority.clone().into()).unwrap();
        #[expect(deprecated, reason = "post-quantum key exchange needs aws-lc-rs, which is not a dependency")]
        let provider = rustls::crypto::ring::default_provider();
        let verifier =
            WebPkiServerVerifier::builder_with_provider(roots.into(), provider.into()).build().unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let valid = |peer: &'static str, at: u64| {
            let (name, at) = (ServerName::try_from(peer).unwrap(), Duration::from_secs(at));
            let certificate = own.certificate.as_slice().into();
            verifier.verify_server_cert(&certificate, &[], &name, &[], UnixTime::since_unix_epoch(at)).is_ok()
        };
        assert!(valid("node-1", now) && valid("node-1", now + 6 * DAY));
        assert!(!valid("node-2", now), "it names another peer");
        assert!(!valid("node-1", now + 8 * DAY), "it has expired");
        assert!(!valid("node-1", now - DAY), "it was not there yet");
    }
}
