use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair as _};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use std::time::Duration;
use tl_net::{Credit, Endpoint, PeerTicket, spki_pin, ticket_digest};

pub struct Peers {
    pub client: Endpoint,
    pub server: Endpoint,
    pub client_id: String,
    pub server_id: String,
    ca: String,
    signing: Ed25519KeyPair,
}

impl Peers {
    pub fn new(window: Credit) -> Self {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let ca = params.self_signed(&key).unwrap();
        let issuer = Issuer::new(params, key);
        let signing = Ed25519KeyPair::from_seed_unchecked(&[23; 32]).unwrap();
        let endpoint = || {
            let key = KeyPair::generate().unwrap();
            let cert = CertificateParams::new(vec!["localhost".to_string()])
                .unwrap()
                .signed_by(&key, &issuer)
                .unwrap();
            let identity = spki_pin(cert.der()).unwrap();
            let endpoint = Endpoint::new(
                ca.der().clone(),
                vec![cert.der().clone()],
                key.serialize_der().try_into().unwrap(),
                signing.public_key().as_ref().try_into().unwrap(),
                "localhost".try_into().unwrap(),
                window,
                Duration::from_secs(5),
            )
            .unwrap();
            (endpoint, identity)
        };
        let (client, client_id) = endpoint();
        let (server, server_id) = endpoint();
        Self { client, server, client_id, server_id, ca: spki_pin(ca.der()).unwrap(), signing }
    }

    pub fn ticket(&self, addr: String, scope: &str, expiry: u64) -> PeerTicket<String> {
        let digest = ticket_digest(&self.client_id, &self.server_id, &self.ca, scope, expiry);
        let signature = self.signing.sign(digest.as_bytes());
        let token = signature.as_ref().iter().map(|b| format!("{b:02x}")).collect();
        PeerTicket {
            peer: self.server_id.clone(),
            peer_addr: addr,
            ca_pin: self.ca.clone(),
            token,
            relay_fallback: None,
            expires_at_s: expiry,
        }
    }
}
