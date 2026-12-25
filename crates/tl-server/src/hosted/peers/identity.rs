//! One identity per directed worker link in this admission. Each
//! projection receives a fresh signed, scoped, expiring ticket.
use super::*;
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair as _};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tl_net::{spki_pin, ticket_digest};

struct Identity {
    cert: Vec<u8>,
    key: Vec<u8>,
    pin: Hash,
}
struct Pair {
    ca: Vec<u8>,
    pin: Hash,
    signing: Ed25519KeyPair,
    reader: Identity,
    writer: Identity,
}
impl Pair {
    fn new() -> Result<Self> {
        let mut params = CertificateParams::new(Vec::new()).map_err(runtime)?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().map_err(runtime)?;
        let ca = params.self_signed(&key).map_err(runtime)?;
        let issuer = Issuer::new(params, key);
        let signing =
            Ed25519KeyPair::from_seed_unchecked(&crate::secret::random::<32>()?).map_err(runtime)?;

        let endpoint = || -> Result<_> {
            let key = KeyPair::generate().map_err(runtime)?;
            let cert = CertificateParams::new(vec!["localhost".to_string()])
                .map_err(runtime)?
                .signed_by(&key, &issuer)
                .map_err(runtime)?;
            Ok(Identity { pin: spki_pin(cert.der())?, cert: cert.der().to_vec(), key: key.serialize_der() })
        };
        Ok(Self {
            ca: ca.der().to_vec(),
            pin: spki_pin(ca.der())?,
            signing,
            reader: endpoint()?,
            writer: endpoint()?,
        })
    }
    fn grant(&self, run: &str, scope: Hash, hash: &str) -> Result<(PeerGrant, PeerGrant)> {
        let expires_at_s = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs() + 30;
        let verifier = self.signing.public_key().as_ref().try_into().map_err(runtime)?;
        let issue = |id: &Identity, other: &Identity| PeerGrant {
            ca: self.ca.clone(),
            cert: id.cert.clone(),
            key: id.key.clone(),
            verifier,
            other: other.pin.clone(),
            retained: false,
            resume: false,
            scope: scope.clone(),
            run: run.into(),
            checksum: hash.into(),
            stream: None,
            ranges: Vec::new(),
            signature: String::new(),
            expires_at_s,
            address: None,
            relay: None,
        };
        let offer = issue(&self.writer, &self.reader);
        let mut fetch = issue(&self.reader, &self.writer);
        let message = ticket_digest(&self.reader.pin, &self.writer.pin, &self.pin, &scope, expires_at_s);
        fetch.signature =
            self.signing.sign(message.as_bytes()).as_ref().iter().map(|b| format!("{b:02x}")).collect();
        Ok((offer, fetch))
    }
}
pub(in crate::hosted) fn grant(run: &str, scope: Hash, hash: &str) -> Result<(PeerGrant, PeerGrant)> {
    Pair::new()?.grant(run, scope, hash)
}

#[derive(Default)]
pub(in crate::hosted) struct Links(Mutex<Vec<(Peer, Peer, Arc<Pair>)>>);
impl Links {
    pub(super) fn grant(
        &self,
        writer: &Peer,
        reader: &Peer,
        run: &str,
        scope: Hash,
        hash: &str,
    ) -> Result<(PeerGrant, PeerGrant)> {
        let mut pairs = self.0.lock().map_err(|_| Error::PlanStale)?;
        let pair = if let Some((_, _, pair)) = pairs
            .iter()
            .find(|(w, r, _)| Arc::ptr_eq(&w.lane, &writer.lane) && Arc::ptr_eq(&r.lane, &reader.lane))
        {
            pair.clone()
        } else {
            let pair = Arc::new(Pair::new()?);
            if pairs.len() == Capacity::COMPUTE_STREAMS {
                pairs.remove(0);
            }
            pairs.push((writer.clone(), reader.clone(), pair.clone()));
            pair
        };
        drop(pairs);
        pair.grant(run, scope, hash)
    }
}
