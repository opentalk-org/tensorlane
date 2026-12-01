//! The cluster's TLS, kept in `~/.fieldgraph/server`: a CA (certificate and key, made once) and
//! the server's certificate it signs. Clients and nodes trust the CA (`FG_CA`, else
//! `~/.fieldgraph/ca.pem`). The CA also issues each node, as it lists projects, the certificate
//! its data port serves for the address the server sees it at, so peers dial node data ports with
//! the same trust (`Link::dial_trusted`). The server presents the CA after its own certificate,
//! so a node joining by URI (`Join`) finds the CA whose key the URI pins.

use base64::Engine;
use fg_link::Tls;
use fg_model::{Error, Result};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject};
use rustls::{DigitallySignedStruct, SignatureScheme, crypto::CryptoProvider};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub(crate) struct Ca {
    dir: PathBuf,
    /// The server's own TLS.
    pub(crate) tls: Tls,
}

/// The CA's parameters: an issuer rebuilt from them and the kept key signs as the CA did.
fn ca_params() -> Result<CertificateParams> {
    let mut ca = CertificateParams::new(vec![]).map_err(bad)?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign, rcgen::KeyUsagePurpose::CrlSign];
    Ok(ca)
}

fn bad(e: rcgen::Error) -> Error {
    Error::Failed(format!("certificates: {e}"))
}

impl Ca {
    /// The CA under `dir`, made with the server's certificate (for `FG_HOST` and 127.0.0.1) on
    /// first use.
    pub(crate) fn open(dir: &Path) -> Result<Ca> {
        let io = |e: std::io::Error| Error::Failed(format!("{}: {e}", dir.display()));
        let [ca_pem, ca_key, cert_pem, key_pem] =
            ["ca.pem", "ca-key.pem", "cert.pem", "key.pem"].map(|f| dir.join(f));
        if !ca_key.exists() {
            std::fs::create_dir_all(dir).map_err(io)?;
            let key = KeyPair::generate().map_err(bad)?;
            let ca = ca_params()?.self_signed(&key).map_err(bad)?;
            let host = std::env::var("FG_HOST").unwrap_or_else(|_| "localhost".into());
            let (cert, server_key) = issue(&key, vec![host, "127.0.0.1".into()], None)?;
            std::fs::write(&ca_pem, ca.pem()).map_err(io)?;
            std::fs::write(&cert_pem, cert).map_err(io)?;
            std::fs::write(&key_pem, server_key).map_err(io)?;
            write_private(&ca_key, &key.serialize_pem()).map_err(io)?;
        }
        let read = |p: &PathBuf| std::fs::read(p).map_err(io);
        let (ca, cert, key) = (read(&ca_pem)?, read(&cert_pem)?, read(&key_pem)?);
        let chain = [&cert[..], &ca[..]].concat();
        let tls = Tls { ca, cert: chain, key, stripes: 4, remote: true, token: None };
        Ok(Ca { dir: dir.to_owned(), tls })
    }

    /// The pin of the CA's key that join URIs carry.
    pub(crate) fn pin(&self) -> Result<String> {
        spki_pin(
            &CertificateDer::from_pem_slice(&self.tls.ca).map_err(|e| Error::Failed(format!("CA: {e}")))?,
        )
    }

    /// A certificate and key (PEM) for `names`, whose common name is `cn`: a node serves its
    /// data port with it and presents it when it joins a project.
    pub(crate) fn issue(&self, names: Vec<String>, cn: &str) -> Result<(String, String)> {
        let path = self.dir.join("ca-key.pem");
        let pem =
            std::fs::read_to_string(&path).map_err(|e| Error::Failed(format!("{}: {e}", path.display())))?;
        issue(&KeyPair::from_pem(&pem).map_err(bad)?, names, Some(cn))
    }
}

fn issue(ca_key: &KeyPair, names: Vec<String>, cn: Option<&str>) -> Result<(String, String)> {
    let issuer = Issuer::new(ca_params()?, ca_key);
    let key = KeyPair::generate().map_err(bad)?;
    let mut params = CertificateParams::new(names).map_err(bad)?;
    params.use_authority_key_identifier_extension = true; // strict verifiers (OpenSSL 3) need it
    if let Some(cn) = cn {
        params.distinguished_name.push(rcgen::DnType::CommonName, cn);
    }
    let cert = params.signed_by(&key, &issuer).map_err(bad)?;
    Ok((cert.pem(), key.serialize_pem()))
}

/// Writes `text` readable by its owner only.
fn write_private(path: &Path, text: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(text.as_bytes())
}

/// A node's data port identity, as the server sends it first on the `projects` stream.
pub(crate) struct Identity {
    /// The address the server sees the node at; its data ports listen there.
    pub(crate) ip: String,
    pub(crate) cert: String,
    pub(crate) key: String,
    /// The cluster's store root: a node without `FG_STORE` reads projects there.
    pub(crate) store: String,
}

impl Identity {
    pub(crate) fn to_json(&self) -> String {
        serde_json::json!({"ip": self.ip, "cert": self.cert, "key": self.key, "store": self.store})
            .to_string()
    }

    pub(crate) fn from_json(text: &str) -> Result<Identity> {
        let v: serde_json::Value =
            serde_json::from_str(text).map_err(|e| Error::Failed(format!("node identity: {e}")))?;
        let field = |k: &str| {
            v[k].as_str().map(str::to_owned).ok_or_else(|| Error::Failed(format!("node identity: no {k}")))
        };
        Ok(Identity { ip: field("ip")?, cert: field("cert")?, key: field("key")?, store: field("store")? })
    }

    /// The TLS a data port at this identity serves, and that the node joins projects with,
    /// trusting the cluster's CA.
    pub(crate) fn tls(&self, ca: Vec<u8>) -> Tls {
        let (cert, key) = (self.cert.clone().into_bytes(), self.key.clone().into_bytes());
        Tls { ca, cert, key, stripes: 4, remote: true, token: None }
    }
}

/// A join URI (`fg cluster token`, `fg node join`): `fg-join:<token>@<nodes address>/<CA pin>`.
/// The token is empty in a cluster without tokens, which admits any node.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) struct Join {
    pub(crate) token: Option<String>,
    pub(crate) addr: String,
    /// `spki_pin` of the cluster's CA.
    pub(crate) pin: String,
}

impl Join {
    pub(crate) fn to_uri(&self) -> String {
        format!("fg-join:{}@{}/{}", self.token.as_deref().unwrap_or(""), self.addr, self.pin)
    }

    pub(crate) fn parse(uri: &str) -> Result<Join> {
        let bad = || Error::Invalid(format!("a join URI is fg-join:<token>@<address>/<pin>, not {uri:?}"));
        let (rest, pin) = uri.strip_prefix("fg-join:").and_then(|r| r.rsplit_once('/')).ok_or_else(bad)?;
        let (token, addr) = rest.split_once('@').ok_or_else(bad)?;
        if addr.is_empty() || pin.is_empty() {
            return Err(bad());
        }
        let token = Some(token.to_owned()).filter(|t| !t.is_empty());
        Ok(Join { token, addr: addr.to_owned(), pin: pin.to_owned() })
    }

    /// The cluster's CA (PEM): the certificate the server presents whose key the pin names, once
    /// the server's own certificate verifies against it. Nothing is sent on this connection.
    pub(crate) fn fetch_ca(&self) -> Result<Vec<u8>> {
        let failed = |e: &dyn std::fmt::Display| Error::Invalid(format!("join {}: {e}", self.addr));
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let pinned =
            Arc::new(Pinned { pin: self.pin.clone(), ca: Mutex::default(), provider: provider.clone() });
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| failed(&e))?
            .dangerous()
            .with_custom_certificate_verifier(pinned.clone())
            .with_no_client_auth();
        let host = self.addr.rsplit_once(':').map_or(&*self.addr, |(h, _)| h.trim_matches(['[', ']']));
        let name = ServerName::try_from(host.to_owned()).map_err(|e| failed(&e))?;
        let mut tls = rustls::ClientConnection::new(Arc::new(config), name).map_err(|e| failed(&e))?;
        let mut tcp = std::net::TcpStream::connect(&self.addr).map_err(|e| failed(&e))?;
        let wait = Some(std::time::Duration::from_secs(10));
        tcp.set_read_timeout(wait).and_then(|()| tcp.set_write_timeout(wait)).map_err(|e| failed(&e))?;
        while tls.is_handshaking() {
            tls.complete_io(&mut tcp).map_err(|e| failed(&e))?;
        }
        let ca = pinned.ca.lock().unwrap().take().ok_or_else(|| failed(&"no CA"))?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(ca.as_ref());
        let lines = b64.as_bytes().chunks(64).map(|l| String::from_utf8_lossy(l).into_owned());
        let body = lines.collect::<Vec<_>>().join("\n");
        Ok(format!("-----BEGIN CERTIFICATE-----\n{body}\n-----END CERTIFICATE-----\n").into_bytes())
    }
}

/// The SHA-256 of a certificate's SubjectPublicKeyInfo (DER), base64url without padding.
pub(crate) fn spki_pin(cert: &CertificateDer) -> Result<String> {
    use sha2::Digest;
    let mut anchor = rustls::RootCertStore::empty();
    anchor.add(cert.clone().into_owned()).map_err(|e| Error::Invalid(format!("CA: {e}")))?;
    // A trust anchor keeps the SEQUENCE's contents: put its tag and DER length back.
    let spki: &[u8] = anchor.roots[0].subject_public_key_info.as_ref();
    let len = spki.len().to_be_bytes();
    let len = &len[len.iter().position(|b| *b != 0).unwrap_or(len.len() - 1)..];
    let mut der = vec![0x30];
    match spki.len() {
        n if n < 0x80 => der.push(n as u8),
        _ => der.extend([&[0x80 | len.len() as u8][..], len].concat()),
    }
    der.extend_from_slice(spki);
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sha2::Sha256::digest(&der)))
}

/// Trusts a server whose chain holds the CA `pin` names and whose certificate that CA signed.
#[derive(Debug)]
struct Pinned {
    pin: String,
    /// The pinned CA, once a handshake verified against it.
    ca: Mutex<Option<CertificateDer<'static>>>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        end: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let general = |e: &dyn std::fmt::Display| rustls::Error::General(e.to_string());
        let ca = chain.iter().find(|c| spki_pin(c).is_ok_and(|p| p == self.pin));
        let ca = ca.ok_or_else(|| general(&"the server's CA is not the one the join URI pins"))?;
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca.clone().into_owned())?;
        let verifier =
            rustls::client::WebPkiServerVerifier::builder_with_provider(roots.into(), self.provider.clone());
        verifier.build().map_err(|e| general(&e))?.verify_server_cert(end, chain, name, ocsp, now)?;
        *self.ca.lock().unwrap() = Some(ca.clone().into_owned());
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
#[path = "tests/tls.rs"]
mod tests;
