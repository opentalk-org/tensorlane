//! TLS for every TCP connection (design §6). A cluster has one certificate authority, kept
//! by the coordinator. The coordinator's listener and each node's data port present
//! certificates it issued; node data ports also require a client certificate from it
//! (mutual TLS), issued to a node when it joins.

use std::path::Path;
use std::sync::Arc;

use fg_core::{Error, Result};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

const CA_NAME: &str = "fieldgraph cluster CA";

fn tls_err(e: impl std::fmt::Display) -> Error {
    Error::Protocol(format!("tls: {e}"))
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A certificate and its private key, PEM.
#[derive(Clone, Debug)]
pub struct Identity {
    pub cert_pem: String,
    pub key_pem: String,
}

fn ca_params() -> CertificateParams {
    let mut p = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, CA_NAME);
    p.distinguished_name = dn;
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    p
}

/// The cluster's certificate authority.
pub struct Authority {
    pub cert_pem: String,
    key: KeyPair,
}

impl Authority {
    /// Load `ca.pem` / `ca.key` from `dir`, creating them on first use.
    pub fn load_or_create(dir: &Path) -> Result<Authority> {
        let (cert, key) = (dir.join("ca.pem"), dir.join("ca.key"));
        if cert.exists() && key.exists() {
            let key = KeyPair::from_pem(&std::fs::read_to_string(&key)?).map_err(tls_err)?;
            return Ok(Authority {
                cert_pem: std::fs::read_to_string(&cert)?,
                key,
            });
        }
        std::fs::create_dir_all(dir)?;
        let key_pair = KeyPair::generate().map_err(tls_err)?;
        let ca = ca_params().self_signed(&key_pair).map_err(tls_err)?;
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = dir.join(format!(".ca.key.{}.{seq}", std::process::id()));
        let write_key = (|| -> std::io::Result<()> {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            use std::io::Write;
            f.write_all(key_pair.serialize_pem().as_bytes())?;
            f.flush()?;
            drop(f);
            std::fs::rename(&tmp, &key)
        })();
        if let Err(e) = write_key {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.into());
        }
        std::fs::write(&cert, ca.pem())?;
        Ok(Authority {
            cert_pem: ca.pem(),
            key: key_pair,
        })
    }

    /// Issue a certificate for `common_name`, valid for the DNS names / IPs in `names`,
    /// usable as a TLS server and client certificate.
    pub fn issue(&self, common_name: &str, names: &[String]) -> Result<Identity> {
        let mut p = CertificateParams::new(names.to_vec()).map_err(tls_err)?;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, common_name);
        p.distinguished_name = dn;
        p.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        p.use_authority_key_identifier_extension = true;
        let key = KeyPair::generate().map_err(tls_err)?;
        let issuer = Issuer::new(ca_params(), &self.key);
        let cert = p.signed_by(&key, &issuer).map_err(tls_err)?;
        Ok(Identity {
            cert_pem: cert.pem(),
            key_pem: key.serialize_pem(),
        })
    }
}

/// The DER bytes of the first certificate in `pem`.
pub fn cert_der(pem: &str) -> Result<Vec<u8>> {
    certs(pem)?
        .into_iter()
        .next()
        .map(|c| c.to_vec())
        .ok_or_else(|| tls_err("no certificate in PEM"))
}

fn certs(pem: &str) -> Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(tls_err)
}

fn key(pem: &str) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_slice(pem.as_bytes()).map_err(tls_err)
}

fn roots(ca_pem: &str) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for c in certs(ca_pem)? {
        roots.add(c).map_err(tls_err)?;
    }
    Ok(roots)
}

/// Which client certificates a listener asks for.
pub enum ClientAuth<'a> {
    None,
    /// Peers may present a certificate issued by this authority (PEM); one that is not
    /// fails the handshake.
    Optional(&'a str),
    /// Peers must present a certificate issued by this authority (mutual TLS).
    Required(&'a str),
}

/// A listener's TLS config.
pub fn server_config(id: &Identity, client_auth: ClientAuth) -> Result<Arc<ServerConfig>> {
    let builder = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(tls_err)?;
    let verifier = |ca: &str| -> Result<_> {
        Ok(WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots(ca)?),
            provider(),
        ))
    };
    let builder = match client_auth {
        ClientAuth::None => builder.with_no_client_auth(),
        ClientAuth::Optional(ca) => builder.with_client_cert_verifier(
            verifier(ca)?
                .allow_unauthenticated()
                .build()
                .map_err(tls_err)?,
        ),
        ClientAuth::Required(ca) => {
            builder.with_client_cert_verifier(verifier(ca)?.build().map_err(tls_err)?)
        }
    };
    let config = builder
        .with_single_cert(certs(&id.cert_pem)?, key(&id.key_pem)?)
        .map_err(tls_err)?;
    Ok(Arc::new(config))
}

/// A dialer's TLS config trusting the cluster authority, presenting `id` if given.
pub fn client_config(ca_pem: &str, id: Option<&Identity>) -> Result<Arc<ClientConfig>> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(tls_err)?
        .with_root_certificates(roots(ca_pem)?);
    let config = match id {
        Some(id) => builder
            .with_client_auth_cert(certs(&id.cert_pem)?, key(&id.key_pem)?)
            .map_err(tls_err)?,
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(config))
}

/// The name a dialer checks the server certificate against.
pub fn server_name(host: &str) -> Result<ServerName<'static>> {
    ServerName::try_from(host.to_string()).map_err(tls_err)
}

/// Names a certificate for this machine should cover.
pub fn local_names(extra: &[String]) -> Vec<String> {
    let mut names = vec!["localhost".to_string(), "127.0.0.1".to_string()];
    if let Ok(h) = hostname() {
        names.push(h);
    }
    for e in extra {
        if !names.contains(e) {
            names.push(e.clone());
        }
    }
    names
}

/// This machine's host name.
pub fn hostname() -> Result<String> {
    let s = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .or_else(|_| std::fs::read_to_string("/etc/hostname"))?;
    Ok(s.trim().to_string())
}
