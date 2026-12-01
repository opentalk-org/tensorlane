//! The cluster's TLS, kept in `~/.fieldgraph/server`: a CA (certificate and key, made once) and
//! the server's certificate it signs. Clients and nodes trust the CA (`FG_CA`, else
//! `~/.fieldgraph/ca.pem`). The CA also issues each node, as it lists projects, the certificate
//! its data port serves for the address the server sees it at, so peers dial node data ports with
//! the same trust (`Link::dial_trusted`).

use fg_link::Tls;
use fg_model::{Error, Result};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use std::path::{Path, PathBuf};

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
        let tls = Tls { ca, cert, key, stripes: 4, remote: true, token: None };
        Ok(Ca { dir: dir.to_owned(), tls })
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
    pub(crate) fn tls(&self) -> Result<Tls> {
        let (cert, key) = (self.cert.clone().into_bytes(), self.key.clone().into_bytes());
        Ok(Tls { ca: Tls::cluster_ca()?, cert, key, stripes: 4, remote: true, token: None })
    }
}
