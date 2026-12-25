//! TLS control sockets reuse the peer frame transport after authorization.
use crate::{Carrier, Channel, Credit, Payload, wire};
use std::{fs, path::Path, sync::Arc};
use tl_core::{Result, invalid, runtime};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};
pub use tokio_rustls::TlsAcceptor;
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        crypto::aws_lc_rs::default_provider,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    },
};

pub trait Duplex: AsyncRead + AsyncWrite + Unpin + Send + Sync {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + Sync> Duplex for T {}
pub type Socket = Box<dyn Duplex>;

// UTF-8 secrets and credential metadata can expand when escaped for JSON.
// Bound both directions before allocating any unauthenticated input.
const CONTROL_BYTES: usize = 1 << 20;

pub async fn read_control(io: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let len = io.read_u32().await.map_err(runtime)? as usize;
    if len > CONTROL_BYTES {
        return Err(invalid("oversized control record"));
    }
    let mut bytes = vec![0; len];
    io.read_exact(&mut bytes).await.map_err(runtime)?;
    Ok(bytes)
}

pub async fn write_control(io: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> Result<()> {
    if bytes.len() > CONTROL_BYTES {
        return Err(invalid("oversized control record"));
    }
    io.write_u32(bytes.len() as u32).await.map_err(runtime)?;
    io.write_all(bytes).await.map_err(runtime)
}

pub fn session(socket: Socket, windows: &[Credit]) -> Result<Vec<Channel<Payload>>> {
    let (reader, writer) = tokio::io::split(socket);
    wire::start(reader, writer, Carrier::Tls, windows)
}

fn certificates(data: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    if data.first() == Some(&0x30) {
        return Ok(vec![data.to_owned().into()]);
    }
    CertificateDer::pem_slice_iter(data).map(|cert| cert.map_err(runtime)).collect()
}

pub fn acceptor(cert: &Path, key: &Path) -> Result<TlsAcceptor> {
    let cert = fs::read(cert).map_err(runtime)?;
    #[cfg(target_os = "linux")]
    let key = {
        use std::io::Read;
        let mut bytes = Vec::new();
        crate::envelope::private_file(key)?.take(65537).read_to_end(&mut bytes).map_err(runtime)?;
        if bytes.len() > 65536 {
            return Err(invalid("invalid TLS key"));
        }
        bytes
    };
    #[cfg(not(target_os = "linux"))]
    let key = fs::read(key).map_err(runtime)?;
    tls_identity(&cert, key)
}

/// Ephemeral listeners keep their identity in memory.
pub fn tls_identity(cert: &[u8], key: Vec<u8>) -> Result<TlsAcceptor> {
    let chain = certificates(cert)?;
    let key = PrivateKeyDer::from_pem_slice(&key)
        .or_else(|_| PrivateKeyDer::try_from(key))
        .map_err(|_| invalid("invalid TLS key"))?;
    let mut config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(runtime)?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(runtime)?;
    config.alpn_protocols.push(b"http/1.1".to_vec());
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// A bundle without a selected anchor is still a valid login trust store.
pub fn ca_pin(data: &[u8]) -> Result<Option<String>> {
    match certificates(data)?.as_slice() {
        [] => Err(invalid("empty TLS CA")),
        [cert] => super::spki_pin(cert).map(Some),
        _ => Ok(None),
    }
}

pub async fn dial(host: String, port: u16, ca: Option<&[u8]>, pin: Option<&str>) -> Result<Socket> {
    // Limit trust anchors before WebPKI verifies the chain, dates and name.
    // Finding the pin in a bundle is insufficient if another root can sign.
    let certs = match ca {
        Some(data) => certificates(data)?,
        None => rustls_native_certs::load_native_certs().certs,
    };
    let mut roots = RootCertStore::empty();
    if let Some(expected) = pin {
        for cert in certs {
            if super::spki_pin(&cert).is_ok_and(|found| found == expected) {
                roots.add(cert).map_err(runtime)?;
            }
        }
        if roots.is_empty() {
            return Err(invalid("TLS CA pin mismatch"));
        }
    } else if ca.is_some() {
        for cert in certs {
            roots.add(cert).map_err(runtime)?;
        }
    } else {
        roots.add_parsable_certificates(certs);
    }
    let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(runtime)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let socket = TcpStream::connect((host.as_str(), port)).await.map_err(runtime)?;
    socket.set_nodelay(true).map_err(runtime)?;
    let name = ServerName::try_from(host).map_err(runtime)?;
    Ok(Box::new(TlsConnector::from(Arc::new(config)).connect(name, socket).await.map_err(runtime)?))
}
