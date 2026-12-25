//! Hosted control boundary. Check the token and project before creating a session.
mod files;
pub(crate) use files::{Files, hash as file_hash};
pub(crate) mod keys;
mod meter;
mod registry;
pub(crate) use keys::{Keys, verify_record};
use serde::Deserialize;

use std::{
    fs,
    io::Write,
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tl_api::Permission;
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_job::SecretGrant;
use tl_net::Socket;
use tokio::{io::AsyncWriteExt, net::TcpStream};

#[derive(Deserialize)]
pub struct Config {
    pub(crate) backup: Option<crate::backup::Backup>,
    recovery_archive: Option<PathBuf>,
    pub postgres: Option<tl_store::PostgresConfig>,
    pub root: PathBuf,
    pub listen: SocketAddr,
    pub(crate) relay_listen: Option<SocketAddr>,
    pub project: Map<String, ProjectConfig>,
    #[serde(default)]
    bucket: Map<String, registry::Bucket>,
    #[serde(default)]
    pub(crate) worker: Map<String, crate::hosted::Pool>,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    ca: Option<PathBuf>,
    public_url: Option<String>,
    pub(crate) token_file: Option<PathBuf>,
}
#[derive(Deserialize)]
pub struct ProjectConfig {
    pub org: String,
    pub durability: String,
    bucket: Option<String>,
    token_file: Option<PathBuf>,
    postgres: Option<tl_store::PostgresConfig>,
    recovery_archive: Option<PathBuf>,
}

/// What an accepted connection carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Connection {
    Session,
    Node,
    /// ALPN only selects the protocol. Each request still needs a token.
    Http,
}

pub(crate) type Control = tl_store::Control<tl_storage::Provider>;

pub(crate) struct Bootstrap {
    pub(crate) principal: String,
}

/// A connection, the project it named and whose token opened it.
type Accepted = (Socket, Connection, String, String);

pub struct Authority {
    pub(crate) keys: Arc<Keys>,
    pub config: Config,
    tls: tl_net::TlsAcceptor,
    bootstrap: Bootstrap,
    scope: String,
}

fn denied() -> Error {
    Error::PermissionDenied("hosted authentication denied".into())
}

pub fn token() -> Result<String> {
    Ok(digest("credential", [crate::secret::random::<32>()?]))
}

fn save(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file =
        fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path).map_err(runtime)?;
    file.write_all(bytes).and_then(|_| file.sync_all()).map_err(runtime)
}

/// A grant record's file name inside the authority root.
fn grant_name(id: &str) -> PathBuf {
    PathBuf::from(format!("grant-{id}"))
}

/// Durably replace `dir/name`: sync the bytes, rename, then sync the directory.
/// `name` must be relative to `dir`. A server root may itself be relative.
pub(crate) fn replace(dir: &Path, name: &Path, bytes: &[u8]) -> Result<()> {
    let mut parts = name.components();
    if !matches!((parts.next(), parts.next()), (Some(std::path::Component::Normal(_)), None)) {
        return Err(runtime(format!("replace expects a file name, got {}", name.display())));
    }
    let mut file = tempfile::NamedTempFile::new_in(dir).map_err(runtime)?;
    file.write_all(bytes).and_then(|_| file.as_file().sync_all()).map_err(runtime)?;
    file.persist(dir.join(name)).map_err(runtime)?;
    fs::File::open(dir).and_then(|dir| dir.sync_all()).map_err(runtime)
}

impl Config {
    pub(crate) fn read(path: &Path) -> Result<Self> {
        toml::from_str(&fs::read_to_string(path).map_err(runtime)?)
            .map_err(|_| invalid("invalid server configuration"))
    }

    pub(crate) fn bootstrap(&self, require_project: bool) -> Result<Bootstrap> {
        let bootstrap = self.root.join("bootstrap.token");
        let text = registry::credential(self.token_file.as_ref().unwrap_or(&bootstrap), 1 << 20)?;
        #[derive(Deserialize)]
        struct Credential {
            token: String,
            project: Option<String>,
        }
        let secret = match serde_json::from_str::<Credential>(&text) {
            Ok(b) if b.project.as_ref().map_or(!require_project, |p| self.project.contains_key(p)) => b.token,
            Err(_)
                if !require_project && self.token_file.is_some() && !text.trim_start().starts_with('{') =>
            {
                text.trim().to_owned()
            }
            _ => return Err(denied()),
        };
        if !(32..=16384).contains(&secret.len()) || secret.starts_with("tl_") {
            return Err(invalid("expected a 32 to 16384 byte owner token"));
        }
        let principal = digest("principal", [&secret]);
        let revoked = self.root.join("revoked").join(format!("grant-{principal}"));
        if revoked.try_exists().map_err(runtime)? {
            return Err(invalid("rotate bootstrap credentials after restore"));
        }
        Ok(Bootstrap { principal })
    }

    pub(crate) fn durable(&self) -> bool {
        self.project.values().any(|project| project.durability == "durable")
    }

    pub(crate) fn scope(&self) -> Result<String> {
        let Some((name, project)) = self.project.first_key_value() else {
            return Err(invalid("missing project"));
        };
        if self.project.len() != 1
            || project.org.is_empty()
            || !matches!(project.durability.as_str(), "local" | "durable")
            || name.is_empty()
            || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        {
            return Err(invalid("expected one project with an organization and local or durable storage"));
        }
        if self.durable()
            && (self.postgres.as_ref().is_none_or(|pg| pg.migrate || pg.store.is_none())
                || self.recovery_archive.is_none()
                || self.token_file.is_none()
                || self.tls_cert.is_none()
                || self.tls_key.is_none())
        {
            return Err(invalid(
                "durable hosting requires a replicated store UUID, recovery_archive, external TLS and bootstrap credentials",
            ));
        }
        Ok(digest("authority", [name, &project.org]))
    }
}

impl Authority {
    fn identity(&self) -> String {
        digest("hosted-control", [&self.scope, &self.bootstrap.principal])
    }

    /// Whether a transfer may still count on this token.
    pub(crate) fn transfers(&self, principal: &str, needs: &[Permission]) -> Result<bool> {
        // Every other token already traverses the fenced catalog.
        if principal == self.bootstrap.principal
            && let Some(control) = self.keys.control()
        {
            return control.owns(&self.identity());
        }
        let access = self.keys.access(principal)?;
        Ok(needs.iter().all(|permission| access.has(*permission, None)))
    }

    pub(crate) fn bind(&mut self, control: Control) -> Result<()> {
        control.bind(&self.identity(), || {
            if self.config.postgres.as_ref().is_some_and(|pg| pg.store.is_some()) {
                return Err(invalid("missing PostgreSQL control state"));
            }
            crate::secret::read(&self.config.root)
        })?;
        let keys = Arc::get_mut(&mut self.keys).ok_or_else(|| runtime("this project is already open"))?;
        keys.attach(control);
        self.check()
    }

    pub fn check(&self) -> Result<()> {
        if self.config.durable()
            && let Some(control) = self.keys.control()
        {
            let archive = self.config.recovery_archive.as_ref().ok_or_else(denied)?;
            control.verify_backup(&crate::backup::proof(archive, &self.scope)?)?;
        }
        self.keys.validate()
    }

    pub async fn accept(&self, tcp: TcpStream) -> Result<Option<Accepted>> {
        self.accept_project(tcp, None).await
    }

    pub(crate) async fn accept_project(
        &self,
        tcp: TcpStream,
        hosts: Option<&crate::hosted::Hosts>,
    ) -> Result<Option<Accepted>> {
        tokio::time::timeout(Duration::from_secs(10), self.authenticate(tcp, hosts))
            .await
            .map_err(|_| denied())?
    }

    /// The secrets a run or actor of this principal receives.
    pub(crate) fn secrets(
        &self,
        principal: &str,
        names: &Set<&str>,
    ) -> Result<Arc<Map<String, SecretGrant>>> {
        if names.is_empty() {
            return Ok(Arc::default());
        }
        let access = self.keys.access(principal)?;
        names.iter().try_for_each(|name| access.require(Permission::UseSecret, Some(name)))?;
        self.keys.grants(names)
    }

    async fn authenticate(
        &self,
        tcp: TcpStream,
        hosts: Option<&crate::hosted::Hosts>,
    ) -> Result<Option<Accepted>> {
        tcp.set_nodelay(true).map_err(runtime)?;
        let mut io = self.tls.accept(tcp).await.map_err(|_| denied())?;
        let project = self.config.project.keys().next().unwrap();
        if io.get_ref().1.alpn_protocol() == Some(b"http/1.1") {
            return Ok(Some((Box::new(io), Connection::Http, project.clone(), String::new())));
        }
        let bytes = tl_net::read_control(&mut io).await?;
        let (secret, method, arg, hint): (String, &str, String, Option<&str>) =
            serde_json::from_slice(&bytes).map_err(|_| denied())?;
        let arg = arg.as_str();
        // The routing hint selects an authority. The selected authority must
        // independently authenticate every credential, including join tokens.
        let (auth, project) = match hosts {
            Some(hosts) => {
                let name = hint
                    .or_else(|| (method == "connect").then_some(arg))
                    .or_else(|| (hosts.len() == 1).then_some(project.as_str()))
                    .ok_or_else(denied)?;
                let (name, host) = hosts.get_key_value(name).ok_or_else(denied)?;
                (&*host.auth, name)
            }
            None if hint.is_none_or(|name| name == project) => (self, project),
            _ => return Err(denied()),
        };
        let (id, access) = auth.keys.present(&secret, None)?;
        let connection = match method {
            // A token for workers joins and does nothing else.
            "login" if !access.only(Permission::Workers) => None,
            "connect" if arg == project && !access.only(Permission::Workers) => Some(Connection::Session),
            "join" if access.has(Permission::Workers, None) => Some(Connection::Node),
            _ => return Err(denied()),
        };
        io.write_u8(1).await.map_err(runtime)?;
        io.flush().await.map_err(runtime)?;
        Ok(connection.map(|connection| (Box::new(io) as Socket, connection, project.clone(), id)))
    }
}
