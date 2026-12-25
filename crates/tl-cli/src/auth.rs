//! An alias binds one endpoint, its trust roots and the corresponding credential.
use serde::{Deserialize, Serialize};
use std::{
    env, fs,
    io::{IsTerminal, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tl_core::{Error, Result, invalid, runtime};
use tl_net::Socket;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod token;

#[derive(clap::Args)]
pub struct Auth {
    /// The saved login, `default` unless named.
    #[arg(long)]
    name: Option<String>,
    #[command(subcommand)]
    action: Action,
}
#[derive(clap::Subcommand)]
enum Action {
    Login {
        url: String,
        #[arg(long)]
        token_file: Option<PathBuf>,
        #[arg(long)]
        ca: Option<PathBuf>,
    },
    Logout,
    /// Tokens of the selected project, each with its own list of permissions.
    #[command(subcommand)]
    Token(token::Token),
}
fn denied() -> Error {
    Error::PermissionDenied("hosted authentication denied, check login, token and project".into())
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Login {
    #[serde(default)]
    url: String,
    token: String,
    ca: Option<Vec<u8>>,
    ca_pin: Option<String>,
    project: Option<String>,
}

fn location(name: &str) -> Result<PathBuf> {
    let dir = PathBuf::from(env::var_os("HOME").ok_or_else(denied)?).join(".config/tl/logins");
    fs::DirBuilder::new().mode(0o700).recursive(true).create(&dir).map_err(runtime)?;
    let meta = fs::symlink_metadata(&dir).map_err(runtime)?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 || meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(denied());
    }
    Ok(dir.join(tl_core::digest("alias", [name])))
}

const JOIN_CONTEXT: &str = "tensorlane-node-bootstrap-v1";

fn read(file: &Path) -> Result<Login> {
    credential(file, false)
}

fn credential(file: &Path, joining: bool) -> Result<Login> {
    let stream: Box<dyn Read> = if file == Path::new("-") {
        if std::io::stdin().is_terminal() {
            return Err(invalid("provide a private token file or pipe"));
        }
        Box::new(std::io::stdin())
    } else {
        Box::new(fs::File::open(file).map_err(|_| denied())?)
    };
    let mut text = String::new();
    // A JSON byte sequence for a sealed join record can be four times
    // the size of the underlying endpoint, CA bundle and token.
    let limit = if joining { 5 << 20 } else { 1 << 20 };
    stream.take(limit + 1).read_to_string(&mut text).map_err(|_| denied())?;
    if text.len() as u64 > limit || text.trim().is_empty() {
        return Err(denied());
    }
    if joining && let Some(path) = env::var_os("TL_JOIN_KEY_FILE") {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Encrypted {
            sealed_join: Vec<u8>,
        }
        let mut envelope: Encrypted = serde_json::from_str(&text).map_err(|_| denied())?;
        let key = tl_net::load_envelope_key(Path::new(&path))?;
        let bytes = tl_net::open_envelope(&key, JOIN_CONTEXT, &mut envelope.sealed_join)?;
        return serde_json::from_slice(bytes).map_err(|_| denied());
    }
    if text.trim_start().starts_with('{') {
        return serde_json::from_str(&text).map_err(|_| denied());
    }
    Ok(Login { url: String::new(), token: text.trim().into(), ca: None, ca_pin: None, project: None })
}

impl Login {
    fn bind(&mut self, url: &str) -> Result<()> {
        if !self.url.is_empty() && self.url != url {
            return Err(invalid("token belongs to another server"));
        }
        self.url = url.into();
        Ok(())
    }

    async fn request(&self, method: &str, arg: &str) -> Result<Socket> {
        let url = url::Url::parse(&self.url).map_err(|_| invalid("invalid server URL"))?;
        let local = matches!(url.host(),Some(url::Host::Ipv4(ip)) if ip.is_loopback())
            || matches!(url.host(),Some(url::Host::Ipv6(ip)) if ip.is_loopback());
        if !(url.scheme() == "https" || (url.scheme() == "http" && local && self.ca.is_some()))
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(invalid("expected HTTPS endpoint or pinned loopback server"));
        }
        let bytes = serde_json::to_vec(&(&self.token, method, arg, &self.project)).map_err(runtime)?;
        tokio::time::timeout(Duration::from_secs(10), async {
            let host = url.host_str().ok_or_else(denied)?.trim_matches(['[', ']']);
            let mut socket = tl_net::dial(
                host.into(),
                url.port_or_known_default().ok_or_else(denied)?,
                self.ca.as_deref(),
                self.ca_pin.as_deref(),
            )
            .await?;
            tl_net::write_control(&mut socket, &bytes).await?;
            socket.flush().await.map_err(runtime)?;
            if socket.read_u8().await.map_err(|_| denied())? != 1 {
                return Err(denied());
            }
            Ok(socket)
        })
        .await
        .map_err(|_| runtime("server authentication timed out"))?
    }
}

pub async fn join(file: &Path, server: Option<&str>) -> Result<Socket> {
    NodeJoin::read(file, server)?.connect().await
}

/// A node's join credential, read once. A node rejoins with it after the
/// host fences its session, so a piped token file is never read twice.
pub struct NodeJoin(Login);

impl NodeJoin {
    pub fn read(file: &Path, server: Option<&str>) -> Result<Self> {
        let mut login = credential(file, true)?;
        if let Some(url) = server {
            login.bind(url)?;
        }
        Ok(Self(login))
    }

    pub async fn connect(&self) -> Result<Socket> {
        self.0.request("join", "").await
    }
}

pub(crate) async fn connect(alias: &str, project: &str) -> Result<Socket> {
    remote(alias)?.request("connect", project).await
}

pub(crate) fn remote(alias: &str) -> Result<Login> {
    Ok(match (env::var("TL_SERVER").ok(), env::var("TL_AUTH_TOKEN").ok()) {
        (Some(url), Some(token)) => Login { url, token, ca: None, ca_pin: None, project: None },
        (None, None) => read(&location(alias)?)?,
        _ => return Err(invalid("set TL_SERVER and TL_AUTH_TOKEN together")),
    })
}

/// The address, token and private trust root of a saved login.
pub(crate) fn endpoint(alias: &str) -> Result<(String, String, Option<Vec<u8>>)> {
    let login = remote(alias)?;
    Ok((login.url.trim_end_matches('/').into(), login.token, login.ca))
}

impl Auth {
    pub(crate) fn run(self, json: bool, store: Option<String>) -> Result<u8> {
        let path = location(self.name.as_deref().unwrap_or("default"))?;
        match self.action {
            Action::Token(token) => return token.run(self.name.as_deref(), store, json),
            Action::Login { url, token_file, ca } => {
                let mut login = read(token_file.as_deref().unwrap_or(Path::new("-")))?;
                login.bind(&url)?;
                if let Some(path) = ca {
                    login.ca = Some(fs::read(path).map_err(runtime)?);
                }
                if login.ca_pin.is_none()
                    && let Some(data) = &login.ca
                {
                    login.ca_pin = tl_net::ca_pin(data)?;
                }
                crate::block_on(login.request("login", ""))?;
                let temp = path.with_extension(std::process::id().to_string());
                let mut file = fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .mode(0o600)
                    .open(&temp)
                    .map_err(runtime)?;
                serde_json::to_writer(&mut file, &login).map_err(runtime)?;
                file.sync_all().and_then(|_| fs::rename(temp, path)).map_err(runtime)?;
            }
            Action::Logout => fs::remove_file(path).map_err(runtime)?,
        }
        if json {
            crate::tools::emit(|out| writeln!(out, "{{\"applied\":true}}"))?;
        }
        Ok(0)
    }
}
