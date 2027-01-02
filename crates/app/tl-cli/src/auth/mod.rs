//! Saved logins. An alias binds one address, its trust root and the token for it.
use std::{
    fmt, fs,
    io::{self, IsTerminal, Read},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tl_client::Listing;
use tl_core::{Error, Result, invalid, runtime};
use url::{Host, Url};

use crate::{files, output::applied, settings::environment};

mod token;
pub(crate) use token::Token;

/// A token or a login never needs more.
const MAX_CREDENTIAL: u64 = 1 << 20;
/// The folder of saved logins.
const LOGINS: &str = "logins";

#[derive(clap::Args)]
pub struct Auth {
    /// The saved login, `default` unless named.
    #[arg(long)]
    pub name: Option<String>,
    #[command(subcommand)]
    pub action: Action,
}

#[derive(clap::Subcommand)]
pub enum Action {
    /// Save a token for a server, after checking that the server takes it.
    Login(Login),
    /// Forget a saved login. Its token stays valid.
    Logout,
    /// Tokens of the selected project, each with its own list of permissions.
    #[command(subcommand)]
    Token(token::Token),
}

#[derive(clap::Args)]
pub struct Login {
    url: String,
    /// A private file with the token.
    #[arg(long, default_value = "-")]
    token_file: PathBuf,
    /// Trust this certificate, for a server with a private one.
    #[arg(long)]
    ca: Option<PathBuf>,
}

/// Where a server or a project answers, and the credential for it.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Endpoint {
    /// Without a project.
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub token: Option<String>,
    /// A private trust root as PEM or DER.
    #[serde(default)]
    pub ca: Option<Vec<u8>>,
    #[serde(default)]
    pub project: Option<String>,
}

/// Without the token, which must not reach a log.
impl fmt::Debug for Endpoint {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let project = self.project.as_deref().unwrap_or_default();
        write!(out, "Endpoint({}/{project})", self.url)
    }
}

fn denied() -> Error {
    Error::PermissionDenied("there is no usable credential, check tl auth login".into())
}

/// An address that may get a token: over TLS, or on this machine.
fn checked(address: &str) -> Result<String> {
    let url = Url::parse(address).map_err(|_| invalid("invalid server URL"))?;
    let local = match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(name)) => name == "localhost",
        None => false,
    };
    let plain = url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none();
    if !plain || !(url.scheme() == "https" || url.scheme() == "http" && local) {
        return Err(invalid("expected https://host, or http:// for a server on this machine"));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

impl Endpoint {
    /// Read a credential: a bare token, or the record that `tl auth token create` prints. `-` is standard input.
    fn read(file: &Path) -> Result<Self> {
        let bytes = if file == Path::new("-") {
            if io::stdin().is_terminal() {
                return Err(invalid("name a private token file or pipe the token"));
            }
            let mut piped = Vec::new();
            io::stdin().take(MAX_CREDENTIAL + 1).read_to_end(&mut piped).map_err(|_| denied())?;
            piped
        } else {
            files::read_private(file, MAX_CREDENTIAL).map_err(|_| denied())?
        };
        if bytes.len() as u64 > MAX_CREDENTIAL {
            return Err(denied());
        }
        Self::parse(std::str::from_utf8(&bytes).map_err(|_| denied())?.trim())
    }

    fn parse(text: &str) -> Result<Self> {
        let found = match text.starts_with('{') {
            true => serde_json::from_str(text).map_err(|_| denied())?,
            false => Self { token: Some(text.into()), ..Self::default() },
        };
        match &found.token {
            Some(token) if !token.trim().is_empty() => Ok(found),
            _ => Err(denied()),
        }
    }

    /// Never send a token to another server than the one that made it.
    fn bind(mut self, address: &str) -> Result<Self> {
        let address = checked(address)?;
        if !self.url.is_empty() && checked(&self.url)? != address {
            return Err(invalid("the token belongs to another server"));
        }
        self.url = address;
        Ok(self)
    }

    /// Whether this is for the project at `https://host/project`.
    pub fn serves(&self, address: &str) -> Result<bool> {
        let Some(project) = self.project.clone() else { return Ok(false) };
        Ok(project_at(address)? == Some((checked(&self.url)?, project)))
    }

    pub(crate) fn server(&self) -> Result<tl_client::Server> {
        let token = self.token.as_deref().ok_or_else(denied)?;
        tl_client::server(&self.url, &[token], self.ca.as_deref()).map_err(crate::place::fault)
    }

    /// One project of the server. Nothing is asked yet.
    pub(crate) async fn open(&self, project: &str) -> Result<tl_client::Project> {
        self.server()?.project(project).await.map_err(crate::place::fault)
    }
}

/// The credential of a node, from a file or standard input. `server` overrides a missing address.
pub(crate) fn join(file: &Path, server: Option<&str>) -> Result<Endpoint> {
    let mut found = Endpoint::read(file)?;
    let address = match server {
        Some(server) => server.to_owned(),
        None => environment("TL_SERVER")?.unwrap_or_else(|| std::mem::take(&mut found.url)),
    };
    if address.is_empty() {
        return Err(invalid("the credential names no server: add --server"));
    }
    found.bind(&address)
}

fn location(alias: &str) -> Result<PathBuf> {
    Ok(files::private_folder(LOGINS)?.join(file(alias)))
}

fn file(alias: &str) -> String {
    tl_core::digest("alias", [alias])
}

fn from_environment() -> Result<Option<Endpoint>> {
    match (environment("TL_SERVER")?, environment("TL_AUTH_TOKEN")?) {
        (Some(url), Some(token)) => {
            let found = Endpoint { token: Some(token), ..Endpoint::default() };
            found.bind(&url).map(Some)
        }
        // A server alone says where a node joins.
        (None, None) | (Some(_), None) => Ok(None),
        (None, Some(_)) => Err(invalid("set TL_SERVER and TL_AUTH_TOKEN together")),
    }
}

/// An alias that `alias:project` can name. `bucket:<name>` always is a bucket of the settings.
fn usable(alias: &str) -> Result<()> {
    if alias == "bucket" {
        return Err(invalid("no login can be called bucket, which is reserved for [bucket.<name>] profiles"));
    }
    Ok(())
}

/// The saved login called `alias`, unless the environment has another one.
pub(crate) fn remote(alias: &str) -> Result<Endpoint> {
    usable(alias)?;
    match from_environment()? {
        Some(found) => Ok(found),
        None => {
            let missing =
                |_| Error::PermissionDenied(format!("there is no saved login {alias}, use tl auth login"));
            let text = files::read_private(&location(alias)?, MAX_CREDENTIAL).map_err(missing)?;
            serde_json::from_slice(&text).map_err(|_| denied())
        }
    }
}

/// The login called `alias` for one project. One that was made for another project is never used for it.
pub(crate) fn project(alias: &str, project: &str) -> Result<Endpoint> {
    let found = remote(alias)?;
    match found.project.as_deref().filter(|own| *own != project) {
        Some(own) => {
            Err(Error::PermissionDenied(format!("the login {alias} is for the project {own}, not {project}")))
        }
        None => Ok(Endpoint { url: checked(&found.url)?, project: Some(project.to_owned()), ..found }),
    }
}

/// The server and project of `https://host/project`, with or without a slash behind it, or `None` for an address of another kind.
pub(crate) fn project_at(address: &str) -> Result<Option<(String, String)>> {
    let web = |scheme: &str| ["http", "https"].iter().any(|known| scheme.eq_ignore_ascii_case(known));
    let Some((scheme, rest)) = address.split_once("://").filter(|(scheme, _)| web(scheme)) else {
        return Ok(None);
    };
    let (host, project) = rest.split_once('/').unwrap_or((rest, ""));
    let project = project.strip_suffix('/').unwrap_or(project);
    if matches!(project, "" | "." | "..") || project.contains(['/', '\\', '?', '#']) {
        return Err(invalid("expected https://host/project"));
    }
    Ok(Some((checked(&format!("{scheme}://{host}/"))?, project.to_owned())))
}

/// The credential for `https://host/project`, as transfers name another store. The address itself never has one.
/// A login that was made for one project is never used for another, and that of the environment comes first.
pub fn credential(address: &str) -> Result<Option<Endpoint>> {
    let Some((server, project)) = project_at(address)? else { return Ok(None) };
    let named = fitting(from_environment()?.into_iter().collect(), &server, &project);
    Ok(match named {
        Some(found) => Some(found),
        None => fitting(saved(&files::private_folder(LOGINS)?)?, &server, &project),
    })
}

/// Every login in a folder that others may change meanwhile.
fn saved(folder: &Path) -> Result<Vec<Endpoint>> {
    let mut known = Vec::new();
    for entry in fs::read_dir(folder).map_err(runtime)? {
        let entry = entry.map_err(runtime)?;
        let path = entry.path();
        // One that is being saved has an extension.
        if path.extension().is_some() || !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            continue;
        }
        match files::read_private(&path, MAX_CREDENTIAL) {
            // Another file here is no login.
            Ok(bytes) => known.extend(serde_json::from_slice::<Endpoint>(&bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(runtime(error)),
        }
    }
    Ok(known)
}

fn fitting(known: Vec<Endpoint>, server: &str, project: &str) -> Option<Endpoint> {
    let fits = |found: &Endpoint| {
        checked(&found.url).is_ok_and(|url| url == server)
            && found.project.as_ref().is_none_or(|own| own == project)
    };
    // One made for the project comes before one that only fits the server.
    let best = known.into_iter().filter(fits).min_by_key(|found| found.project.is_none())?;
    Some(Endpoint { url: server.to_owned(), project: Some(project.to_owned()), ..best })
}

/// `alias:project` for the project that a login was made for.
pub(crate) fn project_of(alias: &str) -> Result<String> {
    match remote(alias)?.project {
        Some(project) => Ok(format!("{alias}:{project}")),
        None => Err(invalid(format!("the login may use several projects: add --store {alias}:<project>"))),
    }
}

/// Save a login once the server has taken its token.
pub(crate) async fn login(name: Option<&str>, args: Login, json: bool) -> Result<u8> {
    let name = name.unwrap_or("default");
    usable(name)?;
    let mut login = Endpoint::read(&args.token_file)?.bind(&args.url)?;
    if let Some(path) = args.ca {
        let read = files::read(&path, MAX_CREDENTIAL);
        login.ca = Some(read.map_err(|error| invalid(format!("cannot read {}: {error}", path.display())))?);
    }
    let Listing { projects, creates } =
        login.server()?.projects().listing().await.map_err(crate::place::fault)?;
    // A server lists nothing for a token that it does not know, which is no error to it.
    if projects.is_empty() && !creates {
        return Err(Error::PermissionDenied("the token opens no project of this server".into()));
    }
    // One that makes projects is for all of them, however many there are by now.
    if let ([only], None, false) = (projects.as_slice(), &login.project, creates) {
        login.project = only["name"].as_str().map(str::to_owned);
    }
    files::save(&location(name)?, &login)?;
    applied(json)
}

pub(crate) fn logout(name: Option<&str>, json: bool) -> Result<u8> {
    if !files::forget(LOGINS, &file(name.unwrap_or("default")))? {
        return Err(Error::NotFound("there is no such login".into()));
    }
    applied(json)
}

#[cfg(test)]
mod tests;
