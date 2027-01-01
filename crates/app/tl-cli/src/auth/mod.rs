//! Saved logins. An alias binds one address, its trust root and the token for it.
use std::{
    fmt, fs,
    io::{self, IsTerminal, Read},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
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

/// The server and project of `https://host/project`, with or without a slash behind it, or `None` for an address of another kind.
pub(crate) fn project_at(address: &str) -> Result<Option<(String, String)>> {
    let Some((scheme @ ("http" | "https"), rest)) = address.split_once("://") else { return Ok(None) };
    let (host, project) = rest.split_once('/').unwrap_or((rest, ""));
    let project = project.strip_suffix('/').unwrap_or(project);
    if matches!(project, "" | "." | "..") || project.contains(['/', '\\', '?', '#']) {
        return Err(invalid("expected https://host/project"));
    }
    Ok(Some((checked(&format!("{scheme}://{host}/"))?, project.to_owned())))
}

/// The credential for `https://host/project`, as transfers name another store. The address itself never has one.
/// A login that was made for one project is never used for another.
pub fn credential(address: &str) -> Result<Option<Endpoint>> {
    let Some((server, project)) = project_at(address)? else { return Ok(None) };
    let mut known: Vec<Endpoint> = from_environment()?.into_iter().collect();
    known.extend(saved(&files::private_folder(LOGINS)?)?);
    Ok(fitting(known, server, project))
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

fn fitting(known: Vec<Endpoint>, server: String, project: String) -> Option<Endpoint> {
    let fits = |found: &Endpoint| {
        checked(&found.url).is_ok_and(|url| url == server)
            && found.project.as_ref().is_none_or(|own| *own == project)
    };
    // One made for the project comes before one that only fits the server.
    let best = known.into_iter().filter(fits).min_by_key(|found| found.project.is_none())?;
    Some(Endpoint { url: server, project: Some(project), ..best })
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
    let projects = login.server()?.projects().await.map_err(crate::place::fault)?;
    // A server lists nothing for a token that it does not know, which is no error to it.
    if projects.is_empty() {
        return Err(Error::PermissionDenied("the token opens no project of this server".into()));
    }
    if let ([only], None) = (projects.as_slice(), &login.project) {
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

#[test]
fn tokens_only_go_over_tls_or_to_this_machine() {
    for good in
        ["https://tl.example.com", "https://tl.example.com:8443/", "http://127.0.0.1:7750", "http://[::1]:1"]
    {
        assert_eq!(checked(good).unwrap(), good.trim_end_matches('/'));
    }
    for bad in [
        "http://tl.example.com",
        "https://a@host",
        "https://host/project",
        "https://host?x=1",
        "host",
        "ftp://h",
    ] {
        assert!(checked(bad).is_err(), "{bad}");
    }
    let of = |url: &str| Endpoint { url: url.into(), token: Some("secret".into()), ..Endpoint::default() };
    assert!(of("https://a").bind("https://a/").is_ok());
    assert!(of("https://a").bind("https://b").is_err());
    assert!(!format!("{:?}", of("https://a")).contains("secret"));
}

#[test]
fn a_credential_without_a_token_is_refused() {
    let token = |text: &str| Endpoint::parse(text).map(|found| found.token.unwrap_or_default());
    assert_eq!(token("tl_abc").unwrap(), "tl_abc");
    assert_eq!(token(r#"{"token":"tl_abc","url":"https://a"}"#).unwrap(), "tl_abc");
    for bad in ["", "{", "{}", r#"{"token":null}"#, r#"{"token":""}"#, r#"{"url":"https://a","token":" "}"#] {
        assert!(matches!(token(bad), Err(Error::PermissionDenied(_))), "{bad}");
    }
}

#[test]
fn no_login_gets_in_the_way_of_a_bucket() {
    for refused in [remote("bucket").map(drop), project_of("bucket").map(drop)] {
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("reserved for [bucket.<name>]"), "{refused}");
    }
}

#[test]
fn an_address_names_exactly_one_project() {
    let found = |address: &str| project_at(address).unwrap();
    assert_eq!(found("https://a:8443/audio"), Some(("https://a:8443".into(), "audio".into())));
    assert_eq!(found("https://a:8443/audio/"), found("https://a:8443/audio"));
    assert_eq!((found("s3://bucket/a/b"), found("cluster:audio")), (None, None));
    for bad in [
        "https://a",
        "https://a/",
        "https://a//",
        "https://a/audio//",
        "https://a/audio/x",
        "https://a//audio",
        "https://a/x/../audio",
        "https://a/audio?x=1",
        "https://a/audio#x",
        "https://me@a/audio",
        "http://example.com/audio",
    ] {
        assert!(project_at(bad).is_err(), "{bad}");
    }
}

#[test]
fn a_login_for_one_project_is_never_used_for_another() {
    let dir = tempfile::tempdir().unwrap();
    let login = |file: &str, project: Option<&str>, token: &str| {
        let (url, project) = ("https://tl.example.com".to_owned(), project.map(str::to_owned));
        let endpoint = Endpoint { url, token: Some(token.into()), ca: None, project };
        files::save(&dir.path().join(file), &endpoint).unwrap();
    };
    let token = |project: &str| {
        let (server, project) = project_at(&format!("https://tl.example.com/{project}")).unwrap().unwrap();
        let found = fitting(saved(dir.path()).unwrap(), server, project.clone())?;
        assert_eq!(found.project, Some(project));
        found.token
    };
    login("a", Some("projA"), "for-a");
    assert_eq!((token("projA").as_deref(), token("projB")), (Some("for-a"), None));
    login("any", None, "for-any");
    assert_eq!((token("projA").as_deref(), token("projB").as_deref()), (Some("for-a"), Some("for-any")));

    // What is no login does not get in the way.
    login("b.0123.part", Some("projB"), "half");
    fs::create_dir(dir.path().join("folder")).unwrap();
    fs::write(dir.path().join("note"), "text").unwrap();
    std::os::unix::fs::symlink("gone", dir.path().join("link")).unwrap();
    assert_eq!(token("projB").as_deref(), Some("for-any"));
}
