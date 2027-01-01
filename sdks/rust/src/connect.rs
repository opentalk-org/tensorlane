//! Where a project is.
use crate::{
    Project,
    error::{Error, Kind, Result},
    wire::{Place, Wire},
};
use reqwest::{Certificate, Client};
use rustix::fs::{Access, access};
use serde::Deserialize;
use std::{
    env::{home_dir, split_paths, var_os},
    ffi::OsStr,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tl_run::CommitId;

/// How to open a project. `TL_TOKEN`, `TL_PROJECT` and `TL_BRANCH` are defaults.
#[derive(Clone)]
pub struct Connect {
    address: String,
    token: Option<String>,
    project: Option<String>,
    branch: Option<String>,
    commit: Option<CommitId>,
    ca: Option<Vec<u8>>,
}

pub(crate) fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// `address` is a folder, `https://host/project`, `cluster:project` of a saved
/// login or `unix:/path/api.sock`. An empty one takes `TL_URL`, which an app
/// has, or else this folder.
pub fn connect(address: impl Into<String>) -> Connect {
    let address = Some(address.into()).filter(|address| !address.is_empty()).or_else(|| env("TL_URL"));
    let (token, project, branch) = (env("TL_TOKEN"), env("TL_PROJECT"), env("TL_BRANCH"));
    Connect { address: address.unwrap_or_else(|| ".".into()), token, project, branch, commit: None, ca: None }
}

impl Connect {
    pub fn token(self, token: impl Into<String>) -> Self {
        Connect { token: Some(token.into()), ..self }
    }
    /// Which project of a `unix:` address or of a server without one in its address.
    pub fn project(self, project: impl Into<String>) -> Self {
        Connect { project: Some(project.into()), ..self }
    }
    /// The branch of every call without another.
    pub fn branch(self, branch: impl Into<String>) -> Self {
        Connect { branch: Some(branch.into()), ..self }
    }
    /// The version every read without another uses.
    pub fn commit(self, commit: impl Into<CommitId>) -> Self {
        Connect { commit: Some(commit.into()), ..self }
    }
    /// A private trust root as PEM or DER.
    pub fn ca(self, ca: impl Into<Vec<u8>>) -> Self {
        Connect { ca: Some(ca.into()), ..self }
    }
    /// Find the project, and start its owner when it is local and none runs.
    pub async fn open(self) -> Result<Project> {
        let (branch, commit) = (self.branch.clone(), self.commit.clone());
        let wire = Wire::new(move || Box::pin(self.clone().find()));
        wire.place().await?;
        Ok(Project { wire: Arc::new(wire), branch, commit })
    }

    async fn find(self) -> Result<Place> {
        let Connect { address, token, project, branch, ca, .. } = self;
        if address.starts_with("unix:") || address.starts_with("http://") || address.starts_with("https://") {
            return place(&address, project, token, ca.as_deref(), branch);
        }
        let login = address.split_once(':').is_some_and(|(_, rest)| !rest.contains('/'));
        let failed = |why: String| Error::new(Kind::Execution, format!("could not reach {address}: {why}"));
        let absent =
            |error: io::Error| failed(format!("{error}. Install tl, or connect to an https address"));
        let mut command = tokio::process::Command::new(binary().map_err(absent)?);
        command.arg("--json").kill_on_drop(true);
        if login {
            command.args(["--store", &address]);
        } else {
            command.current_dir(&address);
        }
        if let Some(branch) = &branch {
            command.args(["--branch", branch]);
        }
        let done = command.arg("api").output().await.map_err(absent)?;
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Said {
            Found { url: String, project: String, token: Option<String>, ca: Option<Ca>, branch: String },
            Error { error: String },
        }
        /// As a login keeps it, PEM or DER bytes.
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Ca {
            Text(String),
            Bytes(Vec<u8>),
        }
        match serde_json::from_slice(&done.stdout) {
            Ok(Said::Found { url, project, token: saved, ca, branch }) => {
                let ca = ca.map(|ca| match ca {
                    Ca::Text(text) => text.into_bytes(),
                    Ca::Bytes(bytes) => bytes,
                });
                place(&url, Some(project), token.or(saved), ca.as_deref(), Some(branch))
            }
            Ok(Said::Error { error }) => Err(failed(error)),
            Err(_) => Err(failed(String::from_utf8_lossy(&done.stderr).trim().to_owned())),
        }
    }
}

/// `TL_BIN`, else the first `tl` on `PATH` or where the installer and Cargo put it.
fn binary() -> io::Result<PathBuf> {
    let named = var_os("TL_BIN").filter(|name| !name.is_empty());
    located(named.as_deref(), &var_os("PATH").unwrap_or_default(), home_dir().as_deref())
}

/// `tl` starts in the folder of the project, which must not supply it: nothing here is relative to that folder.
fn located(named: Option<&OsStr>, path: &OsStr, home: Option<&Path>) -> io::Result<PathBuf> {
    if let Some(named) = named.map(Path::new)
        && named.parent() != Some(Path::new(""))
    {
        return std::path::absolute(named);
    }
    let home = home.filter(|_| named.is_none());
    let own = [".local/bin", ".cargo/bin"].into_iter().filter_map(|dir| Some(home?.join(dir)));
    let name = named.unwrap_or(OsStr::new("tl"));
    let places = split_paths(path).chain(own).filter(|dir| dir.is_absolute()).map(|dir| dir.join(name));
    let runs = |file: &PathBuf| file.is_file() && access(file, Access::EXEC_OK).is_ok();
    let missing = || io::Error::new(io::ErrorKind::NotFound, format!("there is no {}", name.display()));
    places.into_iter().find(runs).ok_or_else(missing)
}

fn place(
    address: &str,
    project: Option<String>,
    token: Option<String>,
    ca: Option<&[u8]>,
    branch: Option<String>,
) -> Result<Place> {
    let unknown =
        || Error::new(Kind::Definition, format!("which project? expected {address}/<project> or project()"));
    if let Some(path) = address.strip_prefix("unix:") {
        let http = Client::builder().unix_socket(PathBuf::from(path)).build().map_err(refused)?;
        return Place::new(http, None, project.ok_or_else(unknown)?, token, branch);
    }
    let address = trimmed(address);
    let (url, project) = match project {
        Some(project) => (address, project),
        None => {
            let (url, project) =
                address.rsplit_once('/').filter(|(url, _)| !url.ends_with(":/")).ok_or_else(unknown)?;
            (url.to_owned(), decoded(project))
        }
    };
    Place::new(client(ca)?, Some(url), project, token, branch)
}

pub(crate) fn trimmed(address: &str) -> String {
    address.trim_end_matches('/').to_owned()
}

fn decoded(text: &str) -> String {
    let (mut bytes, mut rest) = (Vec::new(), text.as_bytes());
    while let [first, after @ ..] = rest {
        let hex = (*first == b'%').then(|| std::str::from_utf8(after.get(..2)?).ok()).flatten();
        match hex.and_then(|hex| u8::from_str_radix(hex, 16).ok()) {
            Some(byte) => (bytes.push(byte), rest = &after[2..]).1,
            None => (bytes.push(*first), rest = after).1,
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

fn refused(error: reqwest::Error) -> Error {
    Error::new(Kind::Definition, error.to_string())
}

pub(crate) fn client(ca: Option<&[u8]>) -> Result<Client> {
    let mut builder = Client::builder().connect_timeout(Duration::from_secs(30));
    if let Some(ca) = ca {
        let der = !ca.starts_with(b"-----");
        let ca =
            if der { Certificate::from_der(ca).map(|ca| vec![ca]) } else { Certificate::from_pem_bundle(ca) };
        for ca in ca.map_err(refused)? {
            builder = builder.add_root_certificate(ca);
        }
    }
    builder.build().map_err(refused)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{MetadataExt, PermissionsExt},
    };

    #[test]
    fn tl_is_found_on_the_path_before_the_home() {
        let root = std::env::temp_dir().join(format!("tl-client-{}", uuid::Uuid::new_v4()));
        let (path, home) = (root.join("path"), root.join("home"));
        let places = [path.clone(), home.join(".local/bin"), home.join(".cargo/bin")];
        let allow = |dir: &Path, mode| {
            fs::set_permissions(dir.join("tl"), fs::Permissions::from_mode(mode)).unwrap();
        };
        for dir in &places {
            fs::create_dir_all(dir).unwrap();
            fs::write(dir.join("tl"), "").unwrap();
        }
        let found = || located(None, path.as_os_str(), Some(&home)).ok();
        assert_eq!(found(), None, "none may run");
        for dir in places.iter().rev() {
            allow(dir, 0o755);
            assert_eq!(found(), Some(dir.join("tl")));
        }
        if root.metadata().unwrap().uid() != 0 {
            allow(&path, 0o611);
            assert_eq!(found(), Some(places[1].join("tl")), "others may run the first, this account may not");
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_project_never_supplies_tl() {
        let here = std::env::current_dir().unwrap();
        let named = |name| located(Some(OsStr::new(name)), OsStr::new(".:bin:"), Some(Path::new("/")));
        assert_eq!(named("./tl").unwrap(), here.join("tl"));
        assert_eq!(named("build/tl").unwrap(), here.join("build/tl"));
        assert_eq!(named("/opt/tl").unwrap(), Path::new("/opt/tl"));
        assert_eq!(named("tl").unwrap_err().kind(), io::ErrorKind::NotFound);
        // The tests run in the folder of this file's package.
        let relative = located(Some(OsStr::new("connect.rs")), OsStr::new("src"), None);
        assert_eq!(relative.unwrap_err().kind(), io::ErrorKind::NotFound);
    }
}
