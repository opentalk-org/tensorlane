//! Where a project is.
use crate::{
    Project,
    error::{Error, Kind, Result},
    wire::{Place, Wire},
};
use reqwest::{Certificate, Client};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc, time::Duration};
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

fn env(name: &str) -> Option<String> {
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
        let mut command = tokio::process::Command::new(env("TL_BIN").unwrap_or_else(|| "tl".into()));
        command.arg("--json").kill_on_drop(true);
        if login {
            command.args(["--store", &address]);
        } else {
            command.current_dir(&address);
        }
        if let Some(branch) = &branch {
            command.args(["--branch", branch]);
        }
        let failed = |why: String| Error::new(Kind::Execution, format!("could not reach {address}: {why}"));
        let done = command.arg("api").output().await;
        let done =
            done.map_err(|error| failed(format!("{error}. Install tl, or connect to an https address")))?;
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
        return Ok(Place { http, url: None, project: project.ok_or_else(unknown)?, token, branch });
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
    Ok(Place { http: client(ca)?, url: Some(url), project, token, branch })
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
