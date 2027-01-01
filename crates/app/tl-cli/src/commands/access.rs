//! Secrets of a project, and where the SDKs reach it.
use std::{
    io::{IsTerminal, Read},
    sync::Arc,
};

use serde_json::json;
use tl_api::Secrets;
use tl_core::{Result, invalid};

use crate::{
    LocalHost,
    output::{applied, either, listing},
    place::Place,
    settings::{Location, Selected},
};

const MAX_SECRET: u64 = 16 << 10;

#[derive(clap::Subcommand)]
pub enum Secret {
    /// Set a secret to what standard input holds, with every newline.
    Set { name: String },
    /// List the names.
    Ls,
    /// Remove a secret.
    Rm { name: String },
}

impl Secret {
    pub(crate) fn request(self) -> Result<Secrets> {
        Ok(match self {
            Self::Set { name } => {
                let input = std::io::stdin();
                if input.is_terminal() {
                    return Err(invalid("pipe a secret on stdin to avoid terminal echo"));
                }
                let mut value = String::new();
                let read = input.take(MAX_SECRET + 1).read_to_string(&mut value);
                read.map_err(|_| invalid("expected UTF-8 secret"))?;
                if value.len() as u64 > MAX_SECRET {
                    return Err(invalid("secret exceeds 16 KiB"));
                }
                Secrets::Set { name, value }
            }
            Self::Rm { name } => Secrets::Remove { name },
            Self::Ls => Secrets::List,
        })
    }
}

pub(crate) async fn secret(place: &dyn Place, request: Secrets, json: bool) -> Result<u8> {
    match place.secrets(request).await? {
        Some(names) => listing(json, &names, String::clone),
        None => applied(json),
    }
}

/// The one command that prints a token on purpose: `tl_client::connect` reads it.
pub(crate) async fn api(selected: &Selected, host: &Arc<dyn LocalHost>) -> Result<u8> {
    let (endpoint, project) = match &selected.location {
        Location::Remote { alias, project } => (crate::auth::remote(alias)?, project.clone()),
        Location::Local(_) | Location::Bucket(_) => {
            let local = selected.local("tl api")?;
            let endpoint = host.endpoint(&local).await?;
            let project = endpoint.project.clone().unwrap_or(local.name);
            (endpoint, project)
        }
    };
    let mut found = json!({ "url": endpoint.url, "project": project, "branch": selected.branch() });
    if let Some(token) = endpoint.token {
        found["token"] = json!(token);
    }
    if let Some(ca) = endpoint.ca {
        found["ca"] = json!(ca);
    }
    either(true, &found, "")
}
