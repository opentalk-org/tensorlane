//! The projects of a server.
use serde_json::Value;
use tl_core::{Result, invalid};

use crate::{auth, output, place::fault};

#[derive(clap::Subcommand)]
pub enum ProjectCommand {
    /// List the projects that a saved login opens.
    Ls {
        #[arg(default_value = "default")]
        login: String,
    },
    /// Make a project on the server of a saved login. Its token has to be for the whole server.
    Create {
        /// The login and the new name, as in `default:audio`.
        #[arg(value_name = "LOGIN:NAME")]
        project: String,
        /// One of the buckets of the server, if not its usual place for new projects.
        #[arg(long)]
        bucket: Option<String>,
    },
}

impl ProjectCommand {
    pub(crate) async fn run(self, json: bool) -> Result<u8> {
        match self {
            Self::Ls { login } => {
                let listed = auth::remote(&login)?.server()?.projects().await.map_err(fault)?;
                output::listing(json, &listed, line)
            }
            Self::Create { project, bucket } => {
                let named =
                    project.split_once(':').filter(|(login, name)| !login.is_empty() && !name.is_empty());
                let (login, name) = named.ok_or_else(|| invalid("expected <login>:<name>"))?;
                let server = auth::remote(login)?.server()?;
                let made = server.create_project(name, bucket.as_deref()).await.map_err(fault)?;
                output::either(json, &made, format!("{login}:{}", made.name))
            }
        }
    }
}

fn line(project: &Value) -> String {
    let [name, state] = ["name", "state"].map(|field| project[field].as_str().unwrap_or_default());
    match project["overview"]["error"].as_str() {
        Some(error) => format!("{name}  {state}: {error}"),
        None => format!("{name}  {state}"),
    }
}
