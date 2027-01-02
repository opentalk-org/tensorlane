//! Shares, transfers and the move of refs. `tl-api` has no operations for them, so they have routes of their
//! own: `POST /v1/<project>/<command>`.
use bytes::Bytes;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use tl_api::Permission;
use tl_core::{Error, Result, invalid};
use tl_engine::{Engine, RefsBackend, ShareRequest, TransferOutcome, TransferRequest};
use tl_run::Caller;

use super::Task;
use crate::auth::Ask;
use crate::http::{Answer, record};
use crate::sealing::{hex, random};

/// A transfer names an address, which the server then contacts, so it needs a token without limits.
pub(super) fn needs(command: &str) -> Option<&'static [Permission]> {
    Some(match command {
        "share" => &[Permission::Read, Permission::Storage],
        "revoke_share" => &[Permission::Storage],
        "fetch" | "pull" | "push" | "migrate_refs" => &Permission::ALL,
        _ => return None,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Share {
    /// Chosen by the server if absent.
    #[serde(default)]
    share_id: Option<String>,
    /// A branch, a tag or a commit.
    at: String,
    table: String,
    /// All, if empty.
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    filter: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revoke {
    share_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    remote: String,
    url: String,
    branch: String,
    #[serde(default)]
    slice: Option<String>,
    /// All, if empty.
    #[serde(default)]
    tables: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Migrate {
    to: String,
}

fn parse<T: DeserializeOwned>(command: &str, body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).map_err(|error| invalid(format!("{command}: {error}")))
}

/// The files and bucket keys of a server belong to whoever runs it. An address that only they open could be the
/// store of a project that the sender may not read, so others name addresses that are open by themselves.
fn reachable(hosted: bool, url: &str) -> Result<()> {
    let https = url.get(..8).is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"));
    if hosted && !https {
        let message = "a hosted project has no login for other stores, fetch into a local store instead";
        return Err(Error::PermissionDenied(message.into()));
    }
    Ok(())
}

async fn transfer(
    engine: &dyn Engine,
    caller: &Caller,
    command: &str,
    ask: Transfer,
) -> Result<TransferOutcome> {
    let request = TransferRequest {
        remote: ask.remote,
        remote_url: ask.url,
        branch: ask.branch,
        slice_sql: ask.slice,
        tables: ask.tables,
    };
    match command {
        "fetch" => engine.fetch(caller, request).await,
        "pull" => engine.pull(caller, request).await,
        _ => engine.push(caller, request).await,
    }
}

impl Task {
    pub async fn command(self, command: &str, body: &Bytes) -> Result<Answer> {
        let needs = needs(command).ok_or_else(|| Error::NotFound(format!("no such route: {command}")))?;
        let mut caller = self.entry.allow(&Ask::Whole(needs))?;
        caller.once = self.key.as_ref().map(|key| self.once(&caller, key, command, body));
        let (project, by) = (self.entry.project.clone(), caller.clone());
        let done = |name: &str, value: serde_json::Value| Ok(record(name, &value)?.into());
        match command {
            "share" => {
                let ask: Share = parse(command, body)?;
                let share_id = ask.share_id.map_or_else(|| random::<16>().map(|id| hex(&id)), Ok)?;
                let request = ShareRequest {
                    share_id,
                    reference: ask.at,
                    table: ask.table,
                    columns: ask.columns,
                    filter_sql: ask.filter,
                };
                let work = async move {
                    Ok(record("Share", &project.engine.share(&caller, request).await?)?.into())
                };
                self.change(&by, work).await
            }
            "revoke_share" => {
                let ask: Revoke = parse(command, body)?;
                let work = async move {
                    done("Revoked", project.engine.revoke_share(&caller, &ask.share_id).await?.into())
                };
                self.change(&by, work).await
            }
            "migrate_refs" => {
                let to = match parse::<Migrate>(command, body)?.to.as_str() {
                    "object" => RefsBackend::Object,
                    "postgres" => RefsBackend::Postgres,
                    other => return Err(invalid(format!("expected object or postgres, not {other}"))),
                };
                let name = |backend| if backend == RefsBackend::Object { "object" } else { "postgres" };
                let work = async move {
                    let moved = project.engine.migrate_refs(&caller, to).await?;
                    let value = json!({"from": name(moved.from), "to": name(moved.to),
                        "refs_copied": moved.refs_copied, "commits_mirrored": moved.commits_mirrored});
                    done("Migrated", value)
                };
                self.change(&by, work).await
            }
            _ => {
                let (ask, command) = (parse::<Transfer>(command, body)?, command.to_owned());
                reachable(project.hosted, &ask.url)?;
                if command == "pull" {
                    caller = self.bound(&caller, &ask.branch).await?;
                }
                let work = async move {
                    let moved = transfer(&*project.engine, &caller, &command, ask).await?;
                    let value = json!({"origin": moved.origin, "commit": moved.commit, "git": moved.git,
                        "objects_copied": moved.objects_copied});
                    done("Transferred", value)
                };
                self.change(&by, work).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hosted_project_opens_no_store_with_the_logins_of_its_server() {
        for url in [
            "file:///srv/other",
            "bucket://a",
            "s3://b/p",
            "r2://b/p",
            "gs://b",
            "http://a",
            " https://a",
            "/srv",
            "",
        ] {
            assert!(matches!(reachable(true, url), Err(Error::PermissionDenied(_))), "{url}");
            assert!(reachable(false, url).is_ok(), "{url}");
        }
        assert!(reachable(true, "HTTPS://a/v1/b").is_ok());
    }
}
