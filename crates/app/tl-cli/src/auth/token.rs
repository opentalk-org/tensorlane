//! `tl auth token`: create, list and revoke tokens of the selected project.
use super::{JOIN_CONTEXT, Login, remote};
use serde_json::{Value, json};
use std::{env, path::Path, time::SystemTime};
use tl_api::{Access, Permission, Reply, Tokens};
use tl_core::{Result, invalid, runtime};

#[derive(clap::Subcommand)]
pub(super) enum Token {
    /// Create a token and print it once.
    Create(Box<Create>),
    /// List the tokens and what each allows.
    Ls,
    /// Stop a token at once, also in streams it has open.
    Revoke {
        /// A token's name or ID.
        token: String,
    },
}

#[derive(clap::Args)]
pub(super) struct Create {
    name: String,
    /// Start from viewer, client, editor, developer, admin or worker.
    #[arg(long, required_unless_present = "allow")]
    preset: Option<String>,
    /// Allow one more thing: PERMISSION, or PERMISSION=NAME for one table, target, actor or secret.
    #[arg(long, value_name = "PERMISSION[=NAME]")]
    allow: Vec<String>,
    /// Only these branches, such as `main` or `exp/*`.
    #[arg(long, value_name = "PATTERN")]
    only_branch: Vec<String>,
    /// Let web pages of this exact origin use it.
    #[arg(long)]
    origin: Vec<String>,
    /// Stop working after a time such as `12h` or `30d`.
    #[arg(long, value_name = "TIME")]
    expires: Option<String>,
    /// `requests_per_s`, `rows`, `bytes` or `upload_bytes_per_min`, as NAME=NUMBER.
    #[arg(long, value_name = "NAME=NUMBER")]
    limit: Vec<String>,
}

fn seconds(text: &str) -> Result<u64> {
    let malformed = || invalid("expected a time such as 90s, 15m, 12h or 30d");
    let (number, unit) = text.split_at_checked(text.len().saturating_sub(1)).ok_or_else(malformed)?;
    let scale = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => return Err(malformed()),
    };
    let number: u64 = number.parse().map_err(|_| malformed())?;
    number.checked_mul(scale).filter(|total| *total > 0).ok_or_else(malformed)
}

impl Create {
    fn request(self) -> Result<Tokens> {
        let mut access = Access {
            origins: self.origin.into_iter().collect(),
            branches: (!self.only_branch.is_empty()).then(|| self.only_branch.into_iter().collect()),
            ..Default::default()
        };
        for allowed in &self.allow {
            let (permission, item) = match allowed.split_once('=') {
                Some((permission, item)) => (permission, Some(item.to_owned())),
                None => (allowed.as_str(), None),
            };
            access.grant(Permission::parse(permission)?, item);
        }
        for limit in &self.limit {
            let (name, value) =
                limit.split_once('=').ok_or_else(|| invalid("expected --limit NAME=NUMBER"))?;
            let value = Some(value.parse().map_err(|_| invalid(format!("{name}: expected a number")))?);
            match name {
                "requests_per_s" => access.limits.requests_per_s = value,
                "rows" => access.limits.rows = value,
                "bytes" => access.limits.bytes = value,
                "upload_bytes_per_min" => access.limits.upload_bytes_per_min = value,
                _ => return Err(invalid(format!("unknown limit {name:?}"))),
            }
        }
        if let Some(text) = self.expires {
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_err(runtime)?;
            access.expires_at_s = Some(now.as_secs().saturating_add(seconds(&text)?));
        }
        Ok(Tokens::Create { name: self.name, preset: self.preset, access: Box::new(access) })
    }
}

/// The project a saved login was made for.
fn project(alias: &str) -> Result<String> {
    let project = remote(alias)?.project;
    let project = project.ok_or_else(|| invalid(format!("add --store {alias}:<project>")))?;
    Ok(format!("{alias}:{project}"))
}

impl Token {
    pub(super) fn run(self, alias: Option<&str>, store: Option<String>, json: bool) -> Result<u8> {
        let store = match (store, alias) {
            (None, Some(alias)) => Some(project(alias)?),
            (store, _) => store,
        };
        let (selected, _, _) = crate::client::selected(store.clone(), None)?;
        let server = selected.to_str().and_then(|store| store.split_once(':')).map(|(alias, _)| alias);
        let request = match self {
            Token::Create(options) => options.request()?,
            Token::Ls => Tokens::List,
            Token::Revoke { token } => Tokens::Revoke { token },
        };
        let revoking = matches!(request, Tokens::Revoke { .. });
        let reply =
            crate::client::local(store, None, |session, _| async move { session.tokens(request).await })?;
        match reply {
            Reply::Token { token, secret } => {
                let record = created(&token, secret, server.map(remote).transpose()?)?;
                crate::tools::emit(|out| writeln!(out, "{record}"))?;
            }
            Reply::Tokens(tokens) if json => {
                crate::tools::emit(|out| writeln!(out, "{}", json!(tokens)))?;
            }
            Reply::Tokens(tokens) => crate::tools::emit(|out| {
                for token in &tokens {
                    let verb = if revoking { "Revoked " } else { "" };
                    writeln!(out, "{verb}{}  {}  {}", token.name, &token.id[..12], summary(&token.access))?;
                }
                Ok(())
            })?,
            _ => return Err(invalid("unexpected tokens response")),
        }
        Ok(0)
    }
}

/// One JSON record: what `tl auth login` and `tl node` read for a server.
fn created(token: &tl_api::Token, secret: String, server: Option<Login>) -> Result<Value> {
    let mut record = match server {
        Some(mut login) => {
            login.token = secret;
            let sealing = env::var_os("TL_JOIN_KEY_FILE").filter(|_| token.access.only(Permission::Workers));
            if let Some(path) = sealing {
                let key = tl_net::load_envelope_key(Path::new(&path))?;
                let bytes = serde_json::to_vec(&login).map_err(runtime)?;
                return Ok(json!({"sealed_join": tl_net::seal_envelope(&key, JOIN_CONTEXT, bytes)?}));
            }
            json!(login)
        }
        None => json!({"token": secret}),
    };
    record["id"] = json!(token.id);
    record["name"] = json!(token.name);
    Ok(record)
}

/// `read  edit=data.tlane:labels  on exp/*  until 1790000000`
fn summary(access: &Access) -> String {
    let mut parts = Vec::new();
    for (permission, items) in &access.allow {
        match items {
            None => parts.push(permission.name().to_owned()),
            Some(items) => parts.extend(items.iter().map(|item| format!("{}={item}", permission.name()))),
        }
    }
    parts.extend(access.branches.iter().flatten().map(|branch| format!("on {branch}")));
    parts.extend(access.origins.iter().map(|origin| format!("from {origin}")));
    parts.extend(access.expires_at_s.map(|at| format!("until {at}")));
    parts.join("  ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(clap::Parser)]
    struct Line {
        #[command(subcommand)]
        token: Token,
    }

    fn request(args: &[&str]) -> Result<Access> {
        let line = Line::try_parse_from([&["tl", "create"], args].concat()).map_err(runtime)?;
        let Token::Create(options) = line.token else { panic!("expected create") };
        let Tokens::Create { access, .. } = options.request()? else { panic!("expected create") };
        Ok(*access)
    }

    #[test]
    fn options_become_one_list_of_permissions() -> Result<()> {
        let access = request(&[
            "ci",
            "--allow",
            "run=nightly",
            "--allow",
            "read=a.tlane:x",
            "--allow",
            "read=a.tlane:y",
            "--only-branch",
            "exp/*",
            "--expires",
            "30d",
            "--limit",
            "rows=20",
        ])?;
        assert_eq!(access.allow[&Permission::Read].as_ref().map(|items| items.len()), Some(2));
        assert!(access.has(Permission::Run, Some("nightly")) && !access.has(Permission::Run, None));
        assert!(access.branch("exp/a").is_ok() && access.branch("main").is_err());
        assert_eq!(access.limits.rows, Some(20));
        assert!(access.expires_at_s.is_some_and(|at| at > 30 * 86_400));
        for wrong in [
            &["ci"][..],
            &["ci", "--allow", "fly"],
            &["ci", "--preset", "viewer", "--expires", "30"],
            &["ci", "--preset", "viewer", "--expires", "é"],
            &["ci", "--preset", "viewer", "--limit", "rows"],
            &["ci", "--preset", "viewer", "--limit", "cats=1"],
        ] {
            assert!(request(wrong).is_err(), "{wrong:?}");
        }
        Ok(())
    }
}
