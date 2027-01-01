//! `tl auth token`: create, list and revoke tokens of the selected project.
use std::time::SystemTime;

use serde_json::json;
use tl_api::{Access, Permission, Reply, Tokens};
use tl_core::{Result, invalid, runtime};

use super::Endpoint;
use crate::{
    output::{either, emit, listing},
    place::Place,
    settings::{Location, Selected},
};

#[derive(clap::Subcommand)]
pub enum Token {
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
pub struct Create {
    /// Its name. Otherwise that of the preset, or of the first thing it allows.
    #[arg(required_unless_present_any = ["preset", "allow"])]
    name: Option<String>,
    /// Start from viewer, client, editor, developer, admin or worker. A `node` is a worker.
    #[arg(long, visible_alias = "role", required_unless_present = "allow")]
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
        let preset = self.preset.map(|preset| if preset == "node" { "worker".into() } else { preset });
        let first =
            self.allow.first().map(|allowed| allowed.split('=').next().unwrap_or_default().to_owned());
        let name = self.name.or_else(|| preset.clone()).or(first).ok_or_else(|| invalid("name the token"))?;
        Ok(Tokens::Create { name, preset, access: Box::new(access) })
    }
}

impl Token {
    pub(crate) async fn run(self, place: &dyn Place, selected: &Selected, json: bool) -> Result<u8> {
        let request = match self {
            Token::Create(options) => options.request()?,
            Token::Ls => Tokens::List,
            Token::Revoke { token } => Tokens::Revoke { token },
        };
        match place.tokens(request).await? {
            Reply::Token { token, secret } => {
                // What `tl auth login` and `tl node` read. It says where the token is good for.
                let server = match &selected.location {
                    Location::Remote { alias, project } => {
                        Endpoint { project: Some(project.clone()), ..super::remote(alias)? }
                    }
                    Location::Local(_) | Location::Bucket(_) => Endpoint::default(),
                };
                let endpoint = Endpoint { token: Some(secret), ..server };
                let mut record = json!(endpoint);
                record["id"] = json!(token.id);
                record["name"] = json!(token.name);
                emit(|out| writeln!(out, "{record}"))?;
            }
            Reply::Tokens(tokens) => {
                return listing(json, &tokens, |token| {
                    let id = token.id.get(..12).unwrap_or(&token.id);
                    format!("{}  {id}  {}", token.name, summary(&token.access))
                });
            }
            Reply::Done => return either(json, &json!({ "revoked": true }), "Revoked"),
            _ => return Err(invalid("unexpected tokens response")),
        }
        Ok(0)
    }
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
        let node = Line::try_parse_from(["tl", "create", "--role", "node"]).map_err(runtime)?;
        let Token::Create(options) = node.token else { panic!("expected create") };
        assert!(matches!(options.request()?, Tokens::Create { name, preset: Some(preset), .. }
            if name == "worker" && preset == "worker"));
        let read =
            Line::try_parse_from(["tl", "create", "--allow", "read=file.tlane:table"]).map_err(runtime)?;
        let Token::Create(options) = read.token else { panic!("expected create") };
        assert!(matches!(options.request()?, Tokens::Create { name, preset: None, access }
            if name == "read" && access.has(Permission::Read, Some("file.tlane:table"))));
        for wrong in [
            &["ci"][..],
            &[],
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
