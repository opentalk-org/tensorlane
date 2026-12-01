//! Tokens and grants. A token is a catalog row (`fleet::Token`) holding the SHA-256 of its secret;
//! the client presents `<id>.<secret>`. `open` turns a live token into a `Grant`, and `authorize`
//! decides each access from the grant alone:
//!
//! - owner tokens may do anything;
//! - client tokens act inside their organization (no organization: every one): SQL, jobs, blobs
//!   and actors, plus reads of tables shared with their organization or `public`; they write a
//!   table only when no other token owns it;
//! - node tokens run work of their organization (no organization: every one) on the hosts they
//!   list, limited to the ops and variables of their policy, and fetch blobs for it.
//!
//! A TLS certificate names the token it was issued to, so it is refused under any other token.

use fg_model::fleet::Token;
use fg_model::rpc::TokenKind;
use fg_model::{Error, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// What a token may do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grant {
    /// The token id.
    pub id: String,
    pub kind: TokenKind,
    pub org: Option<String>,
    /// Host patterns (`*` matches any run of characters) a node token may serve from.
    pub hosts: Vec<String>,
    /// A node policy: JSON `{"ops": [name or name@op_key, …], "env": [variable, …]}`.
    pub policy: Option<String>,
}

/// One access a request makes; `org` is the organization owning the resource.
#[derive(Clone, Copy, Debug)]
pub enum Access<'a> {
    /// A new link: `cert` is the token id its certificate names, `host` the peer's host.
    Connect {
        cert: Option<&'a str>,
        host: &'a str,
    },
    /// SQL, history and job listings over a project; `shared` lists who the table is shared with.
    Sql {
        org: &'a str,
        shared: &'a [String],
    },
    Job {
        org: &'a str,
    },
    Blob {
        org: &'a str,
        shared: &'a [String],
    },
    Actor {
        org: &'a str,
    },
    /// A write or edit of a table owned by token or organization `owner`.
    Write {
        org: &'a str,
        owner: Option<&'a str>,
    },
    /// A node running op `op` for `org`.
    Run {
        org: &'a str,
        op: &'a str,
    },
    /// Tokens, stores, secrets and the fleet.
    Admin,
}

#[derive(Deserialize, Default)]
struct Policy {
    #[serde(default)]
    ops: Option<Vec<String>>,
    #[serde(default)]
    env: Option<Vec<String>>,
}

fn policy(grant: &Grant) -> Policy {
    let parsed = grant.policy.as_deref().map(serde_json::from_str::<Policy>);
    parsed.and_then(|p| p.ok()).unwrap_or_default()
}

/// `pattern` with `*` wildcards matches all of `text`.
fn matches(pattern: &str, text: &str) -> bool {
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or("");
    let Some(mut rest) = text.strip_prefix(first) else { return false };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else { return rest.is_empty() };
    for p in middle {
        match rest.find(p) {
            Some(at) => rest = &rest[at + p.len()..],
            None => return false,
        }
    }
    rest.len() >= last.len() && rest.ends_with(last)
}

fn denied(grant: &Grant, what: impl std::fmt::Display) -> Error {
    Error::Denied(format!("token {} may not {what}", grant.id))
}

pub fn authorize(grant: &Grant, req: &Access) -> Result<()> {
    let member = |org: &str| grant.org.as_deref().is_none_or(|o| o == org);
    let reader = |org: &str, shared: &[String]| {
        member(org) || shared.iter().any(|s| s == "public" || grant.org.as_deref() == Some(s))
    };
    let ok = match (*req, grant.kind) {
        (Access::Connect { cert, host }, kind) => {
            if cert.is_some_and(|c| c != grant.id) {
                return Err(denied(grant, "use a certificate issued to another token"));
            }
            kind != TokenKind::Node || grant.hosts.is_empty() || grant.hosts.iter().any(|p| matches(p, host))
        }
        (_, TokenKind::Owner) => true,
        (Access::Sql { org, shared } | Access::Blob { org, shared }, TokenKind::Client) => {
            reader(org, shared)
        }
        (Access::Job { org } | Access::Actor { org }, TokenKind::Client) => member(org),
        (Access::Write { org, owner }, TokenKind::Client) => {
            member(org) && owner.is_none_or(|o| o == grant.id || grant.org.as_deref() == Some(o))
        }
        (Access::Blob { org, .. }, TokenKind::Node) => member(org),
        (Access::Run { org, op }, TokenKind::Node) => {
            let ops = policy(grant).ops;
            member(org)
                && ops.is_none_or(|ops| ops.iter().any(|o| o == op || o.split('@').next() == Some(op)))
        }
        _ => false,
    };
    if ok { Ok(()) } else { Err(denied(grant, format!("{req:?}"))) }
}

/// Whether a node under `grant` passes environment variable `var` to workers.
pub fn env_allowed(grant: &Grant, var: &str) -> bool {
    policy(grant).env.is_none_or(|env| env.iter().any(|v| v == var))
}

fn digest(secret: &str) -> String {
    Sha256::digest(secret.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

pub fn random_hex(n: usize) -> String {
    use chacha20poly1305::aead::rand_core::RngCore;
    let mut bytes = vec![0; n];
    chacha20poly1305::aead::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A new token row and the secret its holder presents (`<id>.<random>`); only its hash is stored.
pub fn mint(kind: TokenKind, org: Option<&str>, hosts: &[String], policy: Option<&str>) -> (Token, String) {
    let id = format!("tok-{}", random_hex(8));
    let secret = format!("{id}.{}", random_hex(32));
    let kind_text = serde_json::to_value(kind).expect("kinds serialize").as_str().expect("text").to_owned();
    let hosts = serde_json::to_string(hosts).expect("hosts serialize");
    let token = Token {
        id,
        kind: kind_text,
        org: org.map(str::to_owned),
        hosts,
        policy: policy.map(str::to_owned),
        secret_hash: digest(&secret),
        created: crate::catalog::now(),
        revoked: None,
    };
    (token, secret)
}

/// The grant of a live token whose secret is `secret`.
pub fn open(token: &Token, secret: &str) -> Result<Grant> {
    let refused = |why: &str| Error::Denied(format!("token {}: {why}", token.id));
    if token.revoked.is_some() {
        return Err(refused("revoked"));
    }
    let (a, b) = (digest(secret), &token.secret_hash);
    let same = a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0;
    if !same {
        return Err(refused("wrong secret"));
    }
    let kind = serde_json::from_value(serde_json::Value::String(token.kind.clone()));
    let hosts =
        serde_json::from_str(&token.hosts).map_err(|e| Error::Corrupt(format!("token hosts: {e}")))?;
    Ok(Grant {
        id: token.id.clone(),
        kind: kind.map_err(|e| Error::Corrupt(format!("token kind: {e}")))?,
        org: token.org.clone(),
        hosts,
        policy: token.policy.clone(),
    })
}

/// The token id a presented secret names.
pub fn token_id(secret: &str) -> Option<&str> {
    secret.split_once('.').map(|(id, _)| id)
}

#[cfg(test)]
#[path = "tests/auth.rs"]
mod tests;
