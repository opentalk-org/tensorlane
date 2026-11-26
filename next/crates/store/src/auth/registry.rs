use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use fg_core::{Error, Result};
use serde::{Deserialize, Serialize};

use crate::auth::policy::Policy;

/// The organization of clusters without tokens and of test mode.
pub const LOCAL_ORG: &str = "local";

/// What a token allows. The organization is the boundary: its projects group tables, ops
/// and jobs, and the coordinator names each one `org.project` from the connection on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Grant {
    /// Defines, runs and queries every project of one organization.
    Org { org: String },
    /// The cluster owner's client: any project of any organization (named `org.project`),
    /// and every project and node in `fg.projects` and `fg.nodes`.
    Owner,
    /// Joins as a node runtime with host labels `hosts`: for one organization, or for every
    /// one (`org: None`, an operator node), within `policy` if one is set.
    Node {
        org: Option<String>,
        hosts: Vec<String>,
        policy: Option<Policy>,
    },
}

/// The organization of a project key `org.project`.
pub fn org_of(project: &str) -> &str {
    project.split_once('.').map_or(project, |(o, _)| o)
}

/// The name of a project key `org.project` within its organization.
pub fn project_name(project: &str) -> &str {
    project.split_once('.').map_or(project, |(_, p)| p)
}

/// Names SQL reads as the system tables (`fg.jobs`), external tables
/// (`iceberg.db.events`) or its own catalog, and `fg share --to public`: no organization or
/// project takes them.
const RESERVED: [&str; 6] = ["fg", "iceberg", "delta", "parquet", "datafusion", "public"];

/// An organization or project name: letters, digits, `_` and `-`, and none of `RESERVED`.
pub fn check_name(kind: &str, name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && !RESERVED.contains(&name.to_ascii_lowercase().as_str())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if ok {
        Ok(())
    } else {
        Err(Error::Definition(format!(
            "{kind} name {name:?}: use letters, digits, `_` and `-`, and none of {RESERVED:?}"
        )))
    }
}

/// Who is on the other end of a connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Access {
    /// A process on the coordinator's machine, while the cluster has no token at all.
    Local,
    Token {
        id: String,
        grant: Grant,
    },
}

impl Access {
    /// The organization it acts for, which an unqualified project name is in: `None` for
    /// the owner and operator nodes, which act for every one (and `local` without tokens).
    pub fn org(&self) -> Option<&str> {
        match self {
            Access::Local => Some(LOCAL_ORG),
            Access::Token { grant, .. } => match grant {
                Grant::Org { org } => Some(org),
                Grant::Node { org, .. } => org.as_deref(),
                Grant::Owner => None,
            },
        }
    }

    /// Whether this peer may act for the project `org.project`. Without tokens, everything
    /// is the cluster owner's.
    pub fn allows(&self, project: &str) -> bool {
        match self {
            Access::Local => true,
            Access::Token { .. } => self.org().is_none_or(|o| o == org_of(project)),
        }
    }

    pub fn check(&self, project: &str) -> Result<()> {
        if self.allows(project) {
            Ok(())
        } else {
            Err(Error::PermissionDenied(format!(
                "these credentials do not grant access to project {:?} of organization {:?}",
                project_name(project),
                org_of(project)
            )))
        }
    }

    /// The project key `org.project` of a project a client names: `org.project`, or
    /// `project` in the organization of its token.
    pub fn qualify(&self, name: &str) -> Result<String> {
        let (org, project) = match (name.split_once('.'), self.org()) {
            (Some((o, p)), _) => (o, p),
            (None, Some(o)) => (o, name),
            (None, None) => {
                return Err(Error::Definition(format!(
                    "these credentials serve every organization: name the project with its organization, \"<org>.{name}\""
                )));
            }
        };
        check_name("organization", org)?;
        check_name("project", project)?;
        let key = format!("{org}.{project}");
        self.check(&key)?;
        Ok(key)
    }

    /// Whether it may connect in `role` ("client", "node", or "worker": a hand-started
    /// worker holds a node token).
    pub fn check_role(&self, role: &str) -> Result<()> {
        let ok = matches!(
            (self, role),
            (Access::Local, _)
                | (
                    Access::Token {
                        grant: Grant::Org { .. } | Grant::Owner,
                        ..
                    },
                    "client"
                )
                | (
                    Access::Token {
                        grant: Grant::Node { .. },
                        ..
                    },
                    "node" | "worker"
                )
        );
        if ok {
            Ok(())
        } else {
            Err(Error::PermissionDenied(format!(
                "these credentials cannot connect as a {role}"
            )))
        }
    }

    /// Whether it sees every organization in `fg.projects` and `fg.nodes`, not only its own.
    pub fn sees_cluster(&self) -> bool {
        matches!(
            self,
            Access::Local
                | Access::Token {
                    grant: Grant::Owner,
                    ..
                }
        )
    }

    pub fn token_id(&self) -> Option<&str> {
        match self {
            Access::Local => None,
            Access::Token { id, .. } => Some(id),
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    /// Token id → BLAKE3 of the token's secret part, and its grant.
    tokens: BTreeMap<String, TokenEntry>,
    /// BLAKE3 of a node certificate (DER) → the token it was issued to.
    certs: BTreeMap<String, String>,
    /// Organization → its client-owned store.
    stores: BTreeMap<String, ClientStore>,
}

/// A client-owned store (`fg store set`): the role that opens it, and the bucket, which the
/// organization's first client names (`fg.project(name, store=..., cluster=...)`). Each
/// project of the organization is `<uri>/<project>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientStore {
    pub role: String,
    pub uri: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct TokenEntry {
    hash: String,
    grant: Grant,
}

/// The cluster's credentials: `<state dir>/auth.json`, written by `fg token create` and
/// `fg store set` on the coordinator's machine and read by `fg server` at every check.
/// Token secrets are stored as hashes only.
pub struct Registry {
    path: PathBuf,
}

const PREFIX: &str = "fgt_";

/// `bytes` random bytes from the kernel, as hex: secrets and one-time tickets.
pub fn random_hex(bytes: usize) -> Result<String> {
    let mut buf = vec![0u8; bytes];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut buf)?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

fn hash(secret: &str) -> String {
    blake3::hash(secret.as_bytes()).to_hex().to_string()
}

/// The fingerprint a certificate is registered under.
pub fn cert_fingerprint(der: &[u8]) -> String {
    blake3::hash(der).to_hex().to_string()
}

impl Registry {
    pub fn at(state_dir: &Path) -> Registry {
        Registry {
            path: state_dir.join("auth.json"),
        }
    }

    fn read(&self) -> Result<State> {
        match std::fs::read(&self.path) {
            Ok(b) => serde_json::from_slice(&b)
                .map_err(|e| Error::Catalog(format!("{}: {e}", self.path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(State::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// Read, change and atomically replace the file, holding a lock against other writers.
    fn update<T>(&self, f: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let dir = self.path.parent().unwrap_or(Path::new("."));
        std::fs::create_dir_all(dir)?;
        let lock = std::fs::File::create(dir.join("auth.lock"))?;
        lock.lock()?;
        let mut state = self.read()?;
        let out = f(&mut state)?;
        let tmp = dir.join(format!(".auth.json.{}", std::process::id()));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        std::io::Write::write_all(
            &mut opts.open(&tmp)?,
            &serde_json::to_vec_pretty(&state).map_err(|e| Error::Catalog(e.to_string()))?,
        )?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(out)
    }

    /// Create a token; returns it (the only time its secret exists outside the holder).
    pub fn create_token(&self, grant: Grant) -> Result<String> {
        let (id, secret) = (random_hex(6)?, random_hex(24)?);
        let token = format!("{PREFIX}{id}_{secret}");
        self.update(|s| {
            s.tokens.insert(
                id,
                TokenEntry {
                    hash: hash(&secret),
                    grant,
                },
            );
            Ok(())
        })?;
        Ok(token)
    }

    /// `fg token revoke`: the token and the node certificates issued to it stop working.
    pub fn revoke_token(&self, id: &str) -> Result<()> {
        let id = id.strip_prefix(PREFIX).unwrap_or(id);
        let id = id.split('_').next().unwrap_or(id);
        self.update(|s| {
            if !s.tokens.contains_key(id) {
                return Err(Error::NotFound(format!("token {id:?}")));
            }
            if s.tokens.len() == 1 {
                return Err(Error::Definition(format!(
                    "token {id:?} is the cluster's last: without a token the cluster serves every process of its machine unchecked; create another first"
                )));
            }
            s.tokens.remove(id);
            s.certs.retain(|_, t| t != id);
            Ok(())
        })
    }

    /// Whether the cluster has no token (it then serves its own machine only).
    pub fn is_open(&self) -> Result<bool> {
        Ok(self.read()?.tokens.is_empty())
    }

    /// The grant of a token, `PermissionDenied` if it is not one of this cluster's.
    pub fn verify(&self, token: &str) -> Result<Access> {
        let denied = || Error::PermissionDenied("unknown or malformed token".into());
        let (id, secret) = token
            .strip_prefix(PREFIX)
            .and_then(|t| t.split_once('_'))
            .ok_or_else(denied)?;
        let state = self.read()?;
        let entry = state.tokens.get(id).ok_or_else(denied)?;
        if entry.hash != hash(secret) {
            return Err(denied());
        }
        Ok(Access::Token {
            id: id.to_string(),
            grant: entry.grant.clone(),
        })
    }

    /// Record that the node certificate `der` was issued to `token_id`.
    pub fn bind_cert(&self, der: &[u8], token_id: &str) -> Result<()> {
        let fp = cert_fingerprint(der);
        self.update(|s| {
            s.certs.insert(fp, token_id.to_string());
            Ok(())
        })
    }

    /// The grant of the token with id `token_id`.
    pub fn grant(&self, token_id: &str) -> Result<Option<Grant>> {
        Ok(self.read()?.tokens.get(token_id).map(|t| t.grant.clone()))
    }

    /// The token a node certificate was issued to.
    pub fn cert_token(&self, der: &[u8]) -> Result<Option<String>> {
        Ok(self.read()?.certs.get(&cert_fingerprint(der)).cloned())
    }

    /// Register the role that opens `org`'s client-owned store (`fg store set`).
    pub fn set_store_role(&self, org: &str, role: &str) -> Result<()> {
        if role.is_empty() {
            return Err(Error::Definition("fg store set needs --role ARN".into()));
        }
        check_name("organization", org)?;
        self.update(|s| {
            let uri = s.stores.remove(org).and_then(|c| c.uri);
            s.stores.insert(
                org.to_string(),
                ClientStore {
                    role: role.to_string(),
                    uri,
                },
            );
            Ok(())
        })
    }

    /// `fg store unset`: `org`'s next projects use the cluster's store. Refused while one
    /// of `projects` (`org.project` → its store) is in the bucket.
    pub fn unset_store(&self, org: &str, projects: &BTreeMap<String, String>) -> Result<()> {
        self.update(|s| {
            let Some(c) = s.stores.get(org) else {
                return Err(Error::NotFound(format!(
                    "organization {org:?} has no client-owned store"
                )));
            };
            let bucket = c.uri.as_deref().map(|u| u.trim_end_matches('/'));
            let inside: Vec<&str> = projects
                .iter()
                .filter(|(name, store)| {
                    org_of(name) == org
                        && bucket.is_some_and(|b| store.starts_with(&format!("{b}/")))
                })
                .map(|(name, _)| name.as_str())
                .collect();
            if !inside.is_empty() {
                return Err(Error::Definition(format!(
                    "organization {org:?} keeps {} in its store; remove them first (fg project rm)",
                    inside.join(", ")
                )));
            }
            s.stores.remove(org);
            Ok(())
        })
    }

    pub fn client_store(&self, org: &str) -> Result<Option<ClientStore>> {
        Ok(self.read()?.stores.get(org).cloned())
    }

    /// Record the bucket of `org`'s client-owned store; an organization keeps its store.
    pub fn set_store_uri(&self, org: &str, uri: &str) -> Result<()> {
        self.update(|s| {
            let entry = s.stores.get_mut(org).ok_or_else(|| {
                Error::PermissionDenied(format!(
                    "organization {org:?} has no client-owned store: run `fg store set {org} --role ARN` on the coordinator"
                ))
            })?;
            match &entry.uri {
                Some(u) if u != uri => Err(Error::PermissionDenied(format!(
                    "organization {org:?} uses the store {u}, not {uri}"
                ))),
                _ => {
                    entry.uri = Some(uri.to_string());
                    Ok(())
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn org(r: &Registry, name: &str) -> Access {
        r.verify(&r.create_token(Grant::Org { org: name.into() }).unwrap())
            .unwrap()
    }

    #[test]
    fn tokens_verify_and_scope_to_their_organization() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        assert!(r.is_open().unwrap());
        let t = r.create_token(Grant::Org { org: "a".into() }).unwrap();
        assert!(!r.is_open().unwrap());
        let a = r.verify(&t).unwrap();
        assert!(a.allows("a.p") && a.allows("a.q") && !a.allows("b.p"));
        a.check_role("client").unwrap();
        assert!(a.check_role("node").is_err());
        let forged = format!("{}x", &t[..t.len() - 1]);
        assert!(matches!(r.verify(&forged), Err(Error::PermissionDenied(_))));
        assert!(r.verify("nonsense").is_err());
        let raw = std::fs::read_to_string(dir.path().join("auth.json")).unwrap();
        assert!(
            !raw.contains(t.rsplit('_').next().unwrap()),
            "secret stored"
        );
    }

    #[test]
    fn a_client_names_a_project_of_its_organization() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        let a = org(&r, "a");
        assert_eq!(a.qualify("speech").unwrap(), "a.speech");
        assert_eq!(a.qualify("a.speech").unwrap(), "a.speech");
        assert!(matches!(
            a.qualify("b.speech"),
            Err(Error::PermissionDenied(_))
        ));
        assert_eq!(Access::Local.qualify("speech").unwrap(), "local.speech");
        assert_eq!(Access::Local.qualify("b.speech").unwrap(), "b.speech");
        for bad in ["fg", "x/y", "", "a.b.c", "a.fg", "Delta", "iceberg.x"] {
            assert!(a.qualify(bad).is_err(), "{bad}");
        }
        let owner = r.verify(&r.create_token(Grant::Owner).unwrap()).unwrap();
        let e = owner.qualify("speech").unwrap_err();
        assert!(e.to_string().contains("<org>.speech"), "{e}");
        assert_eq!(owner.qualify("b.speech").unwrap(), "b.speech");
        assert_eq!(
            (org_of("b.speech"), project_name("b.speech")),
            ("b", "speech")
        );
    }

    #[test]
    fn an_owner_token_is_a_client_of_every_organization_that_sees_the_cluster() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        let owner = r.verify(&r.create_token(Grant::Owner).unwrap()).unwrap();
        assert!(owner.allows("a.p") && owner.allows("b.q") && owner.sees_cluster());
        owner.check_role("client").unwrap();
        assert!(owner.check_role("node").is_err());
        assert!(!org(&r, "a").sees_cluster());
    }

    #[test]
    fn operator_nodes_serve_every_organization() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        let op = r
            .verify(
                &r.create_token(Grant::Node {
                    org: None,
                    hosts: vec!["gpu".into()],
                    policy: None,
                })
                .unwrap(),
            )
            .unwrap();
        assert!(op.allows("a.p") && op.allows("b.q"));
        assert!(op.check_role("client").is_err());
        let one = r
            .verify(
                &r.create_token(Grant::Node {
                    org: Some("a".into()),
                    hosts: vec![],
                    policy: None,
                })
                .unwrap(),
            )
            .unwrap();
        assert!(one.allows("a.p") && one.allows("a.q") && !one.allows("b.p"));
    }

    #[test]
    fn certs_and_stores() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        r.bind_cert(b"cert-a", "t1").unwrap();
        assert_eq!(r.cert_token(b"cert-a").unwrap().as_deref(), Some("t1"));
        assert_eq!(r.cert_token(b"cert-b").unwrap(), None);
        assert!(r.set_store_uri("a", "s3://b/a").is_err());
        r.set_store_role("a", "arn:aws:iam::1:role/x").unwrap();
        r.set_store_uri("a", "s3://b/a").unwrap();
        assert!(r.set_store_uri("a", "s3://other/a").is_err());
        r.set_store_role("a", "arn:aws:iam::1:role/y").unwrap();
        let c = r.client_store("a").unwrap().unwrap();
        assert_eq!(
            (c.role.as_str(), c.uri.as_deref()),
            ("arn:aws:iam::1:role/y", Some("s3://b/a"))
        );
        assert!(r.set_store_role("a", "").is_err());
        assert!(r.set_store_role("a.b", "arn:aws:iam::1:role/y").is_err());
    }
}
