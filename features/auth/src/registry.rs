use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use fg_core::{Error, Result};
use serde::{Deserialize, Serialize};

use crate::Policy;

/// What a token allows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Grant {
    /// Defines, runs and queries one project.
    Project { project: String },
    /// The cluster owner's client: any project, and every project and node in `fg.projects`
    /// and `fg.nodes`.
    Owner,
    /// Joins as a node runtime with host labels `hosts`: for one project, or for every
    /// project (`project: None`, an operator node), within `policy` if one is set.
    Node {
        project: Option<String>,
        hosts: Vec<String>,
        policy: Option<Policy>,
    },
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
    /// Whether this peer may act for `project`.
    pub fn allows(&self, project: &str) -> bool {
        match self {
            Access::Local
            | Access::Token {
                grant: Grant::Owner,
                ..
            } => true,
            Access::Token {
                grant: Grant::Project { project: p },
                ..
            } => p == project,
            Access::Token {
                grant: Grant::Node { project: p, .. },
                ..
            } => p.as_deref().is_none_or(|p| p == project),
        }
    }

    pub fn check(&self, project: &str) -> Result<()> {
        if self.allows(project) {
            Ok(())
        } else {
            Err(Error::PermissionDenied(format!(
                "these credentials do not grant access to project {project:?}"
            )))
        }
    }

    /// Whether it may connect in `role` ("client", "node", or "worker": a hand-started
    /// worker holds a node token).
    pub fn check_role(&self, role: &str) -> Result<()> {
        let ok = matches!(
            (self, role),
            (Access::Local, _)
                | (
                    Access::Token {
                        grant: Grant::Project { .. } | Grant::Owner,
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

    /// Whether it sees every project in `fg.projects` and `fg.nodes`, not only its own.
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
    /// Project → its client-owned store.
    stores: BTreeMap<String, ClientStore>,
}

/// A client-owned store (`fg store set`): the role that opens it, and the bucket, which the
/// project's first client names (`fg.project(name, store=..., cluster=...)`).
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

    /// Register the role that opens `project`'s client-owned store (`fg store set`).
    pub fn set_store_role(&self, project: &str, role: &str) -> Result<()> {
        if role.is_empty() {
            return Err(Error::Definition("fg store set needs --role ARN".into()));
        }
        self.update(|s| {
            let uri = s.stores.remove(project).and_then(|c| c.uri);
            s.stores.insert(
                project.to_string(),
                ClientStore {
                    role: role.to_string(),
                    uri,
                },
            );
            Ok(())
        })
    }

    pub fn client_store(&self, project: &str) -> Result<Option<ClientStore>> {
        Ok(self.read()?.stores.get(project).cloned())
    }

    /// Record the bucket of `project`'s client-owned store; a project keeps its store.
    pub fn set_store_uri(&self, project: &str, uri: &str) -> Result<()> {
        self.update(|s| {
            let entry = s.stores.get_mut(project).ok_or_else(|| {
                Error::PermissionDenied(format!(
                    "project {project:?} has no client-owned store: run `fg store set {project} --role ARN` on the coordinator"
                ))
            })?;
            match &entry.uri {
                Some(u) if u != uri => Err(Error::PermissionDenied(format!(
                    "project {project:?} uses the store {u}, not {uri}"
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

    #[test]
    fn tokens_verify_and_scope() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        assert!(r.is_open().unwrap());
        let t = r
            .create_token(Grant::Project {
                project: "p".into(),
            })
            .unwrap();
        assert!(!r.is_open().unwrap());
        let a = r.verify(&t).unwrap();
        assert!(a.allows("p") && !a.allows("q"));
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
    fn an_owner_token_is_a_client_of_every_project_that_sees_the_cluster() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        let owner = r.verify(&r.create_token(Grant::Owner).unwrap()).unwrap();
        assert!(owner.allows("p") && owner.allows("q") && owner.sees_cluster());
        owner.check_role("client").unwrap();
        assert!(owner.check_role("node").is_err());
        let project = r
            .verify(
                &r.create_token(Grant::Project {
                    project: "p".into(),
                })
                .unwrap(),
            )
            .unwrap();
        assert!(!project.sees_cluster());
    }

    #[test]
    fn operator_nodes_serve_every_project() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        let op = r
            .verify(
                &r.create_token(Grant::Node {
                    project: None,
                    hosts: vec!["gpu".into()],
                    policy: None,
                })
                .unwrap(),
            )
            .unwrap();
        assert!(op.allows("p") && op.allows("q"));
        assert!(op.check_role("client").is_err());
        let one = r
            .verify(
                &r.create_token(Grant::Node {
                    project: Some("p".into()),
                    hosts: vec![],
                    policy: None,
                })
                .unwrap(),
            )
            .unwrap();
        assert!(one.allows("p") && !one.allows("q"));
    }

    #[test]
    fn certs_and_stores() {
        let dir = tempfile::tempdir().unwrap();
        let r = Registry::at(dir.path());
        r.bind_cert(b"cert-a", "t1").unwrap();
        assert_eq!(r.cert_token(b"cert-a").unwrap().as_deref(), Some("t1"));
        assert_eq!(r.cert_token(b"cert-b").unwrap(), None);
        assert!(r.set_store_uri("p", "s3://b/p").is_err());
        r.set_store_role("p", "arn:aws:iam::1:role/x").unwrap();
        r.set_store_uri("p", "s3://b/p").unwrap();
        assert!(r.set_store_uri("p", "s3://other/p").is_err());
        r.set_store_role("p", "arn:aws:iam::1:role/y").unwrap();
        let c = r.client_store("p").unwrap().unwrap();
        assert_eq!(
            (c.role.as_str(), c.uri.as_deref()),
            ("arn:aws:iam::1:role/y", Some("s3://b/p"))
        );
        assert!(r.set_store_role("p", "").is_err());
    }
}
