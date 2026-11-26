//! Coordinator-managed per-URI store credentials (`fg store set/ls/unset`), sealed at rest
//! with `fg_core::seal` and re-read live on every lookup (no coordinator restart required).

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use fg_core::seal::{default_key_path, load_or_create_key, try_seal, unseal};
use fg_core::{Error, Result};
use serde::{Deserialize, Serialize};

use crate::auth::registry::{check_name, org_of};
use crate::credentials::StoreOptions;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StoreFile {
    #[serde(default)]
    orgs: BTreeMap<String, BTreeMap<String, StoreEntry>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key_sealed: Option<String>,
    #[serde(default)]
    pub allow_http: bool,
    #[serde(default)]
    pub is_default: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StoreInput {
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub access_key_id: Option<String>,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    #[serde(default)]
    pub allow_http: bool,
    #[serde(default)]
    pub is_default: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreSummary {
    pub org: String,
    pub uri: String,
    pub default: bool,
    pub auth: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub allow_http: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedStore {
    Options(StoreOptions),
    Role {
        role: String,
        endpoint: Option<String>,
        region: Option<String>,
        allow_http: bool,
    },
}

/// `<state_dir>/stores.json`, with secret keys sealed under the coordinator's 32-byte key.
#[derive(Clone, Debug)]
pub struct StoreRegistry {
    path: PathBuf,
    key_path: PathBuf,
}

pub fn normalize_uri(uri: &str) -> Result<String> {
    let trimmed = uri.trim().trim_end_matches('/');
    if !trimmed.contains("://") {
        return Err(Error::Definition(format!(
            "store URI {uri:?} must include a scheme (e.g. s3://bucket)"
        )));
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|e| Error::Definition(format!("invalid store URI {uri:?}: {e}")))?;
    if parsed.host_str().unwrap_or("").is_empty() && parsed.scheme() != "file" {
        return Err(Error::Definition(format!(
            "store URI {uri:?} must name a bucket"
        )));
    }
    Ok(trimmed.to_string())
}

fn aad(org: &str, uri: &str) -> String {
    format!("store:{org}:{uri}")
}

fn prefix_matches(uri: &str, prefix: &str) -> bool {
    uri == prefix
        || uri
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

impl StoreRegistry {
    pub fn at(state_dir: &Path) -> Self {
        Self {
            path: state_dir.join("stores.json"),
            key_path: default_key_path(),
        }
    }

    pub fn with_key_path(mut self, key_path: PathBuf) -> Self {
        self.key_path = key_path;
        self
    }

    fn read(&self) -> Result<StoreFile> {
        match std::fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| Error::Storage(format!("reading {}: {e}", self.path.display()))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(StoreFile::default()),
            Err(e) => Err(e.into()),
        }
    }

    fn write(&self, file: &StoreFile) -> Result<()> {
        if let Some(dir) = self.path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let bytes = serde_json::to_vec_pretty(file).map_err(Error::storage)?;
        let tmp = self.path.with_extension(format!(
            "tmp.{}.{}",
            std::process::id(),
            crate::new_uuid()
        ));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        let mut f = opts.open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    fn resolve_entry(&self, org: &str, uri: &str, entry: &StoreEntry) -> Result<ResolvedStore> {
        let allow_http = entry.allow_http
            || entry
                .endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("http://"));
        if let Some(role) = &entry.role {
            return Ok(ResolvedStore::Role {
                role: role.clone(),
                endpoint: entry.endpoint.clone(),
                region: entry.region.clone(),
                allow_http,
            });
        }
        let mut opts = StoreOptions::new();
        if let Some(e) = &entry.endpoint {
            opts.insert("aws_endpoint".into(), e.clone());
        }
        if let Some(r) = &entry.region {
            opts.insert("aws_region".into(), r.clone());
        }
        if let Some(ak) = &entry.access_key_id {
            opts.insert("aws_access_key_id".into(), ak.clone());
        }
        if let Some(sealed) = &entry.secret_access_key_sealed {
            let key = load_or_create_key(&self.key_path)?;
            let plain = unseal(&key, &aad(org, uri), sealed)?;
            opts.insert("aws_secret_access_key".into(), plain);
        }
        if allow_http {
            opts.insert("allow_http".into(), "true".into());
        }
        Ok(ResolvedStore::Options(opts))
    }

    /// Registers or updates credentials for `(org, uri)` (sealing secret keys at rest).
    pub fn set(&self, org: &str, uri: &str, input: StoreInput) -> Result<String> {
        check_name("organization", org)?;
        let norm = normalize_uri(uri)?;
        let mut file = self.read()?;
        let org_map = file.orgs.entry(org.to_string()).or_default();
        let existing = org_map.get(&norm).cloned();

        let role = input.role.filter(|s| !s.is_empty());
        let access_key_id = input.access_key_id.filter(|s| !s.is_empty());
        let secret_plain = input.secret_access_key.filter(|s| !s.is_empty());
        let endpoint = input.endpoint.filter(|s| !s.is_empty());
        let region = input.region.filter(|s| !s.is_empty());

        if role.is_some() && (access_key_id.is_some() || secret_plain.is_some()) {
            return Err(Error::Definition(
                "fg store set takes either --role or --access-key, not both".into(),
            ));
        }

        let secret_access_key_sealed = if role.is_some() {
            None
        } else if let Some(secret) = secret_plain {
            let key = load_or_create_key(&self.key_path)?;
            Some(try_seal(&key, &aad(org, &norm), &secret)?)
        } else if access_key_id.is_some() {
            existing
                .as_ref()
                .and_then(|e| e.secret_access_key_sealed.clone())
                .ok_or_else(|| {
                    Error::Definition(
                        "fg store set with --access-key needs the secret key on stdin".into(),
                    )
                })?
                .into()
        } else {
            existing
                .as_ref()
                .and_then(|e| e.secret_access_key_sealed.clone())
        };

        let access_key_id = if role.is_some() {
            None
        } else {
            access_key_id.or_else(|| existing.as_ref().and_then(|e| e.access_key_id.clone()))
        };
        let endpoint = endpoint.or_else(|| existing.as_ref().and_then(|e| e.endpoint.clone()));
        let region = region.or_else(|| existing.as_ref().and_then(|e| e.region.clone()));
        let allow_http = input.allow_http
            || existing.as_ref().is_some_and(|e| e.allow_http)
            || endpoint.as_deref().is_some_and(|e| e.starts_with("http://"));

        if role.is_none() && access_key_id.is_none() && endpoint.is_none() && region.is_none() {
            return Err(Error::Definition(
                "fg store set needs --role or at least one of --endpoint, --region, --access-key"
                    .into(),
            ));
        }

        if input.is_default {
            for e in org_map.values_mut() {
                e.is_default = false;
            }
        }
        let is_default = input.is_default || existing.as_ref().is_some_and(|e| e.is_default);

        org_map.insert(
            norm.clone(),
            StoreEntry {
                role,
                endpoint,
                region,
                access_key_id,
                secret_access_key_sealed,
                allow_http,
                is_default,
            },
        );
        self.write(&file)?;
        Ok(norm)
    }

    /// Removes `(org, uri)`. Refuses to remove a default store while projects of `org` live under it.
    pub fn unset(
        &self,
        org: &str,
        uri: &str,
        projects: &BTreeMap<String, String>,
    ) -> Result<()> {
        check_name("organization", org)?;
        let norm = normalize_uri(uri)?;
        let mut file = self.read()?;
        let Some(org_map) = file.orgs.get_mut(org) else {
            return Err(Error::NotFound(format!(
                "organization {org:?} has no store {norm}"
            )));
        };
        let Some(entry) = org_map.get(&norm) else {
            return Err(Error::NotFound(format!(
                "organization {org:?} has no store {norm}"
            )));
        };
        if entry.is_default {
            let inside: Vec<&str> = projects
                .iter()
                .filter(|(name, store)| org_of(name) == org && prefix_matches(store, &norm))
                .map(|(name, _)| name.as_str())
                .collect();
            if !inside.is_empty() {
                return Err(Error::Definition(format!(
                    "organization {org:?} keeps {} in its default store {norm}; remove them first (fg project rm)",
                    inside.join(", ")
                )));
            }
        }
        org_map.remove(&norm);
        if org_map.is_empty() {
            file.orgs.remove(org);
        }
        self.write(&file)
    }

    /// Lists non-secret metadata for `org` (or all orgs when `None`).
    pub fn list(&self, org: Option<&str>) -> Result<Vec<StoreSummary>> {
        let file = self.read()?;
        let mut out = Vec::new();
        for (o, map) in file.orgs {
            if org.is_some_and(|want| want != o) {
                continue;
            }
            for (uri, e) in map {
                let auth = if e.role.is_some() {
                    "role"
                } else if e.access_key_id.is_some() {
                    "static"
                } else {
                    "env"
                };
                out.push(StoreSummary {
                    org: o.clone(),
                    uri,
                    default: e.is_default,
                    auth: auth.into(),
                    endpoint: e.endpoint,
                    region: e.region,
                    access_key_id: e.access_key_id,
                    role: e.role,
                    allow_http: e.allow_http,
                });
            }
        }
        Ok(out)
    }

    /// Longest-prefix lookup of credentials for `(org, uri)`.
    pub fn resolve(&self, org: &str, uri: &str) -> Result<Option<ResolvedStore>> {
        let trimmed = uri.trim().trim_end_matches('/');
        if !trimmed.contains("://") {
            return Ok(None);
        }
        let file = self.read()?;
        let Some(org_map) = file.orgs.get(org) else {
            return Ok(None);
        };
        let best = org_map
            .iter()
            .filter(|(prefix, _)| prefix_matches(trimmed, prefix))
            .max_by_key(|(prefix, _)| prefix.len());
        match best {
            Some((prefix, entry)) => self.resolve_entry(org, prefix, entry).map(Some),
            None => Ok(None),
        }
    }

    /// Default store `(uri, resolved)` configured for `org`, if any.
    pub fn default_for(&self, org: &str) -> Result<Option<(String, ResolvedStore)>> {
        let file = self.read()?;
        let Some(org_map) = file.orgs.get(org) else {
            return Ok(None);
        };
        let Some((uri, entry)) = org_map.iter().find(|(_, e)| e.is_default) else {
            return Ok(None);
        };
        Ok(Some((
            uri.clone(),
            self.resolve_entry(org, uri, entry)?,
        )))
    }
}

/// Optional local-dev / test-mode fallback (`FG_STORES` pointing to a JSON `stores.json` or
/// TOML/JSON mapping of `uri -> {endpoint, region, access_key_id, secret_access_key, allow_http}`).
pub fn resolve_from_env_file(uri: &str) -> Result<Option<StoreOptions>> {
    let Ok(path) = std::env::var("FG_STORES") else {
        return Ok(None);
    };
    if path.is_empty() {
        return Ok(None);
    }
    let path = PathBuf::from(path);
    let trimmed = uri.trim().trim_end_matches('/');
    if !trimmed.contains("://") || !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(&path)?;
    #[derive(Deserialize)]
    struct Entry {
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        region: Option<String>,
        #[serde(default)]
        access_key_id: Option<String>,
        #[serde(default)]
        secret_access_key: Option<String>,
        #[serde(default)]
        allow_http: bool,
    }
    let map: BTreeMap<String, Entry> = serde_json::from_str(&raw)
        .map_err(|e| Error::Definition(format!("parsing FG_STORES ({}): {e}", path.display())))?;
    let best = map
        .iter()
        .filter(|(p, _)| prefix_matches(trimmed, p.trim_end_matches('/')))
        .max_by_key(|(p, _)| p.len());
    let Some((_, e)) = best else {
        return Ok(None);
    };
    let mut opts = StoreOptions::new();
    if let Some(ep) = &e.endpoint {
        if ep.starts_with("http://") {
            opts.insert("allow_http".into(), "true".into());
        }
        opts.insert("aws_endpoint".into(), ep.clone());
    }
    if let Some(r) = &e.region {
        opts.insert("aws_region".into(), r.clone());
    }
    if let Some(ak) = &e.access_key_id {
        opts.insert("aws_access_key_id".into(), ak.clone());
    }
    if let Some(sk) = &e.secret_access_key {
        opts.insert("aws_secret_access_key".into(), sk.clone());
    }
    if e.allow_http {
        opts.insert("allow_http".into(), "true".into());
    }
    Ok(Some(opts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seals_secrets_at_rest_and_matches_longest_prefix_per_org() {
        let dir = tempfile::tempdir().unwrap();
        let reg = StoreRegistry::at(dir.path()).with_key_path(dir.path().join("secret.key"));

        reg.set(
            "local",
            "s3://bucket-a/",
            StoreInput {
                endpoint: Some("https://acct1.r2.example".into()),
                region: Some("auto".into()),
                access_key_id: Some("AK1".into()),
                secret_access_key: Some("SUPER_SECRET_1".into()),
                is_default: true,
                ..Default::default()
            },
        )
        .unwrap();

        reg.set(
            "local",
            "s3://bucket-a/special",
            StoreInput {
                endpoint: Some("http://100.64.0.2:3900".into()),
                region: Some("garage".into()),
                access_key_id: Some("AK2".into()),
                secret_access_key: Some("SUPER_SECRET_2".into()),
                ..Default::default()
            },
        )
        .unwrap();

        reg.set(
            "acme",
            "s3://acme-bucket",
            StoreInput {
                endpoint: Some("https://acme.r2.example".into()),
                region: Some("auto".into()),
                access_key_id: Some("AK_ACME".into()),
                secret_access_key: Some("ACME_SECRET".into()),
                is_default: true,
                ..Default::default()
            },
        )
        .unwrap();

        // Plaintext secret never appears on disk.
        let on_disk = std::fs::read_to_string(dir.path().join("stores.json")).unwrap();
        assert!(!on_disk.contains("SUPER_SECRET_1"));
        assert!(!on_disk.contains("SUPER_SECRET_2"));
        assert!(!on_disk.contains("ACME_SECRET"));

        // Longest-prefix match works.
        let ResolvedStore::Options(a) = reg
            .resolve("local", "s3://bucket-a/proj/tables/t.lance")
            .unwrap()
            .unwrap()
        else {
            panic!("expected options");
        };
        assert_eq!(a["aws_access_key_id"], "AK1");
        assert_eq!(a["aws_secret_access_key"], "SUPER_SECRET_1");
        assert_eq!(a["aws_endpoint"], "https://acct1.r2.example");
        assert!(!a.contains_key("allow_http"));

        let ResolvedStore::Options(sp) = reg
            .resolve("local", "s3://bucket-a/special/tables/t.lance")
            .unwrap()
            .unwrap()
        else {
            panic!("expected options");
        };
        assert_eq!(sp["aws_access_key_id"], "AK2");
        assert_eq!(sp["aws_secret_access_key"], "SUPER_SECRET_2");
        assert_eq!(sp["allow_http"], "true");

        // Org isolation: local cannot resolve acme's bucket and vice versa.
        assert!(reg.resolve("local", "s3://acme-bucket/p").unwrap().is_none());
        assert!(reg.resolve("acme", "s3://bucket-a/p").unwrap().is_none());

        // Default store lookup works per org.
        let (def_uri, _) = reg.default_for("acme").unwrap().unwrap();
        assert_eq!(def_uri, "s3://acme-bucket");

        // List never exposes secrets.
        let summaries = reg.list(Some("local")).unwrap();
        assert_eq!(summaries.len(), 2);

        // Unset refuses while default store holds a project.
        let projects = BTreeMap::from([("local.p".into(), "s3://bucket-a/p".into())]);
        assert!(reg.unset("local", "s3://bucket-a", &projects).is_err());
        reg.unset("local", "s3://bucket-a/special", &projects)
            .unwrap();
        assert_eq!(reg.list(Some("local")).unwrap().len(), 1);
    }
}
