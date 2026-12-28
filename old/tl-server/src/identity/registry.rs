//! A listener shares its TLS identity. Each project has one independently
//! fenced authority, even when two projects belong to the same organization.
use super::{Authority, Config, Keys, Map, Path, Result, fs, invalid, runtime, save, token};
use std::{
    os::unix::fs::{DirBuilderExt, MetadataExt},
    sync::Arc,
};

#[derive(Clone, serde::Deserialize)]
pub(super) struct Bucket {
    credentials_file: std::path::PathBuf,
    #[serde(flatten)]
    target: tl_storage::Bucket,
}

pub(super) fn credential(path: &Path, limit: u64) -> Result<String> {
    use std::io::Read;
    let denied = || invalid("expected a private credential file");
    let file = tl_net::private_file(path).map_err(|_| denied())?;
    let mut text = String::new();
    file.take(limit + 1).read_to_string(&mut text).map_err(|_| denied())?;
    if text.len() as u64 > limit {
        return Err(denied());
    }
    Ok(text)
}

impl Bucket {
    fn keys(&self) -> Result<tl_storage::BucketKeys> {
        if !self.credentials_file.is_absolute() {
            return Err(invalid("expected an absolute bucket credentials path"));
        }
        toml::from_str(&credential(&self.credentials_file, 16384)?)
            .map_err(|_| invalid("invalid bucket credentials"))
    }
}

fn private(root: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).recursive(true).create(root).map_err(runtime)?;
    let meta = fs::symlink_metadata(root).map_err(runtime)?;
    if !meta.is_dir() || meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err(invalid("expected private server state directory"));
    }
    Ok(())
}

impl Config {
    /// Validate against the listener root before deriving per-project paths.
    /// A sibling project is part of the same volume failure domain.
    pub(crate) fn external_keys(&self) -> Result<()> {
        let root = self.root.canonicalize().map_err(runtime)?;
        let check = |path: &Path| {
            if !path.is_absolute() || path.canonicalize().map_err(runtime)?.starts_with(&root) {
                return Err(invalid("keep credentials and recovery material outside the server directory"));
            }
            Ok(())
        };
        if let Some(path) = std::env::var_os("TL_KEK_FILE") {
            check(Path::new(&path))?;
        }
        for bucket in self.bucket.values() {
            check(&bucket.credentials_file)?;
        }
        if self.durable() {
            for path in [&self.tls_cert, &self.tls_key, &self.ca, &self.token_file, &self.recovery_archive]
                .into_iter()
                .flatten()
            {
                check(path)?;
            }
            for project in self.project.values().filter(|p| p.durability == "durable") {
                for path in [&project.token_file, &project.recovery_archive].into_iter().flatten() {
                    check(path)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn ui_url(&self, listen: std::net::SocketAddr, project: &str) -> String {
        let endpoint = self.public_url.clone().unwrap_or_else(|| format!("https://{listen}"));
        format!("{}/?project={project}", endpoint.trim_end_matches('/'))
    }

    pub(crate) fn bucket(&self, name: &str) -> Result<tl_storage::R2> {
        let bucket = self.bucket.get(name).ok_or_else(|| invalid("unknown project bucket"))?;
        bucket.target.open(bucket.keys()?, tl_storage::OWNER_REQUESTS, 64 << 20)
    }

    pub(crate) fn owner_objects(
        &self,
        remote: bool,
    ) -> Result<Option<(tl_storage::R2, Option<tl_storage::Delete>)>> {
        if let Some(name) = self.project.values().next().and_then(|p| p.bucket.as_ref()) {
            let bucket = self.bucket.get(name).ok_or_else(|| invalid("unknown project bucket"))?;
            return bucket.target.open_owner(bucket.keys()?, 4, 64 << 20).map(Some);
        }
        Ok(self.objects(remote)?.map(|store| (store, None)))
    }

    pub(crate) fn objects(&self, remote: bool) -> Result<Option<tl_storage::R2>> {
        let project = self.project.values().next().ok_or_else(|| invalid("missing project"))?;
        match &project.bucket {
            Some(name) => Ok(Some(self.bucket(name)?)),
            None if !self.bucket.is_empty() => Err(invalid("select a bucket for each hosted project")),
            None if remote => Ok(Some(tl_storage::R2::open(tl_storage::OWNER_REQUESTS, 64 << 20)?)),
            None => Ok(None),
        }
    }

    fn listener(&self) -> Result<(tl_net::TlsAcceptor, Option<Vec<u8>>)> {
        if let Some(url) = &self.public_url {
            let denied = || invalid("public_url must be an HTTPS origin");
            let uri = url.parse::<hyper::Uri>().map_err(|_| denied())?;
            if uri.scheme_str() != Some("https")
                || uri.host().is_none_or(str::is_empty)
                || uri.path() != "/"
                || uri.query().is_some()
                || uri.port_u16() == Some(0)
                || url.contains(['@', '#', '%', '\\'])
                || url.len() > 2048
            {
                return Err(denied());
            }
        }
        match (&self.tls_cert, &self.tls_key) {
            (Some(cert), Some(key)) => {
                let ca = self.ca.as_ref().map(fs::read).transpose().map_err(runtime)?;
                if let Some(bytes) = &ca {
                    if bytes.len() > 128 << 10 {
                        return Err(invalid("CA bundle exceeds bootstrap size"));
                    }
                    tl_net::ca_pin(bytes)?;
                }
                Ok((tl_net::acceptor(cert, key)?, ca))
            }
            (None, None) if self.listen.ip().is_loopback() && self.ca.is_none() => {
                let (cert, key) = (self.root.join("server.der"), self.root.join("key.der"));
                if !cert.exists() && !self.root.join("bootstrap.token").exists() {
                    let pair = rcgen::generate_simple_self_signed(vec![self.listen.ip().to_string()])
                        .map_err(runtime)?;
                    save(&key, &pair.signing_key.serialize_der())?;
                    save(&cert, pair.cert.der())?;
                }
                Ok((tl_net::acceptor(&cert, &key)?, Some(fs::read(cert).map_err(runtime)?)))
            }
            _ => Err(invalid("configure tls_cert and tls_key")),
        }
    }

    pub(crate) fn registry(mut self) -> Result<Map<String, Authority>> {
        if self.project.is_empty() {
            return Err(invalid("missing project"));
        }
        let projects = self.root.join("projects");
        let nested = self.project.len() > 1 || projects.try_exists().map_err(runtime)?;
        if nested && (self.postgres.is_some() || self.recovery_archive.is_some() || self.token_file.is_some())
        {
            return Err(invalid("configure database, archive and owner credentials per project"));
        }
        if nested && self.root.join("scope").try_exists().map_err(runtime)? {
            return Err(invalid("move the single-project state into projects/<name> before adding projects"));
        }
        private(&self.root)?;
        self.external_keys()?;
        let (tls, ca) = self.listener()?;
        if nested {
            private(&projects)?;
        }
        let mut owners = tl_core::Set::new();
        let mut registry = Map::new();
        for (name, mut project) in self.project {
            if !nested
                && (project.postgres.is_some()
                    || project.recovery_archive.is_some()
                    || project.token_file.is_some())
            {
                return Err(invalid(
                    "use top-level database, archive and token_file for single-project state",
                ));
            }
            let mut bucket = Map::new();
            if !self.bucket.is_empty() {
                let key =
                    project.bucket.as_ref().ok_or_else(|| invalid("select a bucket for each project"))?;
                bucket.insert(
                    key.clone(),
                    self.bucket.get(key).ok_or_else(|| invalid("unknown project bucket"))?.clone(),
                );
            }
            let config = Config {
                bucket,
                root: if nested { projects.join(&name) } else { self.root.clone() },
                listen: self.listen,
                relay_listen: self.relay_listen,
                worker: self.worker.clone(),
                tls_key: self.tls_key.clone(),
                tls_cert: self.tls_cert.clone(),
                ca: self.ca.clone(),
                public_url: self.public_url.clone(),
                token_file: project.token_file.take().or(self.token_file.take()),
                postgres: project.postgres.take().or(self.postgres.take()),
                recovery_archive: project.recovery_archive.take().or(self.recovery_archive.take()),
                project: Map::from([(name.clone(), project)]),
                backup: None,
            };
            let scope = config.scope()?;
            private(&config.root)?;
            let binding = config.root.join("scope");
            if !binding.exists() {
                save(&binding, scope.as_bytes())?;
            }
            if fs::read_to_string(binding).map_err(runtime)? != scope {
                return Err(invalid("server state belongs to another project or organization"));
            }
            let file = config.root.join("bootstrap.token");
            if config.token_file.is_none() && !file.exists() {
                let credential = serde_json::json!({
                    "token":token()?, "ca":ca, "project":name,
                    "url":config.public_url.as_deref().unwrap_or_default()
                });
                save(&file, credential.to_string().as_bytes())?;
            }
            let bootstrap = config.bootstrap(nested)?;
            if !owners.insert(bootstrap.principal.clone()) {
                return Err(invalid("projects must have independent owner credentials"));
            }
            let principal = bootstrap.principal.clone();
            let keys = Arc::new(Keys::hosted(config.root.clone(), principal, scope.clone()));
            registry.insert(name, Authority { keys, config, tls: tls.clone(), scope, bootstrap });
        }
        Ok(registry)
    }
}

impl Authority {
    pub fn open(path: &Path) -> Result<Self> {
        let config = Config::read(path)?;
        config.scope()?;
        Ok(config.registry()?.pop_first().unwrap().1)
    }
}

#[cfg(test)]
#[path = "tests/registry.rs"]
mod tests;
