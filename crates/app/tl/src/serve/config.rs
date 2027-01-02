//! The configuration of `tl server`.
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use tl_core::{Map, Result, invalid};
use tl_engine::{Bucket, InputPlace, Place, RefsBackend};
use tl_server::Tls;

use crate::paths::read_private;
use crate::store::BucketConfig;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// State of the server. Paths are relative to the configuration.
    pub root: PathBuf,
    pub listen: SocketAddr,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    /// The address that clients use.
    pub public_url: Option<String>,
    /// Where the relay for nodes that nobody can connect to listens, if not beside the peer of the server.
    pub relay_listen: Option<SocketAddr>,
    /// `<host>:<port>` at which nodes reach the relay, if that is not where it listens.
    pub relay_addr: Option<String>,
    #[serde(default)]
    pub refs: Refs,
    /// Projects with settings of their own. They win over those that the server finds in its storage.
    #[serde(default)]
    pub project: Map<String, ProjectConfig>,
    /// Where new projects go, if not to this machine's disk. It holds projects without saying so.
    pub default_bucket: Option<String>,
    /// Whether code of the projects runs in the server itself, where it could read the keys of the server.
    /// Without it, only workers compute.
    #[serde(default)]
    pub compute: bool,
    /// Where the tokens of the server are, if the projects do not share one place.
    control: Option<ControlConfig>,
    /// How long the certificate of a worker is valid. One that is still welcome gets another in time.
    #[serde(default = "week")]
    certificate_hours: u32,
    /// Workers that may join.
    #[serde(default)]
    pub worker: Map<String, WorkerConfig>,
    #[serde(default)]
    pub bucket: Map<String, BucketConfig>,
    backup: Option<toml::Value>,
}

fn week() -> u32 {
    7 * 24
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlConfig {
    /// One of `[bucket.*]`, or this machine's disk.
    bucket: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refs {
    pub backend: Backend,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    #[default]
    Object,
    Postgres,
}

impl From<Backend> for RefsBackend {
    fn from(backend: Backend) -> Self {
        match backend {
            Backend::Object => Self::Object,
            Backend::Postgres => Self::Postgres,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectConfig {
    org: Option<String>,
    pub refs: Option<Backend>,
    /// One of `[bucket.*]`, or this machine's disk.
    pub bucket: Option<String>,
    /// Some of `[bucket.*]`, whose files its pipelines may read.
    #[serde(default)]
    pub inputs: Vec<String>,
    /// A checkout or a bare repository with the code. Without one the server makes a repository to push to.
    pub source: Option<PathBuf>,
    pub branch: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    #[serde(default)]
    pub labels: Vec<String>,
}

impl ProjectConfig {
    /// One that the configuration does not name.
    pub fn unnamed(bucket: Option<&str>) -> Self {
        Self { bucket: bucket.map(str::to_owned), ..Self::default() }
    }
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).map_err(|error| invalid(format!("{error}: {}", path.display())))?;
        let mut config =
            Self::parse(&text).map_err(|error| invalid(format!("{error}: {}", path.display())))?;
        let base = std::path::absolute(path).map_err(tl_core::runtime)?;
        let base = base.parent().ok_or_else(|| invalid("the configuration has no directory"))?;
        let place = |path: &mut PathBuf| *path = base.join(&path);
        place(&mut config.root);
        config.tls_cert.iter_mut().chain(&mut config.tls_key).for_each(place);
        config.project.values_mut().filter_map(|project| project.source.as_mut()).for_each(place);
        config.bucket.values_mut().for_each(|bucket| place(&mut bucket.credentials));
        Ok(config)
    }

    /// A server of this machine for the projects below `root`, which needs no file.
    pub fn at(root: &Path) -> Result<Self> {
        let config = Self::parse("root = \".\"\nlisten = \"127.0.0.1:8443\"\ncompute = true\n")?;
        Ok(Self { root: std::path::absolute(root).map_err(tl_core::runtime)?, ..config })
    }

    fn parse(text: &str) -> Result<Self> {
        let mut config: Self = toml::from_str(text).map_err(|error| invalid(error.to_string()))?;
        if config.backup.is_some() {
            return Err(invalid("[backup] is not available, copy the store or its bucket instead"));
        }
        if let Some(name) = &config.default_bucket {
            let bucket = config.bucket.get_mut(name);
            let bucket =
                bucket.ok_or_else(|| invalid(format!("default_bucket: there is no [bucket.{name}]")))?;
            if !*bucket.projects.get_or_insert(true) {
                return Err(invalid(format!("default_bucket: [bucket.{name}] says projects = false")));
            }
        }
        if config.certificate_hours == 0 {
            return Err(invalid("certificate_hours has to be at least 1"));
        }
        if let Some(address) = &config.relay_addr {
            check_relay(address)?;
        }
        let fixed =
            config.relay_listen.is_some_and(|address| address.port() != 0) || config.relay_addr.is_some();
        if fixed && config.several() {
            return Err(invalid(
                "every project has a relay of its own, which cannot share an address: leave relay_addr out and give \
                 relay_listen the port 0, or run a server for each project",
            ));
        }
        for (name, project) in &config.project {
            check_name(name)?;
            if project.org.as_deref().is_some_and(|org| org != "default") {
                return Err(invalid(format!("project {name}: \"default\" is the only org")));
            }
        }
        config.check_inputs()?;
        Ok(config)
    }

    /// Fail if a pipeline could read the stores of other projects as its input. A bucket that is neither for stores nor
    /// for tokens is for inputs.
    fn check_inputs(&self) -> Result<()> {
        let control = self.control.as_ref().and_then(|control| control.bucket.as_ref());
        let stores =
            |name| control == Some(name) || self.project.values().any(|it| it.bucket.as_ref() == Some(name));
        let reads = |name| self.project.values().any(|it| it.inputs.contains(name));
        for (name, input) in &self.bucket {
            if !reads(name) && (input.projects == Some(true) || stores(name)) {
                continue;
            }
            for other in self.project_buckets() {
                if self.bucket[other].overlaps(input)? {
                    return Err(invalid(format!(
                        "[bucket.{name}] is for inputs, but overlaps with the projects in [bucket.{other}]: give them \
                         prefixes of their own"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Whether projects come and go while the server runs. One that only names its projects has no others.
    pub fn discovers(&self) -> bool {
        self.project.is_empty() || self.project_buckets().next().is_some()
    }

    /// Whether there may be more than one project.
    pub fn several(&self) -> bool {
        self.project.len() > 1 || self.discovers()
    }

    /// The buckets in which the server finds and makes projects.
    pub fn project_buckets(&self) -> impl Iterator<Item = &str> {
        self.bucket.iter().filter(|(_, bucket)| bucket.projects == Some(true)).map(|(name, _)| name.as_str())
    }

    /// The directory with the stores on this machine, and with what it remembers of the others.
    pub fn stores(&self) -> PathBuf {
        self.root.join("stores")
    }

    /// The repository with the code of a project that names no other one.
    pub fn repository(&self, name: &str) -> PathBuf {
        self.root.join("repositories").join(name)
    }

    /// Where the store of a project is.
    pub fn place(&self, name: &str, project: &ProjectConfig) -> Result<Place> {
        let bucket = project.bucket.as_ref().map(|bucket| self.bucket(bucket)).transpose()?;
        Place::of(&self.stores().join(name), bucket, name)
    }

    pub fn bucket(&self, name: &str) -> Result<Bucket> {
        let config = self.bucket.get(name).ok_or_else(|| invalid(format!("there is no [bucket.{name}]")))?;
        config.open().map_err(|error| invalid(format!("[bucket.{name}]: {error}")))
    }

    /// Files outside the store of a project that its pipelines may read, also those that the environment names.
    pub fn inputs(&self, project: &ProjectConfig) -> Result<Vec<InputPlace>> {
        let mut inputs = crate::store::inputs()?;
        for name in &project.inputs {
            inputs.push(InputPlace::Bucket(self.bucket(name)?));
        }
        Ok(inputs)
    }

    /// Fail if the environment names the stores of projects as an input of all pipelines.
    pub fn check_environment(&self) -> Result<()> {
        for input in crate::store::inputs()? {
            let InputPlace::Bucket(input) = input else { continue };
            for name in self.project_buckets() {
                if self.bucket(name)?.overlaps(&input) {
                    let place = input.location();
                    return Err(invalid(format!(
                        "TL_INPUT_ORIGINS overlaps with the projects in [bucket.{name}]: {place}"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn certificate_lifetime(&self) -> Duration {
        Duration::from_secs(u64::from(self.certificate_hours) * 3600)
    }

    /// The bucket with the tokens of the server, or `None` for this machine's disk. Replicas share what is in a
    /// bucket.
    fn control_bucket(&self) -> Result<Option<&str>> {
        if let Some(control) = &self.control {
            return Ok(control.bucket.as_deref());
        }
        let new = self.discovers().then_some(self.default_bucket.as_deref());
        let buckets = self.project.values().map(|project| project.bucket.as_deref()).chain(new);
        let mut buckets = buckets.chain(self.project_buckets().map(Some));
        let first = buckets.next().flatten();
        if buckets.all(|bucket| bucket == first) {
            return Ok(first);
        }
        Err(invalid(
            "the projects are in different places, so [control] has to say where the tokens of the server are: set \
             its bucket, or leave the section empty for the disk of this machine",
        ))
    }

    pub fn control(&self) -> Result<Place> {
        let bucket = self.control_bucket()?.map(|bucket| self.bucket(bucket)).transpose()?;
        Place::of(&self.root.join(CONTROL), bucket, CONTROL)
    }

    pub fn tls(&self) -> Result<Option<Tls>> {
        let (certificate, key) = match (&self.tls_cert, &self.tls_key) {
            (None, None) => return Ok(None),
            (Some(certificate), Some(key)) => (certificate, key),
            _ => return Err(invalid("tls_cert and tls_key belong together")),
        };
        let read = |path: &Path| {
            std::fs::read(path).map_err(|error| invalid(format!("{error}: {}", path.display())))
        };
        let private = read_private(key)?
            .ok_or_else(|| invalid(format!("there is no private key at {}", key.display())))?;
        Tls::from_pem(&read(certificate)?, &private).map(Some)
    }

    /// Tokens must not cross a network in the clear.
    pub fn check_address(&self, listen: SocketAddr) -> Result<()> {
        let behind_tls = self.public_url.as_ref().is_some_and(|url| url.starts_with("https://"));
        if listen.ip().is_loopback() || self.tls_cert.is_some() || behind_tls {
            return Ok(());
        }
        Err(invalid(format!(
            "{listen} is reachable from other machines: set tls_cert and tls_key, or public_url to the https \
             address of the proxy in front of it"
        )))
    }
}

const CONTROL: &str = "control";
/// Bytes in the name of a project, which becomes that of a file.
const MAX_NAME: usize = 128;

/// Fail unless this can name a project, and with it a directory and a part of an address.
pub fn check_name(name: &str) -> Result<()> {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    let taken = matches!(name, "" | CONTROL | "projects");
    if taken || name.len() > MAX_NAME || name.starts_with('.') || !name.chars().all(plain) {
        return Err(invalid(format!("{name:?} cannot name a project")));
    }
    Ok(())
}

/// Fail unless `address` is `<host>:<port>`, with brackets around an IPv6 address. One that stands for all addresses of
/// a machine leads nowhere.
fn check_relay(address: &str) -> Result<()> {
    let named = |host: &str| {
        !host.is_empty()
            && !host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_unspecified())
            && host.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    let valid = address.rsplit_once(':').is_some_and(|(host, port)| {
        let v6 = host.strip_prefix('[').and_then(|host| host.strip_suffix(']'));
        let host = v6.map_or_else(
            || named(host),
            |host| host.parse::<Ipv6Addr>().is_ok_and(|ip| !ip.is_unspecified()),
        );
        host && port.bytes().all(|byte| byte.is_ascii_digit())
            && port.parse::<u16>().is_ok_and(|port| port > 0)
    });
    if valid {
        Ok(())
    } else {
        Err(invalid(format!("expected relay_addr as <host>:<port>, not {address:?}")))
    }
}

#[cfg(test)]
mod tests;
