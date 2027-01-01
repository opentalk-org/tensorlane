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
    pub project: Map<String, ProjectConfig>,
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

#[derive(Deserialize)]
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

    fn parse(text: &str) -> Result<Self> {
        let config: Self = toml::from_str(text).map_err(|error| invalid(error.to_string()))?;
        if config.backup.is_some() {
            return Err(invalid("[backup] is not available, copy the store or its bucket instead"));
        }
        if config.project.is_empty() {
            return Err(invalid("expected at least one [project.<name>]"));
        }
        if config.certificate_hours == 0 {
            return Err(invalid("certificate_hours has to be at least 1"));
        }
        if let Some(address) = &config.relay_addr {
            check_relay(address)?;
        }
        let fixed =
            config.relay_listen.is_some_and(|address| address.port() != 0) || config.relay_addr.is_some();
        if fixed && config.project.len() > 1 {
            return Err(invalid(
                "every project has a relay of its own, which cannot share an address: leave relay_addr out and give \
                 relay_listen the port 0, or run a server for each project",
            ));
        }
        for (name, project) in &config.project {
            let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
            if name.starts_with('.') || !name.chars().all(plain) || name == CONTROL {
                return Err(invalid(format!("{name:?} cannot name a project")));
            }
            if project.org.as_deref().is_some_and(|org| org != "default") {
                return Err(invalid(format!("project {name}: \"default\" is the only org")));
            }
        }
        Ok(config)
    }

    /// Where the store of a project is.
    pub fn place(&self, name: &str, project: &ProjectConfig) -> Result<Place> {
        let bucket = project.bucket.as_ref().map(|bucket| self.bucket(bucket)).transpose()?;
        Place::of(&self.root.join("stores").join(name), bucket, name)
    }

    fn bucket(&self, name: &str) -> Result<Bucket> {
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

    pub fn certificate_lifetime(&self) -> Duration {
        Duration::from_secs(u64::from(self.certificate_hours) * 3600)
    }

    /// The bucket with the tokens of the server, or `None` for this machine's disk. Replicas share what is in a
    /// bucket.
    fn control_bucket(&self) -> Result<Option<&String>> {
        if let Some(control) = &self.control {
            return Ok(control.bucket.as_ref());
        }
        let mut buckets = self.project.values().map(|project| project.bucket.as_ref());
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
mod tests {
    use super::*;

    const DOCUMENTED: &str = r#"
        root = "./tl-state"
        listen = "127.0.0.1:7750"
        [project.audio]
        org = "default"
        refs = "object"
        [worker.preview]
        labels = ["cpu"]
    "#;

    #[test]
    fn the_documented_example_is_valid() {
        let config = Config::parse(DOCUMENTED).unwrap();
        assert_eq!(config.worker["preview"].labels, ["cpu"]);
        assert!(matches!(config.project["audio"].refs, Some(Backend::Object)));
        config.check_address("127.0.0.1:0".parse().unwrap()).unwrap();
        assert!(config.check_address("0.0.0.0:7750".parse().unwrap()).is_err());
        assert!(config.tls().unwrap().is_none());
    }

    #[test]
    fn what_would_be_ignored_is_an_error() {
        for extra in [
            "[backup]\n",
            "[project.\"a/b\"]\n",
            "[project.control]\n",
            "[project.x]\norg = \"y\"\n",
            "[other]\n",
            "[control]\nplace = \"here\"\n",
        ] {
            assert!(Config::parse(&format!("{DOCUMENTED}\n{extra}")).is_err(), "{extra}");
        }
    }

    #[test]
    fn the_address_of_a_relay_is_a_host_and_a_port() {
        let with = |line: &str| Config::parse(&format!("{line}\n{DOCUMENTED}"));
        for address in ["relay.example.com:7751", "203.0.113.7:1", "[2001:db8::1]:65535"] {
            let config = with(&format!("relay_addr = {address:?}")).unwrap();
            assert_eq!(config.relay_addr.as_deref(), Some(address));
        }
        for address in [
            "",
            "host",
            ":1",
            "host:",
            "host:0",
            "host:65536",
            "host:+1",
            "a@host:1",
            "ho st:1",
            "host:1\n",
            "h\0:1",
            "2001:db8::1:7751",
            "[host]:1",
            "https://host:1",
            "host:1/x",
            "0.0.0.0:7751",
            "[::]:7751",
        ] {
            let text = toml::Value::String(address.into());
            assert!(with(&format!("relay_addr = {text}")).is_err(), "{address:?}");
        }
        assert_eq!(with("relay_listen = \"0.0.0.0:7751\"").unwrap().relay_listen.unwrap().port(), 7751);
        assert!(with("relay_listen = \"host:7751\"").is_err());
    }

    #[test]
    fn projects_cannot_share_the_address_of_a_relay() {
        let with = |line: &str| Config::parse(&format!("{line}\n{DOCUMENTED}\n[project.x]\n"));
        assert!(with("relay_listen = \"0.0.0.0:0\"").is_ok());
        for line in ["relay_listen = \"0.0.0.0:7751\"", "relay_addr = \"host:7751\""] {
            assert!(with(line).err().unwrap().to_string().contains("relay of its own"), "{line}");
        }
    }

    #[test]
    fn the_server_runs_no_code_of_projects_unless_told() {
        let config = Config::parse(DOCUMENTED).unwrap();
        assert!(!config.compute);
        assert_eq!(config.certificate_lifetime(), Duration::from_secs(7 * 24 * 3600));
        let config = Config::parse(&format!("compute = true\ncertificate_hours = 24\n{DOCUMENTED}")).unwrap();
        assert!(config.compute);
        assert_eq!(config.certificate_lifetime(), Duration::from_secs(24 * 3600));
        assert!(Config::parse(&format!("certificate_hours = 0\n{DOCUMENTED}")).is_err());
    }

    #[test]
    fn tokens_of_projects_in_different_places_need_a_place_of_their_own() {
        let of = |projects: &[Option<&str>], control: &str| {
            let mut text = "root = \".\"\nlisten = \"127.0.0.1:0\"\n".to_owned();
            for (index, bucket) in projects.iter().enumerate() {
                let bucket = bucket.map(|bucket| format!("bucket = {bucket:?}\n")).unwrap_or_default();
                text += &format!("[project.p{index}]\n{bucket}");
            }
            Config::parse(&(text + control)).unwrap().control_bucket().map(|bucket| bucket.cloned())
        };
        assert_eq!(of(&[None, None], "").unwrap(), None);
        assert_eq!(of(&[Some("a"), Some("a")], "").unwrap().as_deref(), Some("a"));
        for mixed in [[Some("a"), Some("b")], [Some("a"), None], [None, Some("a")]] {
            assert!(of(&mixed, "").unwrap_err().to_string().contains("[control]"));
            assert_eq!(of(&mixed, "[control]\nbucket = \"c\"\n").unwrap().as_deref(), Some("c"));
            assert_eq!(of(&mixed, "[control]\n").unwrap(), None);
        }
    }

    #[test]
    fn inputs_are_buckets_of_the_configuration() {
        let config = Config::parse(&format!("{DOCUMENTED}\n[project.x]\ninputs = [\"raw\"]\n")).unwrap();
        let missing = config.inputs(&config.project["x"]).unwrap_err().to_string();
        assert!(missing.contains("[bucket.raw]"), "{missing}");
    }
}
