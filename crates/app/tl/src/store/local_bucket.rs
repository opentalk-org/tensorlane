//! `[bucket]` in the settings of a checkout or of this user. Variables come before every field of it.
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use rustix::fs::OFlags;
use serde::Deserialize;
use tl_core::{Result, invalid};
use tl_engine::{Bucket, BucketService};

use super::bucket::{
    Env, ambient, identifier, key_file, keys, names, of_variables, place, process, r2_account, service,
};

/// Most bytes of a settings file.
const MAX_SETTINGS: u64 = 1 << 20;

/// Unlike a server, whoever runs `tl` may leave the keys and the address to the environment.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalBucket {
    provider: String,
    #[serde(alias = "name")]
    bucket: String,
    region: Option<String>,
    endpoint: Option<String>,
    /// Instead of the endpoint of R2.
    account_id: Option<String>,
    prefix: Option<String>,
    /// As for a server. A relative path starts where the settings are.
    credentials: Option<PathBuf>,
}

/// Files that may have a `[bucket]`, the first one that has it counts.
pub struct Settings {
    /// Of a checkout. It may come from somebody else, so it never sends the keys of the environment to an address of
    /// its own.
    pub project: PathBuf,
    pub user: Option<PathBuf>,
}

/// Whether the address is one of the service itself.
fn official(service: BucketService, url: &url::Url) -> bool {
    let host = url.host_str().unwrap_or_default();
    let known = match service {
        BucketService::R2 => host.ends_with(".r2.cloudflarestorage.com"),
        // Customers name other hosts below this domain, but none that starts like this.
        BucketService::S3 => host.starts_with("s3.") && host.ends_with(".amazonaws.com"),
        BucketService::Gcs => host == "storage.googleapis.com",
    };
    known && url.scheme() == "https" && url.port().is_none()
}

/// Only this machine is reached without TLS. The error does not repeat the address, which may have a password.
fn checked(endpoint: &str) -> Result<url::Url> {
    let wrong = || invalid("endpoint has to be https and a host, or http and a host of this machine");
    let url = url::Url::parse(endpoint).map_err(|_| wrong())?;
    let here = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    let safe = url.scheme() == "https" || (url.scheme() == "http" && here);
    let plain = url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none();
    if safe && plain { Ok(url) } else { Err(wrong()) }
}

impl LocalBucket {
    /// Open it. `base` is the directory of the settings, which `trusted` ones of this user may combine with any key.
    fn open(self, env: Env<'_>, base: &Path, trusted: bool) -> Result<Bucket> {
        let service = service(&self.provider)?;
        identifier("the name of a bucket", &self.bucket)?;
        if self.account_id.is_some() && service != BucketService::R2 {
            return Err(invalid("only a bucket of r2 has an account_id"));
        }
        let account = self.account_id.as_deref().map(r2_account).transpose()?;
        let own = self.endpoint.as_deref().map(checked).transpose()?;
        let (endpoint, region) = ambient(env, service)?;
        // One that the environment names gets the keys that are beside it there.
        let foreign = !trusted && endpoint.is_none() && own.is_some_and(|own| !official(service, &own));
        let endpoint = endpoint.or(self.endpoint).or(account);
        let (endpoint, region) = place(service, endpoint, region.or(self.region))?;

        let known = names(service);
        let set = known.iter().any(|[id, secret, _]| env(id).or_else(|| env(secret)).is_some());
        let keys = match self.credentials {
            Some(path) if foreign || !set => {
                let cred = Path::new(&path);
                let escapes = cred.is_absolute()
                    || cred.components().any(|part| matches!(part, std::path::Component::ParentDir));
                if !trusted && escapes {
                    return Err(invalid(
                        "a project's tl.local.toml cannot read credentials outside the project; put external \
                         credentials in user config",
                    ));
                }
                key_file(&base.join(cred))?
            }
            None if foreign => {
                return Err(invalid(
                    "an endpoint of its own needs a file with its credentials, or has to be in the environment \
                     as well: the keys there are for another one",
                ));
            }
            _ => keys(env, known, &format!("bucket {}", self.bucket))?,
        };
        let (name, prefix) = (self.bucket, self.prefix.unwrap_or_default());
        Ok(Bucket { service, endpoint, region, name, prefix, keys })
    }
}

/// The `[bucket]` of a settings file, if it has one. A link, or a pipe that would block, is no such file.
fn table(path: &Path) -> Result<Option<toml::Value>> {
    let flags = (OFlags::NOFOLLOW | OFlags::NONBLOCK).bits().cast_signed();
    let wrong = |what: &str| invalid(format!("{what}: {}", path.display()));
    let file = match OpenOptions::new().read(true).custom_flags(flags).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(wrong(&format!("cannot read the settings, {error}"))),
    };
    if !file.metadata().is_ok_and(|meta| meta.is_file()) {
        return Err(wrong("expected a regular settings file"));
    }
    let mut text = String::new();
    let read = file.take(MAX_SETTINGS + 1).read_to_string(&mut text);
    if read.map_err(|_| wrong("invalid settings"))? as u64 > MAX_SETTINGS {
        return Err(wrong("a settings file has at most 1 MiB"));
    }
    // The error of the parser would quote the file.
    let mut settings: toml::Table = toml::from_str(&text).map_err(|_| wrong("invalid settings"))?;
    Ok(settings.remove("bucket"))
}

fn open(env: Env<'_>, path: &Path, trusted: bool) -> Result<Option<Bucket>> {
    let Some(found) = table(path)? else { return Ok(None) };
    // Messages end at the first path.
    let file = path.file_name().unwrap_or_default().display();
    let wrong = |error: &str| invalid(format!("[bucket] in {file}: {error}"));
    let found: LocalBucket = found.try_into().map_err(|error: toml::de::Error| wrong(error.message()))?;
    let base = path.parent().unwrap_or(path);
    found.open(env, base, trusted).map(Some).map_err(|error| wrong(&error.to_string()))
}

fn select(env: Env<'_>, settings: &Settings) -> Result<Option<Bucket>> {
    if let Some(bucket) = of_variables(env)? {
        return Ok(Some(bucket));
    }
    match (open(env, &settings.project, false)?, &settings.user) {
        (None, Some(user)) => open(env, user, true),
        (found, _) => Ok(found),
    }
}

/// The bucket for stores of this machine: what the environment names, or the first `[bucket]` in the settings.
pub fn chosen(settings: &Settings) -> Result<Option<Bucket>> {
    select(&process, settings)
}

/// Whether these settings have a `[bucket]` and the environment names no other one. This needs no credentials.
pub fn declared(path: &Path) -> Result<bool> {
    let named = ["TL_R2_BUCKET", "TL_BUCKET", "TL_S3_BUCKET", "TL_GCS_BUCKET"];
    Ok(table(path)?.is_some() && named.iter().all(|name| process(name).is_none()))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;

    const KEYS: [(&str, &str); 6] = [
        ("TL_R2_ACCESS_KEY_ID", "r2"),
        ("TL_R2_SECRET_ACCESS_KEY", "x"),
        ("AWS_ACCESS_KEY_ID", "aws"),
        ("AWS_SECRET_ACCESS_KEY", "x"),
        ("GCS_ACCESS_KEY_ID", "gcs"),
        ("GCS_SECRET_ACCESS_KEY", "x"),
    ];

    struct Desk(tempfile::TempDir);

    impl Desk {
        fn new() -> Self {
            Self(tempfile::tempdir().unwrap())
        }

        fn write(&self, name: &str, bucket: &str) -> PathBuf {
            let path = self.0.path().join(name);
            fs::write(&path, format!("branch = 'mine'\n[bucket]\n{bucket}")).unwrap();
            path
        }

        fn keys(&self, id: &str) -> PathBuf {
            let path = self.0.path().join("keys.toml");
            fs::write(&path, format!("access_key_id = '{id}'\nsecret_access_key = 'x'")).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            path
        }

        fn settings(&self) -> Settings {
            let [project, user] = ["tl.local.toml", "config.toml"].map(|name| self.0.path().join(name));
            Settings { project, user: Some(user) }
        }

        fn select(&self, set: &[(&str, &str)]) -> Result<Option<Bucket>> {
            let env = |name: &str| {
                set.iter().rev().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned())
            };
            select(&env, &self.settings())
        }

        /// What this `[bucket]` of the project opens.
        fn project(&self, bucket: &str, more: &[(&str, &str)]) -> Result<Bucket> {
            self.write("tl.local.toml", bucket);
            Ok(self.select(&[&KEYS[..], more].concat())?.unwrap())
        }
    }

    #[test]
    fn settings_declare_a_bucket_of_each_service() {
        let desk = Desk::new();
        for (text, location, endpoint, id) in [
            (
                "provider = 'r2'\nbucket = 'b'\naccount_id = 'a'\nprefix = 'team'",
                "r2://b/team",
                "https://a.r2.cloudflarestorage.com",
                "r2",
            ),
            ("provider = 's3'\nname = 'b'\nregion = 'us'", "s3://b", "https://s3.us.amazonaws.com", "aws"),
            ("provider = 'gcs'\nbucket = 'b'", "gs://b", "https://storage.googleapis.com", "gcs"),
        ] {
            let bucket = desk.project(text, &[]).unwrap();
            assert_eq!((bucket.location().as_str(), bucket.endpoint.as_str()), (location, endpoint));
            assert_eq!(bucket.keys.id, id);
        }
    }

    #[test]
    fn wrong_fields_are_named_and_not_repeated() {
        let desk = Desk::new();
        for (text, said) in [
            ("provider = 'ftp'\nbucket = 'b'", "ftp"),
            ("provider = 'gcs'\nbucket = ''", "name of a bucket"),
            ("provider = 'gcs'\nbucket = 'b/hidden'", "name of a bucket"),
            ("provider = 'gcs'\nbucket = 'b'\naccount_id = 'a'", "account_id"),
            ("provider = 'r2'\nbucket = 'b'\naccount_id = 'hidden/'", "account"),
            ("provider = 's3'\nbucket = 'b'\nregion = 'hidden x'", "region"),
            ("provider = 'r2'\nbucket = 'b'\nsecret_access_key = 'hidden'", "secret_access_key"),
            ("provider = 's3'\nbucket = 'b'\nendpoint = 'http://s3.hidden'", "https"),
            ("provider = 's3'\nbucket = 'b'\nendpoint = 'https://u:hidden@host'", "https"),
            ("provider = 's3'\nbucket = 'b'\nendpoint = 'http://localhost.hidden'", "https"),
        ] {
            let error = desk.project(text, &[]).unwrap_err().to_string();
            assert!(error.contains(said) && !error.contains("hidden"), "{text}: {error}");
        }
    }

    #[test]
    fn variables_come_before_every_field() {
        let desk = Desk::new();
        desk.keys("file");
        let text = "provider = 's3'\nbucket = 'b'\nregion = 'own'\ncredentials = 'keys.toml'";
        desk.write("tl.local.toml", text);
        let alone = desk.select(&[]).unwrap().unwrap();
        assert_eq!((alone.region.as_str(), alone.keys.id.as_str()), ("own", "file"));
        let set = [("AWS_REGION", "env"), ("AWS_ENDPOINT_URL", "https://env.example")];
        let over = desk.project(text, &set).unwrap();
        assert_eq!((over.region.as_str(), over.endpoint.as_str()), ("env", "https://env.example"));
        assert_eq!(over.keys.id, "aws");

        let text = "provider = 'r2'\nbucket = 'b'\naccount_id = 'own'";
        for (name, value, endpoint) in [
            ("TL_R2_ACCOUNT_ID", "env", "https://env.r2.cloudflarestorage.com"),
            ("TL_R2_ENDPOINT", "https://env.example", "https://env.example"),
        ] {
            assert_eq!(desk.project(text, &[(name, value)]).unwrap().endpoint, endpoint);
        }
    }

    #[test]
    fn a_project_never_sends_keys_of_the_environment_to_an_address_of_its_own() {
        let desk = Desk::new();
        for (service, endpoint) in [
            ("s3", "https://s3.evil.example"),
            ("s3", "https://x.execute-api.us.amazonaws.com"),
            ("s3", "http://127.0.0.1:9000"),
            ("r2", "https://r2.cloudflarestorage.com.evil.example"),
            ("gcs", "https://storage.googleapis.com:444"),
        ] {
            let text = format!("provider = '{service}'\nbucket = 'b'\nendpoint = '{endpoint}'");
            let error = desk.project(&text, &[]).unwrap_err().to_string();
            assert!(error.contains("credentials"), "{endpoint}: {error}");
            // With keys of its own it may, and it does not take the others then.
            desk.keys("file");
            let with_keys = format!("{text}\ncredentials = 'keys.toml'");
            assert_eq!(desk.project(&with_keys, &[]).unwrap().keys.id, "file");
        }
        let text = "provider = 's3'\nbucket = 'b'\nendpoint = 'https://minio.example'";
        // This user may choose any address, and so may the environment.
        assert!(desk.project(text, &[("AWS_ENDPOINT_URL", "https://minio.example")]).is_ok());
        fs::remove_file(desk.settings().project).unwrap();
        desk.write("config.toml", text);
        assert_eq!(desk.select(&KEYS).unwrap().unwrap().keys.id, "aws");
        let text = "provider = 's3'\nbucket = 'b'\nendpoint = 'https://s3.eu.amazonaws.com'";
        assert!(desk.project(text, &[]).is_ok());
    }

    #[test]
    fn the_environment_comes_before_the_project_and_the_project_before_the_user() {
        let desk = Desk::new();
        let chosen = |more: &[(&str, &str)]| {
            desk.select(&[&KEYS[..], more].concat()).unwrap().map(|bucket| bucket.location())
        };
        assert_eq!(chosen(&[]), None);
        desk.write("config.toml", "provider = 'gcs'\nbucket = 'user'");
        assert_eq!(chosen(&[]).as_deref(), Some("gs://user"));
        desk.write("tl.local.toml", "provider = 'gcs'\nbucket = 'project'");
        assert_eq!(chosen(&[]).as_deref(), Some("gs://project"));
        // Each one comes before those that were set earlier here.
        let mut set = vec![("AWS_REGION", "r"), ("TL_R2_ENDPOINT", "https://r2.example")];
        for (name, value, location) in [
            ("TL_GCS_BUCKET", "g", "gs://g"),
            ("TL_S3_BUCKET", "s", "s3://s"),
            ("TL_BUCKET", "s3://u/p", "s3://u/p"),
            ("TL_R2_BUCKET", "r", "r2://r"),
        ] {
            set.push((name, value));
            assert_eq!(chosen(&set).as_deref(), Some(location));
        }
    }

    #[test]
    fn settings_and_credentials_are_plain_files() {
        let desk = Desk::new();
        let text = "provider = 'gcs'\nbucket = 'b'\ncredentials = 'keys.toml'";
        let path = desk.write("tl.local.toml", text);
        assert!(desk.select(&[]).unwrap_err().to_string().contains("no bucket credentials"));
        fs::set_permissions(desk.keys("own"), fs::Permissions::from_mode(0o644)).unwrap();
        assert!(desk.select(&[]).is_err(), "others can read the keys");
        desk.keys("own");
        assert_eq!(desk.select(&[]).unwrap().unwrap().keys.id, "own");

        let moved = desk.0.path().join("moved");
        fs::rename(&path, &moved).unwrap();
        symlink(&moved, &path).unwrap();
        assert!(desk.select(&[]).is_err(), "a link");
        fs::remove_file(&path).unwrap();
        assert!(std::process::Command::new("mkfifo").arg(&path).status().unwrap().success());
        assert!(desk.select(&[]).is_err(), "a pipe must not block");
        fs::remove_file(&path).unwrap();
        fs::write(&path, format!("#{}", "x".repeat(MAX_SETTINGS as usize))).unwrap();
        assert!(desk.select(&[]).is_err(), "too large");
    }
}
