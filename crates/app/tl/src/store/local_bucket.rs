//! `[bucket]` and `[bucket.<name>]` in the settings of a checkout or of this user. Variables come before every field of
//! `[bucket]`, the default store. A profile is for an account of its own, so they only place one that says nothing about
//! that account.
use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};

use rustix::fs::{Mode, OFlags, openat};
use rustix::io::Errno;
use serde::Deserialize;
use tl_cli::bucket_profile;
use tl_core::{Error, Result, invalid};
use tl_engine::{Bucket, BucketService};

use tl_server::Wiped;

use super::bucket::{
    Env, ambient, identifier, key_file, keys, keys_in, names, of_variables, place, process, r2_account,
    service,
};
use crate::paths::read_opened;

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

/// Files that may have a `[bucket]` or profiles below it.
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

/// The contents of a private file below `base`, or `None` if there is no such file. No part of `path` may lead out of
/// there: each is opened in the directory before it, where a link is an error.
fn read_below(base: &Path, path: &Path) -> Result<Option<Wiped<Vec<u8>>>> {
    let outside = || {
        invalid(
            "a project's tl.local.toml cannot read credentials outside the project or behind a link; put external \
             credentials in user config",
        )
    };
    let parts = path.components().filter(|part| *part != Component::CurDir);
    let parts = parts.map(|part| if let Component::Normal(name) = part { Ok(name) } else { Err(outside()) });
    let parts = parts.collect::<Result<Vec<_>>>()?;
    let (name, dirs) = parts.split_last().ok_or_else(outside)?;
    let read = || {
        let mut dir = File::open(base)?;
        for part in dirs {
            let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::DIRECTORY | OFlags::CLOEXEC;
            dir = openat(&dir, *part, flags, Mode::empty())?.into();
        }
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        Ok::<_, std::io::Error>(File::from(openat(&dir, *name, flags, Mode::empty())?))
    };
    match read() {
        Ok(file) => read_opened(file, &base.join(path)).map(Some),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        // What a link is called here depends on the system and on what was expected.
        Err(error)
            if [Errno::LOOP, Errno::NOTDIR]
                .iter()
                .any(|link| error.raw_os_error() == Some(link.raw_os_error())) =>
        {
            Err(outside())
        }
        Err(error) => Err(invalid(format!("cannot read the credentials, {error}"))),
    }
}

impl LocalBucket {
    /// Open it. `base` is the directory of the settings, which `trusted` ones of this user may combine with any key.
    /// The address and region of the environment are for the account there, so a `named` one only has them if it says
    /// nothing at all about its own.
    fn open(self, env: Env<'_>, base: &Path, trusted: bool, named: bool) -> Result<Bucket> {
        let service = service(&self.provider)?;
        identifier("the name of a bucket", &self.bucket)?;
        if self.account_id.is_some() && service != BucketService::R2 {
            return Err(invalid("only a bucket of r2 has an account_id"));
        }
        let account = self.account_id.as_deref().map(r2_account).transpose()?;
        let own = self.endpoint.as_deref().map(checked).transpose()?;
        let address = self.endpoint.or(account);
        let apart = named && (self.credentials.is_some() || address.is_some() || self.region.is_some());
        let (endpoint, region) = if apart { (None, None) } else { ambient(env, service)? };
        if named && let Some(endpoint) = &endpoint {
            checked(endpoint)?;
        }
        // One that the environment names gets the keys that are beside it there.
        let foreign =
            !trusted && (named || endpoint.is_none()) && own.is_some_and(|own| !official(service, &own));
        let (endpoint, region) = match named {
            true => (address.or(endpoint), self.region.or(region)),
            false => (endpoint.or(address), region.or(self.region)),
        };
        if named && endpoint.is_none() {
            match service {
                BucketService::R2 => {
                    return Err(invalid(
                        "a bucket of r2 needs its endpoint or account_id, and only without credentials and a region \
                         of its own those of TL_R2_ENDPOINT or TL_R2_ACCOUNT_ID",
                    ));
                }
                BucketService::S3 if region.is_none() => {
                    return Err(invalid(
                        "a bucket of s3 needs its region or endpoint, and only without credentials of its own those \
                         of AWS_REGION or AWS_ENDPOINT_URL",
                    ));
                }
                _ => {}
            }
        }
        let (endpoint, region) = place(service, endpoint, region)?;

        let known = names(service);
        let set = known.iter().any(|[id, secret, _]| env(id).or_else(|| env(secret)).is_some());
        let keys = match self.credentials {
            Some(path) if named || foreign || !set => {
                let file = base.join(&path);
                if trusted { key_file(&file)? } else { keys_in(read_below(base, &path)?, &file)? }
            }
            None if foreign && named => {
                return Err(invalid(
                    "an endpoint of its own needs a file with its credentials: the keys of the environment are for \
                     another one",
                ));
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

/// What a settings file has under `bucket`.
#[derive(Default)]
struct Declared {
    /// The fields of `[bucket]` itself.
    default: Option<toml::Table>,
    /// Each `[bucket.<name>]`.
    profiles: toml::Table,
}

/// The buckets of a settings file. A link, or a pipe that would block, is no such file.
fn buckets(path: &Path) -> Result<Declared> {
    let flags = (OFlags::NOFOLLOW | OFlags::NONBLOCK).bits().cast_signed();
    let wrong = |what: &str| invalid(format!("{what}: {}", path.display()));
    let file = match OpenOptions::new().read(true).custom_flags(flags).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Declared::default()),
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
    let fields = match settings.remove("bucket") {
        None => return Ok(Declared::default()),
        Some(toml::Value::Table(fields)) => fields,
        Some(_) => return Err(wrong("bucket has to be a table in the settings")),
    };
    let (profiles, own): (toml::Table, toml::Table) =
        fields.into_iter().partition(|(_, value)| value.is_table());
    for name in profiles.keys() {
        bucket_profile(name).map_err(|error| wrong(&format!("a table below [bucket]: {error}")))?;
    }
    // A table with nothing but profiles says nothing about the default store.
    let default = Some(own).filter(|own| !own.is_empty() || profiles.is_empty());
    Ok(Declared { default, profiles })
}

/// Open what `path` has as `[bucket]`, or as the profile `name`.
fn opened(
    env: Env<'_>,
    path: &Path,
    name: Option<&str>,
    found: toml::Value,
    trusted: bool,
) -> Result<Bucket> {
    // Messages end at the first path.
    let file = path.file_name().unwrap_or_default().display();
    let title = name.map_or_else(|| "bucket".to_owned(), |name| format!("bucket.{name}"));
    let wrong = |error: &str| invalid(format!("[{title}] in {file}: {error}"));
    let found: LocalBucket = found.try_into().map_err(|error: toml::de::Error| wrong(error.message()))?;
    let base = path.parent().unwrap_or(path);
    found.open(env, base, trusted, name.is_some()).map_err(|error| wrong(&error.to_string()))
}

fn open(env: Env<'_>, path: &Path, trusted: bool) -> Result<Option<Bucket>> {
    let found = buckets(path)?.default;
    found.map(|found| opened(env, path, None, found.into(), trusted)).transpose()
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

fn find(env: Env<'_>, name: &str, settings: &Settings) -> Result<Bucket> {
    bucket_profile(name)?;
    let user = settings.user.as_deref().map(|path| (path, true));
    for (path, trusted) in user.into_iter().chain([(settings.project.as_path(), false)]) {
        if let Some(found) = buckets(path)?.profiles.remove(name) {
            return opened(env, path, Some(name), found, trusted);
        }
    }
    Err(Error::NotFound(format!(
        "there is no [bucket.{name}] in the config.toml of this user or the tl.local.toml of this project"
    )))
}

/// The bucket of `[bucket.<name>]`. That of the user comes first, so that no checkout can take its name.
pub fn named(name: &str, settings: &Settings) -> Result<Bucket> {
    find(&process, name, settings)
}

/// Whether these settings have a `[bucket]` and the environment names no other one. This needs no credentials.
pub fn declared(path: &Path) -> Result<bool> {
    let named = ["TL_R2_BUCKET", "TL_BUCKET", "TL_S3_BUCKET", "TL_GCS_BUCKET"];
    Ok(buckets(path)?.default.is_some() && named.iter().all(|name| process(name).is_none()))
}

#[cfg(test)]
mod tests;
