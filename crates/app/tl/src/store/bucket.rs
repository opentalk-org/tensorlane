//! Credentials of buckets. Each service has its own, and they stay in this process.
use std::path::{Path, PathBuf};

use serde::Deserialize;
use tl_core::{Error, Result, invalid};
use tl_engine::{Bucket, BucketKeys, BucketService};

use crate::paths::read_private;
use tl_server::Wiped;

/// Looks up a variable of the environment.
pub(super) type Env<'a> = &'a dyn Fn(&str) -> Option<String>;
/// Names of an access key, its secret and its session token.
pub(super) type Names = [&'static str; 3];

const R2: &[Names] = &[["TL_R2_ACCESS_KEY_ID", "TL_R2_SECRET_ACCESS_KEY", "TL_R2_SESSION_TOKEN"]];
const S3: &[Names] = &[
    ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"],
    ["TL_S3_ACCESS_KEY_ID", "TL_S3_SECRET_ACCESS_KEY", "TL_S3_SESSION_TOKEN"],
];
const GCS: &[Names] = &[
    ["GCS_ACCESS_KEY_ID", "GCS_SECRET_ACCESS_KEY", "GCS_SESSION_TOKEN"],
    [
        "GOOGLE_STORAGE_HMAC_ACCESS_KEY_ID",
        "GOOGLE_STORAGE_HMAC_SECRET_ACCESS_KEY",
        "GOOGLE_STORAGE_HMAC_SESSION_TOKEN",
    ],
    ["TL_GCS_ACCESS_KEY_ID", "TL_GCS_SECRET_ACCESS_KEY", "TL_GCS_SESSION_TOKEN"],
];

/// `[bucket.<name>]` of a server configuration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BucketConfig {
    /// `r2`, `s3` or `gcs`.
    pub provider: String,
    pub name: String,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub prefix: Option<String>,
    /// A private TOML file with `access_key_id`, `secret_access_key` and perhaps `session_token`.
    pub credentials: PathBuf,
    /// Whether the server finds and makes projects below the prefix. Without it, pipelines may only read there.
    pub projects: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyFile {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

pub(super) fn process(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The first of these keys that is there. Parts of two of them never mix.
pub(super) fn keys(env: Env<'_>, known: &[Names], place: &str) -> Result<BucketKeys> {
    // Whoever has another way to the bucket can tell this from a mistake.
    let missing = |name: &str| Error::NotFound(format!("{name} is not set, but {place} needs it"));
    let [id, secret, session] =
        known.iter().find(|[id, secret, _]| env(id).or_else(|| env(secret)).is_some()).unwrap_or(&known[0]);
    Ok(BucketKeys {
        id: env(id).ok_or_else(|| missing(id))?,
        secret: env(secret).ok_or_else(|| missing(secret))?,
        session: env(session),
    })
}

/// The keys in a private file.
pub(super) fn key_file(path: &Path) -> Result<BucketKeys> {
    keys_in(read_private(path)?, path)
}

/// The keys in the contents of the file `path`, if there is one.
pub(super) fn keys_in(text: Option<Wiped<Vec<u8>>>, path: &Path) -> Result<BucketKeys> {
    let place = path.display();
    let text = text.ok_or_else(|| invalid(format!("there are no bucket credentials at {place}")))?;
    let text = std::str::from_utf8(&text).map_err(|_| invalid("bucket credentials are not UTF-8"))?;
    // The error of the parser would quote the file.
    let KeyFile { access_key_id: id, secret_access_key: secret, session_token: session } =
        toml::from_str(text).map_err(|_| invalid(format!("invalid bucket credentials in {place}")))?;
    Ok(BucketKeys { id, secret, session })
}

pub(super) fn service(provider: &str) -> Result<BucketService> {
    match provider {
        "r2" => Ok(BucketService::R2),
        "s3" => Ok(BucketService::S3),
        "gcs" => Ok(BucketService::Gcs),
        other => Err(invalid(format!("unknown bucket provider {other}, use r2, s3 or gcs"))),
    }
}

/// The variables with the keys of a service.
pub(super) fn names(service: BucketService) -> &'static [Names] {
    match service {
        BucketService::R2 => R2,
        BucketService::S3 => S3,
        BucketService::Gcs => GCS,
    }
}

/// A name that becomes a part of an address, and so must not change the rest of it. The error does not repeat it.
pub(super) fn identifier(what: &str, text: &str) -> Result<()> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"._-".contains(&byte);
    if text.is_empty() || !text.bytes().all(plain) {
        return Err(invalid(format!("{what} has to be letters, digits, dots, hyphens and underscores")));
    }
    Ok(())
}

pub(super) fn r2_account(account: &str) -> Result<String> {
    identifier("the account of a bucket of R2", account)?;
    Ok(format!("https://{account}.r2.cloudflarestorage.com"))
}

/// The address and the region that the environment has for a service.
pub(super) fn ambient(env: Env<'_>, service: BucketService) -> Result<(Option<String>, Option<String>)> {
    Ok(match service {
        BucketService::R2 => {
            let account = || env("TL_R2_ACCOUNT_ID").map(|account| r2_account(&account)).transpose();
            (env("TL_R2_ENDPOINT").map_or_else(account, |endpoint| Ok(Some(endpoint)))?, None)
        }
        BucketService::S3 => (
            env("AWS_ENDPOINT_URL").or_else(|| env("TL_S3_ENDPOINT")),
            env("AWS_REGION").or_else(|| env("TL_S3_REGION")),
        ),
        BucketService::Gcs => (None, None),
    })
}

/// The address and region of a service, as far as they are known.
pub(super) fn place(
    service: BucketService,
    endpoint: Option<String>,
    region: Option<String>,
) -> Result<(String, String)> {
    if let Some(region) = &region {
        identifier("the region of a bucket", region)?;
    }
    let region_or_auto = || region.clone().unwrap_or_else(|| "auto".into());
    Ok(match (service, endpoint, &region) {
        (BucketService::R2, Some(endpoint), _) => (endpoint, region_or_auto()),
        (BucketService::R2, None, _) => {
            return Err(invalid("a bucket of R2 needs TL_R2_ENDPOINT or TL_R2_ACCOUNT_ID"));
        }
        (BucketService::Gcs, endpoint, _) => {
            (endpoint.unwrap_or_else(|| "https://storage.googleapis.com".into()), region_or_auto())
        }
        // Other services with the same API do not look at the region, but want the usual one in signatures.
        (BucketService::S3, Some(endpoint), None) => (endpoint, "us-east-1".into()),
        (BucketService::S3, Some(endpoint), Some(region)) => (endpoint, region.clone()),
        (BucketService::S3, None, Some(region)) => {
            (format!("https://s3.{region}.amazonaws.com"), region.clone())
        }
        (BucketService::S3, None, None) => {
            return Err(invalid("a bucket of S3 needs its region, for example in AWS_REGION"));
        }
    })
}

fn of_env(env: Env<'_>, service: BucketService, name: &str, prefix: &str) -> Result<Bucket> {
    identifier("the name of a bucket", name)?;
    // Messages lose everything after the slashes of an address.
    let at = format!("bucket {name}");
    // First, as somebody without any of this lacks the keys above all.
    let keys = keys(env, names(service), &at)?;
    let (endpoint, region) = ambient(env, service)?;
    let (endpoint, region) =
        place(service, endpoint, region).map_err(|error| invalid(format!("{at}: {error}")))?;
    Ok(Bucket { service, endpoint, region, name: name.to_owned(), prefix: prefix.to_owned(), keys })
}

/// The address may have a password in it by mistake, so no error repeats it.
fn at_url(env: Env<'_>, url: &str) -> Result<Bucket> {
    let wrong = || invalid("the address of a bucket has to be r2, s3 or gs, its name and perhaps a prefix");
    let parsed = url::Url::parse(url).map_err(|_| wrong())?;
    let service = match parsed.scheme() {
        "r2" => BucketService::R2,
        "s3" => BucketService::S3,
        "gs" => BucketService::Gcs,
        other => {
            return Err(invalid(format!("{other} is no scheme of a store, use file, r2, s3 or gs")));
        }
    };
    let more = !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some();
    let name = parsed.host_str().filter(|name| !name.is_empty() && !more).ok_or_else(wrong)?;
    of_env(env, service, name, parsed.path().trim_matches('/'))
}

/// A store or input that a URL names, with the credentials of the environment.
pub fn bucket_at(url: &str) -> Result<Bucket> {
    at_url(&process, url)
}

/// The bucket that a variable names: `TL_R2_BUCKET`, `TL_S3_BUCKET` or `TL_GCS_BUCKET` by its name, `TL_BUCKET` by its
/// URL.
pub(super) fn of_variables(env: Env<'_>) -> Result<Option<Bucket>> {
    if let Some(name) = env("TL_R2_BUCKET") {
        return of_env(env, BucketService::R2, &name, "").map(Some);
    }
    if let Some(url) = env("TL_BUCKET") {
        return at_url(env, &url).map(Some).map_err(|error| invalid(format!("TL_BUCKET: {error}")));
    }
    let mut named = [("TL_S3_BUCKET", BucketService::S3), ("TL_GCS_BUCKET", BucketService::Gcs)].into_iter();
    named.find_map(|(variable, service)| Some(of_env(env, service, &env(variable)?, ""))).transpose()
}

impl BucketConfig {
    pub fn open(&self) -> Result<Bucket> {
        Ok(Bucket { keys: key_file(&self.credentials)?, ..self.place()? })
    }

    /// Whether one of the two is inside the other. This reads no credentials.
    pub fn overlaps(&self, other: &Self) -> Result<bool> {
        Ok(self.place()?.overlaps(&other.place()?))
    }

    /// The bucket without its keys.
    fn place(&self) -> Result<Bucket> {
        let service = service(&self.provider)?;
        let endpoint = match &self.endpoint {
            None if service == BucketService::R2 => ambient(&process, service)?.0,
            own => own.clone(),
        };
        let (endpoint, region) = place(service, endpoint, self.region.clone())?;
        let (name, prefix) = (self.name.clone(), self.prefix.clone().unwrap_or_default());
        let keys = BucketKeys { id: String::new(), secret: String::new(), session: None };
        Ok(Bucket { service, endpoint, region, name, prefix, keys })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    /// Open `url` with these variables. Returns the bucket and every name that was looked up.
    fn open(url: &str, set: &[(&str, &str)]) -> (Result<Bucket>, Vec<String>) {
        let asked = RefCell::new(Vec::new());
        let env = |name: &str| {
            asked.borrow_mut().push(name.to_owned());
            set.iter().find(|(known, _)| *known == name).map(|(_, value)| (*value).to_owned())
        };
        (at_url(&env, url), asked.into_inner())
    }

    const ALL: [(&str, &str); 13] = [
        ("TL_R2_ACCESS_KEY_ID", "r2"),
        ("TL_R2_SECRET_ACCESS_KEY", "r2-secret"),
        ("TL_R2_ENDPOINT", "https://r2.example"),
        ("AWS_ACCESS_KEY_ID", "aws"),
        ("AWS_SECRET_ACCESS_KEY", "aws-secret"),
        ("AWS_SESSION_TOKEN", "aws-session"),
        ("AWS_REGION", "eu-west-1"),
        ("TL_S3_ACCESS_KEY_ID", "s3"),
        ("TL_S3_SECRET_ACCESS_KEY", "s3-secret"),
        ("GCS_ACCESS_KEY_ID", "gcs"),
        ("GCS_SECRET_ACCESS_KEY", "gcs-secret"),
        ("GOOGLE_STORAGE_HMAC_ACCESS_KEY_ID", "hmac"),
        ("GOOGLE_STORAGE_HMAC_SECRET_ACCESS_KEY", "hmac-secret"),
    ];

    #[test]
    fn each_service_gets_only_its_own_credentials() {
        for (url, id, endpoint, own) in [
            ("r2://b/p/", "r2", "https://r2.example", &["TL_R2_"][..]),
            ("s3://b/p", "aws", "https://s3.eu-west-1.amazonaws.com", &["AWS_", "TL_S3_"]),
            ("gs://b/p", "gcs", "https://storage.googleapis.com", &["GCS_", "GOOGLE_STORAGE_HMAC_"]),
        ] {
            let (bucket, asked) = open(url, &ALL);
            let bucket = bucket.unwrap();
            assert_eq!((bucket.keys.id.as_str(), bucket.endpoint.as_str()), (id, endpoint));
            assert_eq!((bucket.keys.secret.clone(), bucket.prefix.as_str()), (format!("{id}-secret"), "p"));
            for name in asked {
                assert!(own.iter().any(|own| name.starts_with(own)), "{url} looked at {name}");
            }
        }
    }

    #[test]
    fn keys_of_r2_open_nothing_else() {
        for url in ["s3://b", "gs://b"] {
            assert!(open(url, &ALL[..3]).0.is_err(), "{url}");
        }
    }

    #[test]
    fn the_second_names_count_without_the_first_and_never_mix() {
        let own = [("TL_S3_ACCESS_KEY_ID", "s3"), ("TL_S3_SECRET_ACCESS_KEY", "x"), ("AWS_REGION", "r")];
        assert_eq!(open("s3://b", &own).0.unwrap().keys.id, "s3");
        let half = [&own[..], &[("AWS_ACCESS_KEY_ID", "aws")]].concat();
        assert!(open("s3://b", &half).0.unwrap_err().to_string().contains("AWS_SECRET_ACCESS_KEY"));
        assert_eq!(open("gs://b", &ALL[11..]).0.unwrap().keys.id, "hmac");
    }

    #[test]
    fn s3_needs_a_region_or_an_address() {
        let keys = &ALL[3..6];
        assert!(open("s3://b", keys).0.unwrap_err().to_string().contains("AWS_REGION"));
        let local = [keys, &[("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")]].concat();
        let bucket = open("s3://b", &local).0.unwrap();
        assert_eq!(
            (bucket.endpoint.as_str(), bucket.keys.session.as_deref()),
            ("http://127.0.0.1:9000", Some("aws-session"))
        );
        assert!(open("ftp://b", &ALL).0.is_err());
    }

    #[test]
    fn an_address_has_a_name_and_a_prefix_and_nothing_else() {
        for url in [
            "s3:///prefix",
            "s3://",
            "s3://me:hidden@b/p",
            "s3://hidden@b",
            "s3://b:9000/p",
            "s3://b/p?key=hidden",
            "s3://b/p#hidden",
            "s3://b hidden/p",
            "hidden",
        ] {
            let error = open(url, &ALL).0.unwrap_err().to_string();
            assert!(!error.contains("hidden") && !error.contains("redacted"), "{url}: {error}");
        }
        for (name, value) in [("AWS_REGION", "eu/../x"), ("AWS_REGION", "e u")] {
            let set = [&ALL[3..5], &[(name, value)]].concat();
            assert!(open("s3://b", &set).0.is_err(), "{value}");
        }
        let account = [&ALL[..2], &[("TL_R2_ACCOUNT_ID", "a.example/")]].concat();
        assert!(open("r2://b", &account).0.is_err());
    }

    #[test]
    fn missing_credentials_are_no_mistake_in_the_address() {
        for url in ["r2://b/p", "s3://b/p", "gs://b/p"] {
            assert!(matches!(open(url, &[]).0, Err(Error::NotFound(_))), "{url}");
        }
        for (url, set) in
            [("ftp://b", &[][..]), ("s3://", &[]), ("s3://id:secret@b", &[]), ("s3://b", &ALL[3..6])]
        {
            assert!(!matches!(open(url, set).0, Err(Error::NotFound(_)) | Ok(_)), "{url}");
        }
    }
}
