//! Credentials of buckets. Each service has its own, and they stay in this process.
use std::path::PathBuf;

use serde::Deserialize;
use tl_core::{Result, invalid};
use tl_engine::{Bucket, BucketKeys, BucketService};

use crate::paths::read_private;

/// Looks up a variable of the environment.
type Env<'a> = &'a dyn Fn(&str) -> Option<String>;
/// Names of an access key, its secret and its session token.
type Names = [&'static str; 3];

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
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyFile {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The first of these keys that is there. Parts of two of them never mix.
fn keys(env: Env<'_>, known: &[Names], place: &str) -> Result<BucketKeys> {
    let missing = |name: &str| invalid(format!("{name} is not set, but {place} needs it"));
    let [id, secret, session] =
        known.iter().find(|[id, secret, _]| env(id).or_else(|| env(secret)).is_some()).unwrap_or(&known[0]);
    Ok(BucketKeys {
        id: env(id).ok_or_else(|| missing(id))?,
        secret: env(secret).ok_or_else(|| missing(secret))?,
        session: env(session),
    })
}

fn r2_endpoint(env: Env<'_>) -> Result<String> {
    let account =
        || env("TL_R2_ACCOUNT_ID").map(|account| format!("https://{account}.r2.cloudflarestorage.com"));
    env("TL_R2_ENDPOINT")
        .or_else(account)
        .ok_or_else(|| invalid("a bucket of R2 needs TL_R2_ENDPOINT or TL_R2_ACCOUNT_ID"))
}

/// The address and region of a service, as far as they are known, and its keys come from `known`.
fn place(
    service: BucketService,
    env: Env<'_>,
    endpoint: Option<String>,
    region: Option<String>,
) -> Result<(String, String)> {
    let region_or_auto = || region.clone().unwrap_or_else(|| "auto".into());
    Ok(match (service, endpoint, &region) {
        (BucketService::R2, Some(endpoint), _) => (endpoint, region_or_auto()),
        (BucketService::R2, None, _) => (r2_endpoint(env)?, region_or_auto()),
        (BucketService::Gcs, endpoint, _) => {
            (endpoint.unwrap_or_else(|| "https://storage.googleapis.com".into()), region_or_auto())
        }
        // Other services with the same API do not look at the region, but want the usual one in signatures.
        (BucketService::S3, Some(endpoint), None) => (endpoint, "us-east-1".into()),
        (BucketService::S3, Some(endpoint), Some(region)) => (endpoint, region.clone()),
        (BucketService::S3, None, Some(region)) => {
            (format!("https://s3.{region}.amazonaws.com"), region.clone())
        }
        (BucketService::S3, None, None) => return Err(invalid("a bucket of S3 needs its region")),
    })
}

fn of_env(env: Env<'_>, service: BucketService, name: &str, prefix: &str) -> Result<Bucket> {
    let (known, endpoint, region) = match service {
        BucketService::R2 => (R2, None, None),
        BucketService::Gcs => (GCS, None, None),
        BucketService::S3 => (
            S3,
            env("AWS_ENDPOINT_URL").or_else(|| env("TL_S3_ENDPOINT")),
            env("AWS_REGION").or_else(|| env("TL_S3_REGION")),
        ),
    };
    // Messages lose everything after the slashes of an address.
    let at = format!("bucket {name}");
    let (endpoint, region) = place(service, env, endpoint, region).map_err(|error| {
        invalid(format!("{at}: {error}{}", if known == S3 { " in AWS_REGION" } else { "" }))
    })?;
    let (name, prefix) = (name.to_owned(), prefix.to_owned());
    Ok(Bucket { service, endpoint, region, name, prefix, keys: keys(env, known, &at)? })
}

fn at_url(env: Env<'_>, url: &str) -> Result<Bucket> {
    let parsed = url::Url::parse(url).map_err(|_| invalid(format!("invalid address {url}")))?;
    let name = parsed.host_str().ok_or_else(|| invalid(format!("no bucket in {url}")))?;
    let service = match parsed.scheme() {
        "r2" => BucketService::R2,
        "s3" => BucketService::S3,
        "gs" => BucketService::Gcs,
        other => {
            return Err(invalid(format!("{other} is no scheme of a store, use file, r2, s3 or gs")));
        }
    };
    of_env(env, service, name, parsed.path().trim_matches('/'))
}

/// A store or input that a URL names, with the credentials of the environment.
pub fn bucket_at(url: &str) -> Result<Bucket> {
    at_url(&env, url)
}

/// The bucket that `TL_R2_BUCKET` names, if it does.
pub fn bucket_of_env() -> Result<Option<Bucket>> {
    env("TL_R2_BUCKET").map(|name| of_env(&env, BucketService::R2, &name, "")).transpose()
}

impl BucketConfig {
    pub fn open(&self) -> Result<Bucket> {
        let service = match self.provider.as_str() {
            "r2" => BucketService::R2,
            "s3" => BucketService::S3,
            "gcs" => BucketService::Gcs,
            other => return Err(invalid(format!("unknown bucket provider {other}, use r2, s3 or gcs"))),
        };
        let (endpoint, region) = place(service, &env, self.endpoint.clone(), self.region.clone())?;
        let path = self.credentials.display();
        let text = read_private(&self.credentials)?
            .ok_or_else(|| invalid(format!("there are no bucket credentials at {path}")))?;
        let text = std::str::from_utf8(&text).map_err(|_| invalid("bucket credentials are not UTF-8"))?;
        // The error of the parser would quote the file.
        let KeyFile { access_key_id: id, secret_access_key: secret, session_token: session } =
            toml::from_str(text).map_err(|_| invalid(format!("invalid bucket credentials in {path}")))?;
        let (name, prefix) = (self.name.clone(), self.prefix.clone().unwrap_or_default());
        Ok(Bucket { service, endpoint, region, name, prefix, keys: BucketKeys { id, secret, session } })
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
        let bucket = at_url(&env, url);
        (bucket, asked.into_inner())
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
}
