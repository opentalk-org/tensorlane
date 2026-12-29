//! Buckets of S3-compatible services. Whoever opens one brings the credentials.
use tl_core::{Result, invalid};
use tl_objects::{Credentials, Provider, S3Objects, S3ObjectsConfig, SharedCredentialsProvider};

/// The services that this knows, which differ in their conditional writes and in the address of a bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BucketService {
    R2,
    S3,
    Gcs,
}

impl BucketService {
    pub fn scheme(self) -> &'static str {
        match self {
            Self::R2 => "r2",
            Self::S3 => "s3",
            Self::Gcs => "gs",
        }
    }
}

/// The keys of an account.
#[derive(Clone, PartialEq, Eq)]
pub struct BucketKeys {
    pub id: String,
    pub secret: String,
    pub session: Option<String>,
}

impl std::fmt::Debug for BucketKeys {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("BucketKeys(..)")
    }
}

/// A prefix of a bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bucket {
    pub service: BucketService,
    pub endpoint: String,
    pub region: String,
    pub name: String,
    pub prefix: String,
    pub keys: BucketKeys,
}

impl Bucket {
    /// The part of it that belongs to `project`.
    pub fn at(self, project: &str) -> Result<Self> {
        if project.is_empty() || project.contains(['/', '\\']) || project.starts_with('.') {
            return Err(invalid(format!("{project} cannot name a place in a bucket")));
        }
        let prefix = [self.prefix.trim_matches('/'), project].join("/").trim_matches('/').to_owned();
        Ok(Self { prefix, ..self })
    }

    /// Its URL without a slash at the end.
    pub fn location(&self) -> String {
        let place = format!("{}://{}/{}", self.service.scheme(), self.name, self.prefix.trim_matches('/'));
        place.trim_end_matches('/').to_owned()
    }

    /// Whether one of the two places is inside the other.
    pub fn overlaps(&self, other: &Self) -> bool {
        let [a, b] = [self, other].map(|bucket| format!("{}/", bucket.location()));
        self.endpoint == other.endpoint && (a.starts_with(&b) || b.starts_with(&a))
    }

    pub(super) fn open(&self) -> Result<S3Objects> {
        let BucketKeys { id, secret, session } = self.keys.clone();
        let keys = SharedCredentialsProvider::new(Credentials::new(id, secret, session, None, "tensorlane"));
        let mut config = S3ObjectsConfig::new(&self.endpoint, &self.name, &self.region, keys);
        config.prefix.clone_from(&self.prefix);
        if self.service == BucketService::Gcs {
            config.provider = Provider::Gcs;
        }
        S3Objects::new(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_in_a_bucket_know_whether_they_overlap() {
        let at = |prefix: &str| Bucket {
            service: BucketService::S3,
            endpoint: "https://s3.example.invalid".into(),
            region: "eu".into(),
            name: "data".into(),
            prefix: prefix.into(),
            keys: BucketKeys { id: "id".into(), secret: "hidden".into(), session: None },
        };
        assert!(at("a").overlaps(&at("a/b")) && at("a/b").overlaps(&at("a")) && at("").overlaps(&at("a")));
        assert!(!at("a").overlaps(&at("ab")));
        assert!(!at("a").overlaps(&Bucket { endpoint: "https://other.example.invalid".into(), ..at("a") }));
        assert_eq!((at("").location(), at("a/").location()), ("s3://data".into(), "s3://data/a".into()));
        assert!(!format!("{:?}", at("a")).contains("hidden"));
        assert!(at("").at("../a").is_err() && at("").at("").is_err());
        assert_eq!(at("team").at("audio").unwrap().prefix, "team/audio");
    }
}
