use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fg_core::Result;
use futures::future::BoxFuture;
use object_store::aws::AwsCredential;

/// Object-store options (`aws_access_key_id`, `aws_secret_access_key`,
/// `aws_session_token`, `expires_at_millis`, `aws_endpoint`, `aws_region`, `allow_http`).
pub type StoreOptions = BTreeMap<String, String>;

const REDACTED_KEYS: [&str; 2] = ["aws_secret_access_key", "aws_session_token"];

pub(crate) fn fmt_redacted_options(
    f: &mut fmt::Formatter<'_>,
    opts: &BTreeMap<String, String>,
) -> fmt::Result {
    let mut map = f.debug_map();
    for (k, v) in opts {
        if REDACTED_KEYS.contains(&k.as_str()) {
            map.entry(k, &"<redacted>");
        } else {
            map.entry(k, v);
        }
    }
    map.finish()
}

/// Where a store's credentials come from when it is not the process environment: a
/// client-owned bucket (design §6) is opened with short-lived credentials.
pub trait CredentialSource: Send + Sync + std::fmt::Debug {
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>>;
}

/// Resolves per-URI credentials for store roots (`p.table(..., store=...)` and project roots).
pub trait StoreResolver: Send + Sync + std::fmt::Debug {
    fn credentials_for(&self, uri: &str) -> BoxFuture<'_, Result<Option<Credentials>>>;
}

/// Credentials are fetched again this long before they expire.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);

/// The current credentials of a source, fetched again shortly before they expire.
pub struct Credentials {
    source: Arc<dyn CredentialSource>,
    current: tokio::sync::Mutex<Option<StoreOptions>>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn fresh(o: &StoreOptions) -> bool {
    o.get("expires_at_millis")
        .and_then(|t| t.parse::<u64>().ok())
        .is_none_or(|t| t > now_millis() + REFRESH_MARGIN.as_millis() as u64)
}

impl Credentials {
    pub fn new(source: Arc<dyn CredentialSource>) -> Credentials {
        Credentials {
            source,
            current: Default::default(),
        }
    }

    pub async fn options(&self) -> Result<StoreOptions> {
        let mut cur = self.current.lock().await;
        if let Some(o) = cur.as_ref().filter(|o| fresh(o)) {
            return Ok(o.clone());
        }
        let o = self.source.fetch().await?;
        *cur = Some(o.clone());
        Ok(o)
    }

    /// plan gap: `Store::open` takes `&Credentials` but the S3 client's provider
    /// (`S3Credentials`) needs an owned handle: a second `Credentials` over the same source.
    pub(crate) fn shared(&self) -> Arc<Credentials> {
        Arc::new(Credentials::new(self.source.clone()))
    }
}

/// A fixed set of options (env credentials, `LeaseSpec.credentials`).
pub struct Fixed(pub StoreOptions);

impl fmt::Debug for Fixed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Fixed(")?;
        fmt_redacted_options(f, &self.0)?;
        f.write_str(")")
    }
}

impl CredentialSource for Fixed {
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>> {
        let o = self.0.clone();
        Box::pin(async move { Ok(o) })
    }
}

/// Lance's dynamic [`lance_io::object_store::StorageOptionsProvider`] backed by [`Credentials`],
/// so short-lived STS credentials refresh automatically before expiry.
#[derive(Debug)]
pub(crate) struct LanceCredentials {
    creds: Arc<Credentials>,
    base: HashMap<String, String>,
    id: String,
}

impl LanceCredentials {
    pub(crate) fn new(
        creds: Arc<Credentials>,
        base: HashMap<String, String>,
        id: String,
    ) -> Self {
        Self { creds, base, id }
    }
}

#[async_trait::async_trait]
impl lance_io::object_store::StorageOptionsProvider for LanceCredentials {
    async fn fetch_storage_options(
        &self,
    ) -> lance_core::Result<Option<HashMap<String, String>>> {
        let opts = self
            .creds
            .options()
            .await
            .map_err(|e| lance_core::Error::io(e.to_string()))?;
        let mut merged = self.base.clone();
        merged.extend(opts);
        Ok(Some(merged))
    }

    fn provider_id(&self) -> String {
        format!("fg-creds:{}", self.id)
    }
}

/// `object_store`'s view of [`Credentials`].
#[derive(Debug)]
pub(crate) struct S3Credentials(pub Arc<Credentials>);

#[async_trait::async_trait]
impl object_store::CredentialProvider for S3Credentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let o = self
            .0
            .options()
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "S3",
                source: e.to_string().into(),
            })?;
        let get = |k: &str| o.get(k).cloned().unwrap_or_default();
        Ok(Arc::new(AwsCredential {
            key_id: get("aws_access_key_id"),
            secret_key: get("aws_secret_access_key"),
            token: o.get("aws_session_token").cloned(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    #[derive(Debug, Default)]
    struct Counting(AtomicU64, u64);

    impl CredentialSource for Counting {
        fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>> {
            Box::pin(async move {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                let mut o = StoreOptions::new();
                o.insert("aws_access_key_id".into(), format!("k{n}"));
                o.insert(
                    "expires_at_millis".into(),
                    (now_millis() + self.1).to_string(),
                );
                Ok(o)
            })
        }
    }

    #[tokio::test]
    async fn fetched_again_only_when_expiring() {
        let long = Arc::new(Counting(AtomicU64::new(0), 3_600_000));
        let c = Credentials::new(long.clone());
        assert_eq!(c.options().await.unwrap()["aws_access_key_id"], "k0");
        assert_eq!(c.options().await.unwrap()["aws_access_key_id"], "k0");
        let short = Arc::new(Counting(AtomicU64::new(0), 1_000));
        let c = Credentials::new(short.clone());
        assert_eq!(c.options().await.unwrap()["aws_access_key_id"], "k0");
        assert_eq!(c.options().await.unwrap()["aws_access_key_id"], "k1");
    }
}
