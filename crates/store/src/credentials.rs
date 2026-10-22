use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fg_core::Result;
use futures::future::BoxFuture;
use object_store::aws::AwsCredential;

/// Object-store options (`aws_access_key_id`, `aws_secret_access_key`,
/// `aws_session_token`, `expires_at_millis`, `aws_endpoint`, `aws_region`, `allow_http`).
pub type StoreOptions = BTreeMap<String, String>;

/// Where a store's credentials come from when it is not the process environment: a
/// client-owned bucket (design §6) is opened with short-lived credentials.
pub trait CredentialSource: Send + Sync + std::fmt::Debug {
    fn fetch(&self) -> BoxFuture<'_, Result<StoreOptions>>;
}

/// Credentials are fetched again this long before they expire.
const REFRESH_MARGIN: Duration = Duration::from_secs(300);

/// The current credentials of a source, fetched again shortly before they expire.
#[derive(Debug)]
pub struct Credentials {
    source: Arc<dyn CredentialSource>,
    current: tokio::sync::Mutex<Option<StoreOptions>>,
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
