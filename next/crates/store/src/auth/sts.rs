use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use aws_credential_types::provider::ProvideCredentials;
use fg_core::{Error, Result};
use serde::{Deserialize, Serialize};

/// Short-lived credentials for a client-owned store, as object-store options (the keys
/// Lance and `object_store` take): `aws_access_key_id`, `aws_secret_access_key`,
/// `aws_session_token`, `expires_at_millis`, plus the endpoint and region the coordinator
/// is configured with.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreCredentials {
    pub options: BTreeMap<String, String>,
}

impl std::fmt::Debug for StoreCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StoreCredentials { options: ")?;
        crate::credentials::fmt_redacted_options(f, &self.options)?;
        f.write_str(" }")
    }
}

/// Endpoint, region and plain-HTTP settings of the coordinator's environment, which apply
/// to the client's bucket too (`AWS_ENDPOINT_URL`, `AWS_REGION`).
fn location_options() -> BTreeMap<String, String> {
    let mut o = BTreeMap::new();
    let endpoint = ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_ENDPOINT"]
        .iter()
        .find_map(|k| std::env::var(k).ok());
    if let Some(e) = endpoint {
        if e.starts_with("http://") {
            o.insert("allow_http".into(), "true".into());
        }
        o.insert("aws_endpoint".into(), e);
    }
    if let Some(r) = ["AWS_REGION", "AWS_DEFAULT_REGION"]
        .iter()
        .find_map(|k| std::env::var(k).ok())
    {
        o.insert("aws_region".into(), r);
    }
    o
}

/// Assume `role` with the coordinator's own AWS credentials (STS `AssumeRole`), for
/// `duration`.
pub async fn assume_role(
    role: &str,
    session: &str,
    duration: Duration,
) -> Result<StoreCredentials> {
    assume_role_with(role, session, duration, None, None, false).await
}

/// Like [`assume_role`], overriding endpoint/region/allow_http when explicitly configured on a store.
pub async fn assume_role_with(
    role: &str,
    session: &str,
    duration: Duration,
    endpoint: Option<&str>,
    region: Option<&str>,
    allow_http: bool,
) -> Result<StoreCredentials> {
    let err = |e: &dyn std::fmt::Display| Error::Storage(format!("assuming role {role}: {e}"));
    let conf = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let provider = aws_config::sts::AssumeRoleProvider::builder(role)
        .session_name(session)
        .session_length(duration)
        .configure(&conf)
        .build()
        .await;
    let creds = provider.provide_credentials().await.map_err(|e| err(&e))?;
    let mut options = location_options();
    if let Some(e) = endpoint {
        if e.starts_with("http://") {
            options.insert("allow_http".into(), "true".into());
        }
        options.insert("aws_endpoint".into(), e.to_string());
    }
    if let Some(r) = region {
        options.insert("aws_region".into(), r.to_string());
    }
    if allow_http {
        options.insert("allow_http".into(), "true".into());
    }
    options.insert("aws_access_key_id".into(), creds.access_key_id().into());
    options.insert(
        "aws_secret_access_key".into(),
        creds.secret_access_key().into(),
    );
    if let Some(t) = creds.session_token() {
        options.insert("aws_session_token".into(), t.into());
    }
    let expiry = creds
        .expiry()
        .ok_or_else(|| err(&"STS returned credentials without an expiry"))?;
    let millis = expiry
        .duration_since(UNIX_EPOCH)
        .map_err(|e| err(&e))?
        .as_millis();
    options.insert("expires_at_millis".into(), millis.to_string());
    Ok(StoreCredentials { options })
}
