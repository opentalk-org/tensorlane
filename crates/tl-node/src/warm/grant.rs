//! Authenticated direct-to-storage blob upload grants so hosted blob uploads
//! bypass coordinator payload transit.
use aws_lc_rs::{hmac, rand};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_run::StoreId;

const MAX_UPLOAD_GRANT_TTL_S: u64 = 3600;

/// Scoped, HMAC-authenticated grant allowing a client to upload blob bytes
/// directly to object storage or a data node without coordinator payload transit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectBlobGrant {
    pub url: String,
    pub headers: Map<String, String>,
    pub token: String,
    pub expires_at_s: u64,
    pub object_key: String,
    pub expected_len: u64,
    pub max_bytes: u64,
    pub store: StoreId,
}

/// Verified blob metadata returned after direct upload integrity verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedBlob {
    pub hash: String,
    pub length: u64,
    pub descriptor: Vec<u8>,
    pub object_key: String,
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn hex_decode(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return Err(invalid("invalid hex token"));
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| invalid("invalid hex token")))
        .collect()
}

fn grant_payload(store: &StoreId, object_key: &str, expected_len: u64, expires_at_s: u64) -> Vec<u8> {
    format!("tl-direct-upload-v1:{}:{}:{expected_len}:{expires_at_s}", store.0, object_key).into_bytes()
}

/// Issue a short-lived direct-to-storage blob upload grant for hosted mode.
pub fn issue_upload_grant(
    store: &StoreId,
    base_url: &str,
    signing_key: &[u8],
    expected_len: u64,
    max_bytes: u64,
    ttl_s: u64,
    now_s: u64,
) -> Result<DirectBlobGrant> {
    if signing_key.is_empty() || base_url.is_empty() || store.0.is_empty() {
        return Err(invalid("upload grant requires store, base_url, and signing_key"));
    }
    if expected_len > max_bytes || ttl_s == 0 || ttl_s > MAX_UPLOAD_GRANT_TTL_S {
        return Err(invalid("invalid upload length or ttl"));
    }
    let mut nonce = [0u8; 16];
    rand::fill(&mut nonce).map_err(|_| runtime("CSPRNG failure"))?;
    let nonce_hex = hex_encode(&nonce);
    let object_key = format!("{}/direct-uploads/{nonce_hex}", store.0);
    let expires_at_s = now_s.checked_add(ttl_s).ok_or_else(|| invalid("upload expiry overflow"))?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, signing_key);
    let msg = grant_payload(store, &object_key, expected_len, expires_at_s);
    let tag = hmac::sign(&key, &msg);
    let token = hex_encode(tag.as_ref());
    let url = format!("{}/blobs/direct/{nonce_hex}", base_url.trim_end_matches('/'));
    let headers = Map::from([
        ("x-tl-upload-token".to_owned(), token.clone()),
        ("content-length".to_owned(), expected_len.to_string()),
    ]);
    Ok(DirectBlobGrant {
        url,
        headers,
        token,
        expires_at_s,
        object_key,
        expected_len,
        max_bytes,
        store: store.clone(),
    })
}

/// Verify grant authenticity, expiry, and byte bounds in constant time.
pub fn verify_upload_grant(
    grant: &DirectBlobGrant,
    signing_key: &[u8],
    actual_len: u64,
    now_s: u64,
) -> Result<()> {
    if now_s > grant.expires_at_s {
        return Err(Error::PermissionDenied("direct upload grant expired".into()));
    }
    if actual_len != grant.expected_len || actual_len > grant.max_bytes {
        return Err(invalid("uploaded blob length differs from approved grant"));
    }
    let key = hmac::Key::new(hmac::HMAC_SHA256, signing_key);
    let msg = grant_payload(&grant.store, &grant.object_key, grant.expected_len, grant.expires_at_s);
    let sig = hex_decode(&grant.token)?;
    hmac::verify(&key, &msg, &sig)
        .map_err(|_| Error::PermissionDenied("invalid direct upload grant signature".into()))
}

/// Verify grant + payload bytes and compute the canonical 52-byte descriptor.
pub fn verify_uploaded_blob(
    grant: &DirectBlobGrant,
    signing_key: &[u8],
    payload: &[u8],
    expected_hash: Option<&str>,
    now_s: u64,
) -> Result<VerifiedBlob> {
    verify_upload_grant(grant, signing_key, payload.len() as u64, now_s)?;
    let raw = tl_core::raw_hash(payload);
    let hash = hex_encode(&raw);
    if let Some(expected) = expected_hash
        && expected != hash
    {
        return Err(invalid("uploaded blob checksum mismatch"));
    }
    let mut descriptor = vec![0u8; 52];
    descriptor[..32].copy_from_slice(&raw);
    descriptor[44..52].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    Ok(VerifiedBlob { hash, length: payload.len() as u64, descriptor, object_key: grant.object_key.clone() })
}
