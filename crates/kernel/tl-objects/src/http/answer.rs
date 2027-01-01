//! What the answers of the server mean.
use std::time::Duration;

use reqwest::{Response, StatusCode};
use serde::Deserialize;
use tl_core::{Error, Result, invalid, runtime};
use tl_types::CasToken;

use super::SILENCE;

/// The slowest upload that is not given up sends this much each second.
const SLOWEST: u64 = 128 << 10;

pub(super) fn unexpected(what: &str, status: StatusCode) -> Error {
    runtime(format!("{what}: the server answered {status}"))
}

/// How long an upload of `len` bytes may take.
pub(super) fn patience(len: u64) -> Duration {
    SILENCE + Duration::from_secs(len / SLOWEST)
}

/// The `ETag` of an answer as it is. Only the server knows what it means.
pub(super) fn token(reply: &Response) -> Option<CasToken> {
    let etag = reply.headers().get("etag")?.to_str().ok()?.to_owned();
    Some(CasToken { etag, provider_gen: None })
}

/// The `ETag` that a token came from. One that was made up from the content is none.
pub(super) fn version(token: &CasToken) -> Result<&str> {
    let etag = Some(token.etag.as_str()).filter(|etag| etag.starts_with('"'));
    etag.ok_or_else(|| invalid("the server named no version of this object"))
}

/// An entry of a list.
#[derive(Deserialize)]
pub(super) struct Listed {
    pub key: String,
    pub size: u64,
    pub modified_ms: u64,
}
