//! The few S3 XML documents the store exchanges.
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::DateTime;
use md5::{Digest, Md5};
use quick_xml::escape::escape;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tl_core::{Result, runtime};

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Listing {
    pub is_truncated: bool,
    pub next_continuation_token: Option<String>,
    #[serde(default)]
    pub contents: Vec<Listed>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct Listed {
    pub key: String,
    pub size: u64,
    last_modified: String,
}

impl Listed {
    pub fn modified_ms(&self) -> Result<u64> {
        let at = DateTime::parse_from_rfc3339(&self.last_modified).map_err(runtime)?;
        u64::try_from(at.timestamp_millis()).map_err(runtime)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct CreatedUpload {
    pub upload_id: String,
}

#[derive(Deserialize)]
pub(super) struct CompletedUpload {
    #[serde(rename = "ETag")]
    pub etag: String,
}

/// Quiet batch delete reply: only the keys that failed.
#[derive(Deserialize)]
pub(super) struct Deleted {
    #[serde(rename = "Error", default)]
    pub errors: Vec<DeleteError>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct DeleteError {
    pub key: String,
    pub code: String,
}

pub(super) fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    let text = std::str::from_utf8(body).map_err(runtime)?;
    quick_xml::de::from_str(text).map_err(|e| runtime(format!("invalid object store reply: {e}")))
}

/// Code of an `<Error>` document. S3 can send one with status 200 while it completes an upload.
pub(super) fn error_code(body: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    enum Reply {
        Error {
            #[serde(rename = "Code")]
            code: String,
        },
    }
    let Reply::Error { code } = parse(body).ok()?;
    Some(code)
}

pub(super) fn delete_request<'a>(keys: impl Iterator<Item = &'a str>) -> String {
    let objects: String = keys.map(|key| format!("<Object><Key>{}</Key></Object>", escape(key))).collect();
    format!("<Delete><Quiet>true</Quiet>{objects}</Delete>")
}

/// `parts` in ascending part order.
pub(super) fn complete_request(parts: &[(u64, String)]) -> String {
    let part = |(number, etag): &(u64, String)| {
        format!("<Part><PartNumber>{number}</PartNumber><ETag>{}</ETag></Part>", escape(etag.as_str()))
    };
    let parts: String = parts.iter().map(part).collect();
    format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>")
}

pub(super) fn content_md5(body: &[u8]) -> String {
    STANDARD.encode(Md5::digest(body))
}

/// ETag that S3 and R2 give an object completed from `parts`: the MD5 of the parts' MD5s and their number.
/// `None` if the part ETags are not MD5s, as under some encryption modes.
pub(super) fn multipart_etag(parts: &[(u64, String)]) -> Option<String> {
    let mut digest = Md5::new();
    for (_, etag) in parts {
        let etag = etag.trim_matches('"');
        if etag.len() != 32 || !etag.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        digest.update(u128::from_str_radix(etag, 16).ok()?.to_be_bytes());
    }
    Some(format!("{:032x}-{}", u128::from_be_bytes(digest.finalize().into()), parts.len()))
}
