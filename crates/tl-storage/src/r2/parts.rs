//! Only completion installs an object. Its precondition must be part of
//! that request, even when the key was absent at initiation.
use super::*;
use crate::{Condition, Multipart, ObjectMeta, ObjectStore, Part};
use reqwest::{Method, header::HeaderMap};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tl_core::{Error, Result, invalid};
use tokio::{runtime::Handle, sync::Mutex};

const MIN_PART: u64 = 5 << 20;
const MAX_PART: u64 = (5 << 30) - MIN_PART;
const MAX_OBJECT: u64 = (5 << 40) - (5 << 30);
const MAX_PARTS: u32 = 10_000;
const XML_LIMIT: usize = 64 << 10;

#[derive(Deserialize)]
enum UploadReply {
    #[serde(rename = "InitiateMultipartUploadResult")]
    Started {
        #[serde(rename = "Key")]
        key: Option<String>,
        #[serde(rename = "UploadId")]
        id: String,
    },
    #[serde(rename = "CompleteMultipartUploadResult")]
    Completed {
        #[serde(rename = "Key")]
        key: Option<String>,
        #[serde(rename = "ETag")]
        etag: String,
    },
}

fn malformed() -> Error {
    Error::Runtime("invalid R2 multipart response".into())
}

#[derive(Serialize)]
#[serde(rename = "CompleteMultipartUpload")]
struct Manifest<'a> {
    #[serde(rename = "Part")]
    parts: Vec<Entry<'a>>,
}

#[derive(Serialize)]
struct Entry<'a> {
    #[serde(rename = "PartNumber")]
    number: u32,
    #[serde(rename = "ETag")]
    etag: &'a str,
}

// An in-flight or unsuccessful replacement invalidates the previous tag.
type Receipts = BTreeMap<u32, Option<(String, u64)>>;

fn manifest(receipts: &Receipts, parts: &[Part]) -> Result<(String, u64)> {
    if parts.is_empty() || parts.len() > MAX_PARTS as usize || parts.len() != receipts.len() {
        return Err(invalid("incomplete R2 multipart upload"));
    }
    let mut entries = Vec::with_capacity(parts.len());
    let mut size = 0;
    let mut width = None;
    for (i, part) in parts.iter().enumerate() {
        if part.number as usize != i + 1 {
            return Err(invalid("missing or reordered R2 part"));
        }
        let (tag, len) = receipts.get(&part.number).and_then(Option::as_ref).ok_or(Error::PlanStale)?;
        if *tag != part.etag {
            return Err(Error::PlanStale);
        }
        if i + 1 != parts.len() && (*len < MIN_PART || *width.get_or_insert(*len) != *len) {
            return Err(invalid("R2 nonfinal parts must be equally sized and at least 5 MiB"));
        }
        size += len;
        if size > MAX_OBJECT {
            return Err(invalid("R2 multipart object exceeds the size limit"));
        }
        entries.push(Entry { number: part.number, etag: tag });
    }
    let xml = quick_xml::se::to_string(&Manifest { parts: entries })
        .map_err(|_| invalid("cannot encode R2 multipart manifest"))?;
    Ok((xml, size))
}

pub struct R2Upload {
    store: R2,
    key: String,
    id: String,
    headers: HeaderMap,
    receipts: Mutex<Receipts>,
    runtime: Handle,
    active: bool,
    stream: Option<Mutex<resumable::Pending>>,
}

impl R2Upload {
    /// R2 signs one exact part. A GCS session grants the reserved object
    /// and the owner verifies the installed generation before attachment.
    pub fn part_url(&self, number: u32, len: u64) -> Result<String> {
        if !(1..=MAX_PARTS).contains(&number) || !(1..=64 << 20).contains(&len) {
            return Err(invalid("invalid part grant"));
        }
        self.store.check(len)?;
        if self.ordered() {
            return Ok(self.id.clone());
        }
        let mut url = self.store.object_url(&self.key)?;
        url.query_pairs_mut()
            .append_pair("uploadId", &self.id)
            .append_pair("partNumber", &number.to_string());
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_LENGTH, len.into());
        self.store.authorize(&Method::PUT, &mut url, &mut headers, None)?;
        Ok(url.into())
    }

    pub async fn complete_signed(mut self, tags: Vec<String>, size: u64, len: u64) -> Result<ObjectMeta> {
        if !self.receipts.get_mut().is_empty()
            || size == 0
            || len == 0
            || tags.len() as u64 != len.div_ceil(size)
            || tags.len() > MAX_PARTS as usize
        {
            return Err(invalid("incorrect multipart receipts"));
        }
        if self.ordered() {
            let (last, prefix) = tags.split_last().ok_or_else(malformed)?;
            for (i, ack) in prefix.iter().enumerate() {
                if *ack != format!("bytes=0-{}", (i as u64 + 1) * size - 1) {
                    return Err(malformed());
                }
            }
            let meta = self.store.verify_session(&self.key, last, len).await?;
            self.active = false;
            return Ok(meta);
        }
        let mut parts = Vec::with_capacity(tags.len());
        for (i, etag) in tags.into_iter().enumerate() {
            tag_value(&etag)?;
            let number = i as u32 + 1;
            let width = (len - i as u64 * size).min(size);
            self.receipts.get_mut().insert(number, Some((etag.clone(), width)));
            parts.push(Part { number, etag });
        }
        self.complete(parts).await
    }
}

impl ObjectStore for R2 {
    fn namespace(&self) -> Option<&str> {
        Some(self.bucket.as_str())
    }
    type Upload = R2Upload;
    fn r2(&self) -> Result<&R2> {
        Ok(self)
    }

    async fn begin(&self, key: &str, check: Condition) -> Result<R2Upload> {
        let runtime = Handle::try_current().map_err(|_| invalid("R2 requires a Tokio runtime"))?;
        let (id, echoed, headers, stream) = if self.bucket.host_str() == Some(GCS) {
            (self.start_session(key, &check).await?, None, HeaderMap::new(), Some(Mutex::default()))
        } else {
            let headers = condition(&check)?;
            let reply = self.request(Method::POST, key, &[("uploads", "")], HeaderMap::new(), &[]).await?;
            let UploadReply::Started { key: echoed, id } = decode(&reply.body(XML_LIMIT).await?)? else {
                return Err(malformed());
            };
            (id, echoed, headers, None)
        };
        if id.is_empty() || id.len() > 4096 || !id.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(malformed());
        }
        let upload = R2Upload {
            store: self.clone(),
            key: key.to_owned(),
            id,
            headers,
            receipts: Mutex::default(),
            runtime,
            active: true,
            stream,
        };
        if echoed.is_some_and(|k| k != key) {
            return Err(malformed());
        }
        Ok(upload)
    }
}

impl R2 {
    pub async fn abort_upload(&self, key: &str, id: &str) -> Result<()> {
        if id.is_empty() {
            return Err(malformed());
        }
        if self.bucket.host_str() == Some(GCS) {
            return resumable::abort(id, self.object_url(key)?).await;
        }
        let query = &[("uploadId", id)];
        match self.request(Method::DELETE, key, query, HeaderMap::new(), &[]).await {
            Ok(_) | Err(Error::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

impl Drop for R2Upload {
    fn drop(&mut self) {
        if self.active {
            // Cancellation may drop the handle outside the original runtime.
            let store = self.store.clone();
            let key = std::mem::take(&mut self.key);
            let id = std::mem::take(&mut self.id);
            self.runtime.spawn(async move {
                let _ = store.abort_upload(&key, &id).await;
            });
        }
    }
}

impl Multipart for R2Upload {
    fn ordered(&self) -> bool {
        self.stream.is_some()
    }
    fn recovery_id(&self) -> Option<&str> {
        (!self.ordered()).then_some(&self.id)
    }
    async fn upload(&self, number: u32, bytes: &[u8]) -> Result<Part> {
        if !(1..=MAX_PARTS).contains(&number) || bytes.len() as u64 > MAX_PART {
            return Err(invalid("invalid R2 part number or size"));
        }
        self.store.check(bytes.len() as u64)?;
        if let Some(stream) = &self.stream {
            let mut records = self.receipts.lock().await;
            if number as usize != records.len() + 1
                || records.values().next_back().is_some_and(Option::is_none)
            {
                return Err(invalid("expected next GCS chunk"));
            }
            records.insert(number, None);
            let etag = stream.lock().await.push(&self.id, bytes).await?;
            records.insert(number, Some((etag.clone(), bytes.len() as u64)));
            return Ok(Part { number, etag });
        }
        if matches!(self.receipts.lock().await.insert(number, None), Some(None)) {
            return Err(invalid("R2 part already pending or failed"));
        }
        let index = number.to_string();
        let query = [("partNumber", index.as_str()), ("uploadId", self.id.as_str())];
        let reply = self.store.request(Method::PUT, &self.key, &query, HeaderMap::new(), bytes).await?;
        let etag = reply.etag()?;
        reply.body(0).await?;
        self.receipts.lock().await.insert(number, Some((etag.clone(), bytes.len() as u64)));
        Ok(Part { number, etag })
    }

    async fn complete(mut self, parts: Vec<Part>) -> Result<ObjectMeta> {
        let (xml, size) = manifest(self.receipts.get_mut(), &parts)?;
        if let Some(stream) = &mut self.stream {
            let tag = stream.get_mut().finish(&self.id, size).await?;
            let meta = self.store.verify_session(&self.key, &tag, size).await?;
            self.active = false;
            return Ok(meta);
        }
        let query = [("uploadId", self.id.as_str())];
        let mut headers = std::mem::take(&mut self.headers);
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/xml"),
        );
        let reply = self.store.request(Method::POST, &self.key, &query, headers, xml.as_bytes()).await?;
        let modified_s = reply.modified()?;
        let generation = reply.generation()?;
        let header =
            reply.response.headers().contains_key(reqwest::header::ETAG).then(|| reply.etag()).transpose()?;
        let UploadReply::Completed { key, etag } = decode(&reply.body(XML_LIMIT).await?)? else {
            return Err(malformed());
        };
        if key.is_some_and(|k| k != self.key)
            || tag_value(&etag).is_err()
            || header.is_some_and(|h| h != etag)
        {
            return Err(malformed());
        }
        self.active = false;
        Ok(ObjectMeta { key: std::mem::take(&mut self.key), etag, size, modified_s, generation })
    }

    async fn abort(mut self) -> Result<()> {
        let result = self.store.abort_upload(&self.key, &self.id).await;
        self.active = false;
        result
    }
}
#[cfg(test)]
#[path = "tests.rs"]
mod tests;
