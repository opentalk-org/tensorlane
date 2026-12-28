//! One conditional request per object. A range is pinned by that GET itself.
use super::{R2, Reply, condition};
use crate::{Condition, ObjectMeta, ObjectReader, ObjectWriter, Read};
use reqwest::{
    Method, StatusCode,
    header::{CONTENT_LENGTH, CONTENT_RANGE, HeaderMap, RANGE},
};
use serde::Deserialize;
use tl_core::{Error, Result, invalid, repo_path, runtime};

pub(super) fn length(reply: &Reply) -> Result<u64> {
    reply
        .response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| runtime("invalid R2 response length or range"))
}

fn meta(reply: &Reply, key: &str, size: u64) -> Result<ObjectMeta> {
    Ok(ObjectMeta {
        key: key.into(),
        size,
        generation: reply.generation()?,
        etag: reply.etag()?,
        modified_s: reply.modified()?,
    })
}

impl ObjectReader for R2 {
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        let reply = self.request(Method::HEAD, key, &[], HeaderMap::new(), &[]).await?;
        if reply.response.status() != StatusCode::OK {
            return Err(runtime("invalid R2 HEAD response"));
        }
        meta(&reply, key, length(&reply)?)
    }

    async fn get(&self, read: Read<'_>) -> Result<Vec<u8>> {
        let headers = read_headers(read.if_match, read.range.as_ref(), self.limit)?;
        let reply = self.request(Method::GET, read.key, &[], headers, &[]).await?;
        downloaded(reply, read.if_match, read.range.as_ref(), self.limit).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectMeta>> {
        if !(1..=1024).contains(&limit) || prefix.len() > 1024 || after.is_some_and(|a| a.len() > 1024) {
            return Err(invalid("invalid inventory page size"));
        }
        let mut out = Vec::<ObjectMeta>::new();
        loop {
            let count = (limit - out.len()).min(1000);
            let max = count.to_string();
            let mut query = vec![("list-type", "2"), ("max-keys", max.as_str()), ("prefix", prefix)];
            if let Some(cursor) = out.last().map(|m| m.key.as_str()).or(after) {
                query.push(("start-after", cursor));
            }
            let reply = self.request(Method::GET, "", &query, HeaderMap::new(), &[]).await?;
            let body = reply.body(8 << 20).await?;
            let Inventory::ListBucketResult { truncated, entries } = super::decode(&body)?;
            if entries.len() > count || truncated && entries.is_empty() {
                return Err(Error::PlanStale);
            }
            for item in entries {
                let key = repo_path(&item.key)?;
                let previous = out.last().map(|m| m.key.as_str()).or(after);
                if key.len() > 1024 || !key.starts_with(prefix) || previous.is_some_and(|p| key <= p) {
                    return Err(Error::PlanStale);
                }
                condition(&Condition::Match(item.etag.clone()))?;
                let modified = chrono::DateTime::parse_from_rfc3339(&item.last_modified)
                    .map_err(|_| runtime("invalid R2 modification time"))?;
                out.push(ObjectMeta {
                    key: item.key,
                    etag: item.etag,
                    generation: None,
                    size: item.size,
                    modified_s: modified.timestamp().try_into().map_err(|_| Error::PlanStale)?,
                });
            }
            if !truncated || out.len() == limit {
                return Ok(out);
            }
        }
    }
}

#[derive(Deserialize)]
enum Inventory {
    ListBucketResult {
        #[serde(rename = "IsTruncated")]
        truncated: bool,
        #[serde(rename = "Contents", default)]
        entries: Vec<Entry>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Entry {
    key: String,
    #[serde(rename = "ETag")]
    etag: String,
    size: u64,
    last_modified: String,
}

pub(super) fn write_headers(url: &reqwest::Url, guard: &Condition) -> Result<HeaderMap> {
    if url.host_str() == Some(super::GCS) && guard == &Condition::Absent {
        let mut headers = HeaderMap::new();
        headers.insert("x-goog-if-generation-match", "0".parse().unwrap());
        return Ok(headers);
    }
    condition(guard)
}

impl ObjectWriter for R2 {
    async fn put(&self, key: &str, bytes: &[u8], guard: Condition) -> Result<ObjectMeta> {
        let size = bytes.len() as u64;
        self.check(size)?;
        let reply = self.request(Method::PUT, key, &[], self.write_guard(key, &guard).await?, bytes).await?;
        let object = meta(&reply, key, size)?;
        reply.body(0).await?;
        Ok(object)
    }
}

pub(super) fn read_headers(
    tag: Option<&str>,
    range: Option<&std::ops::Range<u64>>,
    limit: u64,
) -> Result<HeaderMap> {
    let mut headers = match tag {
        Some(tag) => condition(&Condition::Match(tag.into()))?,
        None => HeaderMap::new(),
    };
    if let Some(r) = range {
        if r.is_empty() || r.end - r.start > limit {
            return Err(invalid("invalid R2 read range"));
        }
        headers.insert(
            RANGE,
            format!("bytes={}-{}", r.start, r.end - 1)
                .parse()
                .map_err(|_| runtime("invalid R2 range response"))?,
        );
    }
    Ok(headers)
}

pub(super) async fn downloaded(
    reply: Reply,
    tag: Option<&str>,
    span: Option<&std::ops::Range<u64>>,
    limit: u64,
) -> Result<Vec<u8>> {
    let n = length(&reply)?;
    let range = reply.response.headers().get(CONTENT_RANGE);
    match (reply.response.status(), span, range) {
        (StatusCode::OK, None, None) if n <= limit => (),
        (StatusCode::PARTIAL_CONTENT, Some(r), Some(actual)) => {
            let (bounds, size) = actual
                .to_str()
                .ok()
                .and_then(|s| s.strip_prefix("bytes "))
                .and_then(|s| s.split_once('/'))
                .ok_or_else(|| runtime("invalid R2 response length or range"))?;
            let size = size.parse::<u64>().map_err(|_| runtime("invalid R2 range response"))?;
            if bounds != format!("{}-{}", r.start, r.end - 1) || r.end > size || n != r.end - r.start {
                return Err(runtime("invalid R2 range response"));
            }
        }
        _ => return Err(runtime("invalid R2 range response")),
    }
    if let Some(tag) = tag
        && tag != reply.etag()?
    {
        return Err(runtime("R2 response disagrees with requested ETag"));
    }
    let data = reply.body(usize::try_from(n).map_err(|_| runtime("invalid R2 range response"))?).await?;
    if data.len() as u64 != n {
        return Err(runtime("invalid R2 range response"));
    }
    Ok(data)
}
