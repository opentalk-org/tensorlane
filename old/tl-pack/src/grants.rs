//! Ephemeral bearer capabilities. Relay only on authenticated assignment and transfer streams.
use crate::{Location, Residency};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use std::ops::Range;
use tl_core::{Hash, Result, invalid};
use tl_storage::{Multipart, ObjectStore, R2};

pub(crate) mod traffic;
pub(crate) mod window;

/// The largest single transfer part.
pub const PART_BYTES: u64 = 16 << 20;

#[derive(Clone, Serialize, Deserialize)]
pub struct ReadGrant {
    url: String,
    #[serde(skip)]
    directory: Option<std::path::PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    location: Option<String>,
    /// The worker's disposable copy of this extent, if any.
    #[serde(skip)]
    pub disk: Option<Residency>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    rest: Vec<String>,
    etag: String,
    range: Range<u64>,
    checksum: Hash,
    /// Bytes the worker already holds for this extent.
    #[serde(skip)]
    pub cached: Option<Bytes>,
    /// The owner's own location of these bytes, read without a grant.
    #[serde(skip)]
    pub local: Option<Box<Location>>,
    /// The object an owner-side extent grant reads, for window coalescing.
    #[serde(skip)]
    object: Option<String>,
    /// A signed window this extent may be read through: the window's id
    /// among its grants' windows, and the window's range.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window: Option<(String, Range<u64>)>,
    /// The window's signed URL, resolved from the grants that carry it.
    #[serde(skip)]
    window_url: Option<String>,
}
impl ReadGrant {
    /// The checksum of the whole extent or blob this grant reads.
    pub fn checksum(&self) -> &Hash {
        &self.checksum
    }

    /// Transfer parts: one per `PART` bytes.
    pub fn parts(&self) -> usize {
        1 + self.rest.len()
    }

    pub fn bytes(&self) -> u64 {
        self.range.end.saturating_sub(self.range.start)
    }
    pub fn issue(
        store: &impl ObjectStore,
        key: &str,
        etag: &str,
        range: Range<u64>,
        checksum: Hash,
    ) -> Result<Self> {
        let url = store.r2()?.read_url(key, etag, &range)?;
        Ok(Self::range(url, etag, range, checksum))
    }

    /// Read what a client uploaded for an edit. A browser or plain Python has
    /// no BLAKE3, so its receipt may leave the checksum out: the generation
    /// and length are still exact, and the node that reads the bytes derives
    /// the content address itself.
    pub fn uploaded(
        store: &impl ObjectStore,
        key: &str,
        etag: &str,
        range: Range<u64>,
        checksum: Option<Hash>,
    ) -> Result<Self> {
        Self::issue(store, key, etag, range, checksum.unwrap_or_default())
    }

    /// Only `uploaded` grants can lack a checksum.
    fn intact(&self, bytes: &[u8]) -> bool {
        self.checksum.is_empty() || blake3::hash(bytes).to_hex().as_str() == self.checksum
    }

    fn range(url: String, etag: &str, range: Range<u64>, checksum: Hash) -> Self {
        Self {
            url,
            directory: None,
            location: None,
            disk: None,
            etag: etag.into(),
            range,
            checksum,
            cached: None,
            local: None,
            rest: Vec::new(),
            object: None,
            window: None,
            window_url: None,
        }
    }

    /// Only a receiver with a matching private override binding can activate
    /// a disk read. Serialized object names never supply the directory.
    pub fn bind_override(&mut self, root: &std::path::Path, store: &tl_run::StoreId) -> Result<()> {
        let Some(key) = self.url.strip_prefix("local:") else { return Err(tl_core::Error::PlanStale) };
        if key.split_once('/').is_none_or(|(prefix, _)| prefix != store.0)
            || self.rest.iter().any(|url| url != &self.url)
        {
            return Err(tl_core::Error::PlanStale);
        }
        self.directory = Some(root.join("objects"));
        Ok(())
    }

    async fn read(&self, url: &str, range: &Range<u64>) -> Result<Bytes> {
        if let Some(key) = url.strip_prefix("local:") {
            let directory = self.directory.clone().ok_or(tl_core::Error::PlanStale)?;
            let data =
                tl_storage::Local::read_generation(directory, key.into(), self.etag.clone(), range.clone())
                    .await?;
            traffic::count_received(data.len() as u64, false);
            return Ok(data.into());
        }
        traffic::download(url, &self.etag, range).await
    }

    /// Resolves this extent's window URL from the windows of its grants.
    pub(crate) fn resolve_window(&mut self, windows: &tl_core::Map<String, String>) {
        self.window_url = self.window.as_ref().and_then(|(id, _)| windows.get(id).cloned());
    }

    /// This extent's bytes, sliced from its shared window when it has one.
    async fn extent_bytes(&self) -> Result<Bytes> {
        let (Some((_, window)), Some(url)) = (&self.window, &self.window_url) else {
            return self.read(&self.url, &self.range).await;
        };
        if self.range.start < window.start || self.range.end > window.end {
            return Err(invalid("extent outside its window"));
        }
        let bytes = window::fetch(url, || self.read(url, window)).await?;
        if bytes.len() as u64 != window.end - window.start {
            return Err(invalid("short window"));
        }
        let from = (self.range.start - window.start) as usize;
        Ok(bytes.slice(from..from + self.bytes() as usize))
    }

    fn disk(p: &Location, range: Range<u64>) -> Self {
        Self::range(format!("local:{}", p.key), &p.etag, range, p.checksum.clone())
    }

    pub fn extent(store: &impl ObjectStore, p: &Location, range: Range<u64>) -> Result<Self> {
        if store.namespace().is_none() {
            return Ok(Self::disk(p, range));
        }
        let mut grant = Self::issue(store, &p.key, &p.etag, range.clone(), p.checksum.clone())?;
        let mut key = tl_core::Digest::new("worker-range");
        key.add(p.key.as_bytes());
        key.add(p.etag.as_bytes());
        key.add(&p.generation.to_le_bytes());
        key.add(&range.start.to_le_bytes());
        key.add(&range.end.to_le_bytes());
        key.add(p.checksum.as_bytes());
        grant.location = Some(key.finish());
        grant.object = Some(p.key.clone());
        Ok(grant)
    }

    fn resident(&self) -> Option<(&Residency, &str)> {
        if self.bytes() > PART_BYTES {
            return None;
        }
        self.disk.as_ref().zip(self.location.as_deref())
    }

    pub fn blob(store: &impl ObjectStore, p: Location, remaining: &mut u64) -> Result<Self> {
        let end = p.offset.checked_add(p.len).ok_or(tl_core::Error::PlanStale)?;
        *remaining = remaining
            .checked_sub(p.len.div_ceil(PART_BYTES))
            .ok_or_else(|| invalid("blob exceeds transfer page"))?;
        if store.namespace().is_none() {
            let mut grant = Self::disk(&p, p.offset..end);
            grant.rest = vec![grant.url.clone(); p.len.div_ceil(PART_BYTES).saturating_sub(1) as usize];
            return Ok(grant);
        }
        Self::segmented(store, &p.key, &p.etag, p.offset..end, p.checksum)
    }

    pub fn segmented(
        store: &impl ObjectStore,
        key: &str,
        etag: &str,
        range: Range<u64>,
        checksum: Hash,
    ) -> Result<Self> {
        if range.end.saturating_sub(range.start).div_ceil(PART_BYTES) > 512 {
            return Err(invalid("invalid part count"));
        }
        let end = range.end;
        let mut grant = Self::issue(
            store,
            key,
            etag,
            range.start..end.min(range.start.saturating_add(PART_BYTES)),
            checksum,
        )?;
        while grant.range.end < end {
            let from = grant.range.end;
            grant.range.end = end.min(from.saturating_add(PART_BYTES));
            grant.rest.push(store.r2()?.read_url(key, etag, &(from..grant.range.end))?);
        }
        Ok(grant)
    }

    pub async fn part(&self, i: usize) -> Result<Bytes> {
        if i > self.rest.len() || 1 + self.rest.len() as u64 != self.bytes().div_ceil(PART_BYTES) || i >= 512
        {
            return Err(invalid("invalid transfer part"));
        }
        let url = if i == 0 { &self.url } else { &self.rest[i - 1] };
        let start = self.range.start + i as u64 * PART_BYTES;
        self.read(url, &(start..self.range.end.min(start.saturating_add(PART_BYTES)))).await
    }

    pub(crate) async fn verify(&self) -> Result<()> {
        if self.rest.is_empty() {
            self.download().await?;
        } else {
            let mut digest = blake3::Hasher::new();
            for i in 0..=self.rest.len() {
                digest.update(&self.part(i).await?);
            }
            if digest.finalize().to_hex().as_str() != self.checksum {
                return Err(invalid("invalid uploaded blob checksum"));
            }
        }
        Ok(())
    }

    // A subrange grant authenticates generation and exact bounds. Its
    // checksum identifies the containing blob, not these individual bytes.
    pub(crate) async fn partial(&self) -> Result<Bytes> {
        if !self.rest.is_empty() || self.bytes() > PART_BYTES {
            return Err(invalid("invalid blob range"));
        }
        let fetch = self.read(&self.url, &self.range);
        if let Some((cache, key)) = self.resident() {
            return cache.partial(&format!("blob:{key}"), self.bytes(), fetch).await;
        }
        fetch.await
    }

    pub async fn download(&self) -> Result<Bytes> {
        if !self.rest.is_empty() {
            return Err(invalid("expected a single grant"));
        }
        if self.cached.is_none()
            && let Some((cache, key)) = self.resident()
            && let Some(bytes) = cache.access(key, self.bytes(), None).await?
            && blake3::hash(&bytes).to_hex().as_str() == self.checksum
        {
            traffic::count_received(self.bytes(), true);
            return Ok(bytes);
        }
        let start = std::time::Instant::now();
        let bytes: Bytes = match &self.cached {
            Some(data) => {
                traffic::count_received(data.len() as u64, true);
                data.clone()
            }
            None => self.extent_bytes().await?,
        };
        if bytes.len() as u64 != self.bytes() || !self.intact(&bytes) {
            return Err(invalid("payload checksum mismatch"));
        }
        if let Some((cache, key)) = self.resident() {
            cache.access(key, self.bytes(), Some((bytes.clone(), start.elapsed()))).await?;
        }
        Ok(bytes)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct WriteGrant {
    url: String,
    len: u64,
    /// What the signature requires an SDK to send with the bytes.
    #[serde(default, skip_serializing_if = "tl_core::Map::is_empty")]
    headers: tl_core::Map<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stream: Option<(u64, u64)>,
}
impl WriteGrant {
    pub fn part(upload: &tl_storage::R2Upload, i: usize, width: u64, total: u64) -> Result<Self> {
        let start = (i as u64).checked_mul(width).ok_or(tl_core::Error::PlanStale)?;
        let len = width.min(total.saturating_sub(start));
        let url = upload.part_url(i as u32 + 1, len)?;
        Ok(Self { url, len, headers: Default::default(), stream: upload.ordered().then_some((start, total)) })
    }

    pub(crate) fn ordered(&self) -> bool {
        self.stream.is_some()
    }

    pub fn issue(store: &impl ObjectStore, key: &str, len: u64) -> Result<Self> {
        // The signed URL creates an object and never replaces one.
        let headers = [("if-none-match".into(), "*".into())].into();
        Ok(Self { url: store.r2()?.write_url(key, len)?, len, headers, stream: None })
    }

    pub async fn upload_edit(grants: Vec<Self>, mut data: Bytes) -> Result<Vec<(String, Hash)>> {
        let parallel = if grants.iter().any(Self::ordered) { 1 } else { 8 };
        if grants.is_empty()
            || grants.len() > 8
            || grants.iter().fold(0u64, |sum, g| sum.saturating_add(g.len)) != data.len() as u64
        {
            return Err(invalid("invalid edit grant sizes"));
        }
        stream::iter(grants)
            .map(move |grant| {
                let part = data.split_to(grant.len as usize);
                async move {
                    let hash = blake3::hash(&part).to_hex().to_string();
                    Ok((grant.upload(part).await?, hash))
                }
            })
            .buffered(parallel)
            .try_collect()
            .await
    }

    pub async fn upload(&self, data: Bytes) -> Result<String> {
        if data.len() as u64 != self.len {
            return Err(invalid("payload differs from approved length"));
        }
        match self.stream {
            Some((start, total)) => {
                traffic::count_upload(self.len, R2::upload_chunk(&self.url, start, total, data)).await
            }
            None => traffic::count_upload(self.len, R2::upload(&self.url, data)).await,
        }
    }
}
