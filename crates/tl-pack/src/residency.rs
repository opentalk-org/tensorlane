//! Optional worker residency. The index holds disposable copies only.
//! Every hit still passes the live grant and authoritative extent checks.
use crate::{Location, MIB};
use bytes::Bytes;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tl_core::{Digest, Result, invalid, runtime};
use tl_run::StoreId;

mod index;
pub(crate) mod partition;
#[cfg(test)]
mod tests;

struct Site {
    index: index::Index,
    /// Whether the directory exists. The lock also serializes this
    /// process's accesses; other processes rely on atomic file operations.
    opened: Mutex<bool>,
    miss_started: Mutex<tl_core::Map<String, Instant>>,
}

#[derive(Clone)]
pub struct Residency {
    site: Arc<Site>,
    /// `Some(true)` pins on first read, `Some(false)` admits on a second
    /// touch, `None` disables the cache.
    pub mode: Option<bool>,
}

impl Residency {
    /// `directory` holds the disposable index.
    pub fn new(directory: &Path) -> Self {
        Self {
            site: Arc::new(Site {
                index: index::Index::new(directory),
                opened: Mutex::new(false),
                miss_started: Mutex::new(tl_core::Map::new()),
            }),
            mode: None,
        }
    }

    pub fn from_persist(mode: tl_graph::PersistMode) -> Option<bool> {
        match mode {
            tl_graph::PersistMode::Disk => Some(true),
            tl_graph::PersistMode::Auto | tl_graph::PersistMode::Stored => Some(false),
            tl_graph::PersistMode::Ephemeral => None,
        }
    }

    pub fn joined(store: &StoreId, mode: tl_graph::PersistMode) -> Result<Option<Self>> {
        let Some(pin) = Self::from_persist(mode) else { return Ok(None) };
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .ok_or_else(|| invalid("missing joined worker cache home"))?;
        let root = home.join(".cache/tensorlane/stores").join(tl_core::digest("worker-store", [&store.0]));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.recursive(true).create(&root).map_err(runtime)?;
        let mut cache = Self::new(&root);
        cache.mode = Some(pin);
        Ok(Some(cache))
    }

    // A subrange cannot be verified against a whole-file checksum.
    // Bind the worker's disposable copy to the protected physical extent.
    pub async fn partial(
        &self,
        key: &str,
        size: u64,
        fetch: impl Future<Output = Result<Bytes>> + Send,
    ) -> Result<Bytes> {
        let checksum = |body: &[u8]| tl_core::digest("cached-blob-part", [key.as_bytes(), body]);
        if let Some(data) = self.access(key, size + 64, None).await?
            && data.len() as u64 == size + 64
            && &data[..64] == checksum(&data[64..]).as_bytes()
        {
            crate::grants::traffic::count_received(size, true);
            return Ok(data.slice(64..));
        }
        let start = Instant::now();
        let bytes = fetch.await?;
        let elapsed = start.elapsed();
        let mut copy = checksum(&bytes).into_bytes();
        copy.extend_from_slice(&bytes);
        self.access(key, size + 64, Some((copy.into(), elapsed))).await?;
        Ok(bytes)
    }

    pub fn key<'a>(
        &self,
        id: &StoreId,
        size: u64,
        locations: impl Iterator<Item = &'a Location>,
    ) -> Option<String> {
        self.mode?;
        if size > 16 * MIB as u64 {
            return None;
        }
        let mut d = Digest::new("disk-range-v1");
        d.add(id.0.as_bytes());
        for l in locations {
            d.add(l.key.as_bytes());
            d.add(l.etag.as_bytes());
            d.add(&l.offset.to_le_bytes());
            d.add(&l.len.to_le_bytes());
            d.add(&l.generation.to_le_bytes());
            d.add(l.checksum.as_bytes());
        }
        Some(d.finish())
    }

    pub async fn access(
        &self,
        key: &str,
        size: u64,
        fill: Option<(Bytes, Duration)>,
    ) -> Result<Option<Bytes>> {
        let site = self.site.clone();
        let key = key.to_owned();
        let pin = self.mode == Some(true);
        // A missing or unreadable cache cannot affect the underlying table.
        tokio::task::spawn_blocking(move || site.access(&key, size..=size, pin, fill).unwrap_or_default())
            .await
            .map_err(runtime)
    }
}

impl Site {
    fn access(
        &self,
        key: &str,
        size: std::ops::RangeInclusive<u64>,
        pin: bool,
        fill: Option<(Bytes, Duration)>,
    ) -> std::io::Result<Option<Bytes>> {
        let mut opened = self.opened.lock().unwrap_or_else(|e| e.into_inner());
        if !*opened {
            self.index.open()?;
            *opened = true;
        }
        self.index.access(key, size, pin, fill)
    }
}
