//! The disposable file index behind `Residency`. Each cached key is a body
//! file plus a small usage sidecar, both published by an atomic rename of a
//! private temporary file; an interest record is a sidecar without a body,
//! created exclusively (a hard link fails if the name exists), so one of
//! several racing processes is the first to see a key. Readers see a whole
//! old or a whole new file, never a torn one. Policy scans list one
//! directory and read sidecars only: a body is never opened to rank it.
//!
//! Concurrent processes may lose a usage increment when they rewrite one
//! sidecar at the same moment. The counts only rank disposable copies.
use bytes::Bytes;
use std::{
    fs, io,
    ops::RangeInclusive,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// An entry untouched for 30 days is never a hit and is dropped by decay.
const STALE_S: u64 = 2_592_000;
/// Admitted bodies: bytes and entries.
pub(super) const BYTES: u64 = 256 << 20;
pub(super) const ENTRIES: usize = 8192;
/// Interest records without a body. A process counts them once per
/// `CHECK` records it creates and trims above `INTEREST - CHECK`, so its
/// own records never take the directory past `INTEREST`.
const INTEREST: usize = 4096;
const CHECK: u64 = 256;
/// Usage counts halve once per this many touches, on average.
const DECAY: u64 = 4096;
/// A temporary file older than this was left by a crashed writer.
const ABANDONED: Duration = Duration::from_secs(3600);
const TEMP: &str = ".tmp-";

/// Ranking state of one key.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub(super) struct Usage {
    pub pin: bool,
    /// Touches, at most 15.
    pub uses: u8,
    /// Mean measured restore time.
    pub restore_us: u64,
    /// Unix seconds of the last touch.
    pub touched: u64,
    /// Unix nanoseconds of the last touch: recency.
    pub seq: u64,
    /// Unix nanoseconds of the first interest.
    pub created: u64,
    /// Touches ever recorded; with the key it picks the decay turns.
    pub touches: u64,
}

impl Usage {
    const LEN: usize = 42;

    fn encode(&self) -> [u8; Self::LEN] {
        let mut out = [0u8; Self::LEN];
        out[0] = self.pin as u8;
        out[1] = self.uses;
        for (i, n) in
            [self.restore_us, self.touched, self.seq, self.created, self.touches].into_iter().enumerate()
        {
            out[2 + i * 8..10 + i * 8].copy_from_slice(&n.to_le_bytes());
        }
        out
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != Self::LEN || bytes[0] > 1 {
            return None;
        }
        let n = |i: usize| u64::from_le_bytes(bytes[2 + i * 8..10 + i * 8].try_into().unwrap());
        Some(Self {
            pin: bytes[0] == 1,
            uses: bytes[1],
            restore_us: n(0),
            touched: n(1),
            seq: n(2),
            created: n(3),
            touches: n(4),
        })
    }

    /// Saved remote time per disk page.
    fn value(&self, size: u64) -> f64 {
        self.uses as f64 * self.restore_us.max(1) as f64 / size.max(4096) as f64
    }

    fn touch(&mut self, elapsed: Duration, now: Duration) {
        let micros = elapsed.as_micros().min(30_000_000) as u64;
        self.uses = self.uses.saturating_add(1).min(15);
        if micros != 0 {
            self.restore_us = (self.restore_us + micros) / 2;
        }
        self.touched = now.as_secs();
        self.seq = now.as_nanos() as u64;
        self.touches = self.touches.wrapping_add(1);
    }
}

fn now() -> Duration {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()
}

pub(super) struct Index {
    root: PathBuf,
    /// Interest records this handle created.
    created: AtomicU64,
    /// The SQLite index an older build kept beside the store.
    legacy: PathBuf,
}

/// One directory entry of the index.
struct Entry {
    stem: String,
    body: Option<u64>,
    usage: bool,
}

impl Index {
    pub(super) fn new(directory: &Path) -> Self {
        Self {
            root: directory.join("residency"),
            created: AtomicU64::new(0),
            legacy: directory.join("residency.sqlite"),
        }
    }

    /// Creates the private directory. A symlink in its place is refused.
    pub(super) fn open(&self) -> io::Result<()> {
        match fs::symlink_metadata(&self.root) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(io::Error::other("residency root is not a directory")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let mut builder = fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                match builder.create(&self.root) {
                    // Another process created it first: check what it made.
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return self.open(),
                    created => created?,
                }
            }
            Err(e) => return Err(e),
        }
        // A cache of another layout is disposable.
        for suffix in ["", "-journal", "-wal", "-shm"] {
            let mut path = self.legacy.clone().into_os_string();
            path.push(suffix);
            let _ = fs::remove_file(path);
        }
        Ok(())
    }

    /// A blob range keeps a visible prefix, so tools can tell it apart.
    fn stem(key: &str) -> String {
        let name = tl_core::digest("residency-entry", [key]);
        if key.starts_with("blob:") { format!("blob-{name}") } else { name }
    }

    fn body(&self, stem: &str) -> PathBuf {
        self.root.join(format!("{stem}.body"))
    }

    fn usage(&self, stem: &str) -> PathBuf {
        self.root.join(format!("{stem}.use"))
    }

    fn temporary(&self, bytes: &[u8]) -> io::Result<PathBuf> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = self.root.join(format!("{TEMP}{}-{}-{n}", std::process::id(), now().as_nanos()));
        fs::write(&path, bytes)?;
        Ok(path)
    }

    /// Replaces `path` whole.
    fn publish(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let temporary = self.temporary(bytes)?;
        fs::rename(&temporary, path).inspect_err(|_| {
            let _ = fs::remove_file(&temporary);
        })
    }

    /// Creates `path` only if absent. Returns whether this call created it.
    fn create(&self, path: &Path, bytes: &[u8]) -> io::Result<bool> {
        let temporary = self.temporary(bytes)?;
        let linked = fs::hard_link(&temporary, path);
        let _ = fs::remove_file(&temporary);
        match linked {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn read_usage(&self, stem: &str) -> Option<Usage> {
        Usage::decode(&fs::read(self.usage(stem)).ok()?)
    }

    fn write_usage(&self, stem: &str, usage: &Usage) -> io::Result<()> {
        self.publish(&self.usage(stem), &usage.encode())?;
        self.turn(stem, usage)
    }

    /// Decay runs on one touch in `DECAY` on average: the same rate as a
    /// shared turn counter, without one across processes. The turn is a
    /// pure function of the key and its touch count, so it is reproducible.
    fn turn(&self, stem: &str, usage: &Usage) -> io::Result<()> {
        let turn = blake3::hash(format!("{stem}:{}", usage.touches).as_bytes());
        let draw = u64::from_le_bytes(turn.as_bytes()[..8].try_into().unwrap());
        if draw.is_multiple_of(DECAY) { self.decay() } else { Ok(()) }
    }

    fn remove(&self, stem: &str) {
        let _ = fs::remove_file(self.body(stem));
        let _ = fs::remove_file(self.usage(stem));
    }

    /// A first unpinned fill records interest; a second touch or a pinned
    /// fill admits the bytes. A lookup (`fill` absent) touches only on a hit.
    pub(super) fn access(
        &self,
        key: &str,
        size: RangeInclusive<u64>,
        pin: bool,
        fill: Option<(Bytes, Duration)>,
    ) -> io::Result<Option<Bytes>> {
        let stem = Self::stem(key);
        let now = now();
        let Some((bytes, elapsed)) = fill else {
            let Some(mut usage) = self.read_usage(&stem) else { return Ok(None) };
            if usage.touched.saturating_add(STALE_S) < now.as_secs() {
                return Ok(None);
            }
            let body = self.body(&stem);
            match fs::symlink_metadata(&body) {
                Ok(meta) if meta.is_file() && size.contains(&meta.len()) => {}
                _ => return Ok(None),
            }
            let value = match fs::read(&body) {
                Ok(value) if size.contains(&(value.len() as u64)) => Bytes::from(value),
                _ => return Ok(None),
            };
            usage.pin |= pin;
            usage.touch(Duration::ZERO, now);
            self.write_usage(&stem, &usage)?;
            return Ok(Some(value));
        };
        let mut fresh = Usage { created: now.as_nanos() as u64, ..Usage::default() };
        fresh.touch(elapsed, now);
        // A first record takes the measured time as is, not half of it.
        fresh.restore_us = elapsed.as_micros().min(30_000_000) as u64;
        let first = self.read_usage(&stem).is_none() && self.create(&self.usage(&stem), &fresh.encode())?;
        if first {
            self.turn(&stem, &fresh)?;
        }
        let mut usage = if first { fresh } else { self.read_usage(&stem).unwrap_or(fresh) };
        if !first {
            usage.touch(elapsed, now);
        }
        if !pin && first {
            if self.created.fetch_add(1, Ordering::Relaxed).is_multiple_of(CHECK) {
                self.trim_interest()?;
            }
            return Ok(None);
        }
        usage.pin |= pin;
        self.write_usage(&stem, &usage)?;
        self.publish(&self.body(&stem), &bytes)?;
        self.evict(BYTES, ENTRIES).map(|()| None)
    }

    /// One bounded listing. Abandoned temporary files are removed on the way.
    fn scan(&self) -> io::Result<Vec<Entry>> {
        let mut entries: tl_core::Map<String, Entry> = tl_core::Map::new();
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            let name = item.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with(TEMP) {
                // A file another process removed since the listing is skipped.
                let Ok(meta) = item.metadata() else { continue };
                let old = meta.modified()?.elapsed().is_ok_and(|age| age > ABANDONED);
                if old {
                    let _ = fs::remove_file(item.path());
                }
                continue;
            }
            let (stem, body) = match (name.strip_suffix(".body"), name.strip_suffix(".use")) {
                (Some(stem), _) => match item.metadata() {
                    Ok(meta) => (stem, Some(meta.len())),
                    Err(_) => continue,
                },
                (_, Some(stem)) => (stem, None),
                _ => continue,
            };
            let entry = entries.entry(stem.to_owned()).or_insert(Entry {
                stem: stem.to_owned(),
                body: None,
                usage: false,
            });
            match body {
                Some(len) => entry.body = Some(len),
                None => entry.usage = true,
            }
        }
        Ok(entries.into_values().collect())
    }

    /// Keeps the newest `INTEREST - CHECK` interest records.
    fn trim_interest(&self) -> io::Result<()> {
        let interest: Vec<_> = self.scan()?.into_iter().filter(|e| e.body.is_none() && e.usage).collect();
        if interest.len() as u64 <= INTEREST as u64 - CHECK {
            return Ok(());
        }
        let mut ranked: Vec<_> =
            interest.iter().map(|e| (self.read_usage(&e.stem).map_or(0, |u| u.created), &e.stem)).collect();
        ranked.sort_by(|a, b| b.cmp(a));
        for (_, stem) in ranked.into_iter().skip(INTEREST - CHECK as usize) {
            // Only an interest record: a body published since keeps its sidecar.
            if !self.body(stem).exists() {
                let _ = fs::remove_file(self.usage(stem));
            }
        }
        Ok(())
    }

    /// Once bodies exceed `bytes` or `entries`, keeps the best ranked within
    /// both: pins first, then saved remote time per disk page, then recency.
    pub(super) fn evict(&self, bytes: u64, entries: usize) -> io::Result<()> {
        let bodies: Vec<_> = self.scan()?.into_iter().filter_map(|e| Some((e.body?, e.stem))).collect();
        let used = bodies.iter().map(|(size, _)| size).sum::<u64>();
        if used <= bytes && bodies.len() <= entries {
            return Ok(());
        }
        let mut ranked: Vec<_> = bodies
            .into_iter()
            .map(|(size, stem)| (self.read_usage(&stem).unwrap_or_default(), size, stem))
            .collect();
        ranked.sort_by(|(a, a_size, _), (b, b_size, _)| {
            b.pin.cmp(&a.pin).then(b.value(*b_size).total_cmp(&a.value(*a_size))).then(b.seq.cmp(&a.seq))
        });
        let mut kept = (0u64, 0u64);
        for (_, size, stem) in ranked {
            kept = (kept.0.saturating_add(size), kept.1 + 1);
            if kept.0 > bytes || kept.1 > entries as u64 {
                self.remove(&stem);
            }
        }
        Ok(())
    }

    /// Halves every count and drops entries untouched for 30 days.
    fn decay(&self) -> io::Result<()> {
        let now = now().as_secs();
        for entry in self.scan()? {
            let Some(mut usage) = self.read_usage(&entry.stem) else { continue };
            if usage.touched.saturating_add(STALE_S) < now {
                self.remove(&entry.stem);
            } else if usage.uses > 0 {
                usage.uses /= 2;
                self.publish(&self.usage(&entry.stem), &usage.encode())?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn usage_of(&self, key: &str) -> Option<Usage> {
        self.read_usage(&Self::stem(key))
    }

    #[cfg(test)]
    pub(super) fn bodies(&self) -> io::Result<(u64, usize)> {
        let bodies: Vec<_> = self.scan()?.into_iter().filter_map(|e| e.body).collect();
        Ok((bodies.iter().sum(), bodies.len()))
    }

    #[cfg(test)]
    pub(super) fn interest(&self) -> io::Result<usize> {
        Ok(self.scan()?.into_iter().filter(|e| e.body.is_none() && e.usage).count())
    }
}
