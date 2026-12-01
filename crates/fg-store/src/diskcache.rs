//! `DiskCache`: a node's plain-file LRU of byte ranges and whole files within the
//! `FG_DISK_CACHE` budget, under the store (`local::Local`); and `Memo`, decoded immutable files in memory.

use crate::Ctx;
use bytes::Bytes;
use fg_model::Result;
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// A plain-file LRU cache of byte ranges within a byte budget (`FG_DISK_CACHE`). Recency is each
/// file's modification time, so a restart keeps it.
#[derive(Clone, Debug)]
pub struct DiskCache {
    pub(crate) dir: PathBuf,
    budget: u64,
    /// File name → (recency, bytes).
    index: Arc<Mutex<HashMap<String, (u64, u64)>>>,
    /// The next recency.
    clock: Arc<std::sync::atomic::AtomicU64>,
}

impl DiskCache {
    pub fn open(dir: &std::path::Path, budget: u64) -> Result<DiskCache> {
        std::fs::create_dir_all(dir).ctx("disk cache")?;
        let mut files = vec![];
        for entry in std::fs::read_dir(dir).ctx("disk cache")? {
            let meta = entry.as_ref().ok().and_then(|e| e.metadata().ok());
            let (Ok(entry), Some(meta)) = (entry, meta) else {
                continue;
            };
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.ends_with(".part") {
                let _ = std::fs::remove_file(entry.path()); // an upload cut short
                continue;
            }
            files.push((meta.modified().ctx("disk cache")?, name, meta.len()));
        }
        files.sort();
        let index = files.into_iter().zip(0..).map(|((_, name, len), n)| (name, (n, len)));
        let (index, clock): (HashMap<_, _>, Arc<std::sync::atomic::AtomicU64>) =
            (index.collect(), Arc::default());
        clock.store(index.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let cache = DiskCache { dir: dir.to_owned(), budget, index: Arc::new(Mutex::new(index)), clock };
        cache.evict(0);
        Ok(cache)
    }

    fn name(key: &str) -> String {
        blake3::hash(key.as_bytes()).to_hex()[..32].to_owned()
    }

    fn touch(&self, name: &str) {
        let next = self.clock.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(e) = self.index.lock().unwrap().get_mut(name) {
            e.0 = next;
        }
    }

    /// Marks entry `name` most recent, here and in its file's modification time.
    fn used(&self, name: &str) {
        self.touch(name);
        let now = std::time::SystemTime::now();
        let _ =
            std::fs::File::options().write(true).open(self.dir.join(name)).and_then(|f| f.set_modified(now));
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        let name = Self::name(key);
        self.index.lock().unwrap().get(&name)?;
        let bytes = std::fs::read(self.dir.join(&name)).ok()?;
        self.used(&name);
        Some(Bytes::from(bytes))
    }

    /// The size of the entry under `key`.
    pub(crate) fn len(&self, key: &str) -> Option<u64> {
        self.index.lock().unwrap().get(&Self::name(key)).map(|e| e.1)
    }

    /// The bytes `r` of the entry under `key`, read without the rest of it.
    pub(crate) fn read(&self, key: &str, r: Range<u64>) -> Option<Bytes> {
        use std::os::unix::fs::FileExt;
        let name = Self::name(key);
        let len = self.index.lock().unwrap().get(&name)?.1;
        if r.start > r.end || r.end > len {
            return None;
        }
        let mut buf = vec![0; (r.end - r.start) as usize];
        std::fs::File::open(self.dir.join(&name)).ok()?.read_exact_at(&mut buf, r.start).ok()?;
        self.touch(&name); // on disk, its recency stays its write: Lance reads a file in many ranges
        Some(Bytes::from(buf))
    }

    pub(crate) fn remove(&self, key: &str) {
        let name = Self::name(key);
        if self.index.lock().unwrap().remove(&name).is_some() {
            let _ = std::fs::remove_file(self.dir.join(name));
        }
    }

    /// An entry under `key` written piece by piece, held once `commit` takes it.
    pub(crate) fn begin(&self, key: &str) -> Option<Partial> {
        let name = Self::name(key);
        let part = self.dir.join(format!("{name}.part"));
        let file = std::fs::File::create(&part).ok()?;
        Some(Partial { file, part, name, len: 0, budget: self.budget })
    }

    /// Holds `p`, evicting the least recent entries to stay within the budget.
    pub(crate) fn commit(&self, p: Partial) {
        self.evict(p.len);
        if std::fs::rename(&p.part, self.dir.join(&p.name)).is_ok() {
            self.index.lock().unwrap().insert(p.name.clone(), (0, p.len));
            self.touch(&p.name);
        }
    }

    /// Stores `bytes` under `key`, evicting the least recent entries to stay within the budget.
    pub fn put(&self, key: &str, bytes: &[u8]) {
        let len = bytes.len() as u64;
        if len > self.budget {
            return;
        }
        self.evict(len);
        let name = Self::name(key);
        if std::fs::write(self.dir.join(&name), bytes).is_ok() {
            self.index.lock().unwrap().insert(name.clone(), (0, len));
            self.touch(&name);
        }
    }

    /// Removes least recent entries until `room` more bytes fit.
    fn evict(&self, room: u64) {
        let mut index = self.index.lock().unwrap();
        let mut used: u64 = index.values().map(|e| e.1).sum();
        while used + room > self.budget {
            let Some(oldest) = index.iter().min_by_key(|e| e.1.0).map(|e| e.0.clone()) else {
                return;
            };
            let (_, len) = index.remove(&oldest).unwrap();
            let _ = std::fs::remove_file(self.dir.join(oldest));
            used -= len;
        }
    }
}

/// A disk cache entry being written; dropped before `commit`, it leaves nothing.
#[derive(Debug)]
pub(crate) struct Partial {
    file: std::fs::File,
    part: PathBuf,
    name: String,
    len: u64,
    budget: u64,
}

impl Partial {
    /// Appends `bytes`; false once the entry fails or outgrows the budget.
    pub(crate) fn write(&mut self, bytes: &[u8]) -> bool {
        use std::io::Write;
        self.len += bytes.len() as u64;
        self.len <= self.budget && self.file.write_all(bytes).is_ok()
    }
}

impl Drop for Partial {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.part); // gone already once committed
    }
}

/// The bytes of decoded cell runs and manifests a store keeps in memory.
pub(crate) const MEMO: usize = 256 << 20;

/// Decoded immutable files by name, within a byte budget; the oldest go first.
pub(crate) struct Memo<T> {
    pub(crate) budget: usize,
    pub(crate) held: Mutex<Held<T>>,
}

/// Names oldest first with their bytes, the values, and the bytes in all.
type Held<T> = (std::collections::VecDeque<(String, usize)>, HashMap<String, T>, usize);

impl<T: Clone> Memo<T> {
    pub(crate) fn get(&self, key: &str) -> Option<T> {
        self.held.lock().unwrap().1.get(key).cloned()
    }

    pub(crate) fn put(&self, key: String, value: T, bytes: usize) {
        let mut held = self.held.lock().unwrap();
        let (order, map, used) = &mut *held;
        if bytes > self.budget || map.insert(key.clone(), value).is_some() {
            return;
        }
        *used += bytes;
        order.push_back((key, bytes));
        while *used > self.budget {
            let (old, n) = order.pop_front().expect("held bytes have entries");
            map.remove(&old);
            *used -= n;
        }
    }
}
