//! Objects and multipart uploads. ETags are unique counters, not content hashes: the stub
//! must never be the bottleneck, and clients only compare ETags for equality. Bodies of
//! `KEEP` bytes or more live in a file-backed arena (page cache), never in anonymous memory.
use crate::arena::Arena;
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

const KEEP: usize = 64 << 10;

#[derive(Clone)]
pub struct Object {
    pub data: Bytes,
    pub etag: String,
    pub modified: SystemTime,
}

/// A write precondition from `If-None-Match: *` or `If-Match`.
pub enum Guard {
    Any,
    Absent,
    Match(String),
}

pub enum Failure {
    NoSuchKey,
    NoSuchUpload,
    Precondition,
    InvalidPart,
    Storage,
}

#[derive(Default)]
struct Upload {
    key: String,
    parts: HashMap<u32, (String, Bytes)>,
}

#[derive(Default)]
pub struct Store {
    // One BTreeMap per bucket keeps LIST ordered without sorting per request.
    buckets: Mutex<HashMap<String, BTreeMap<String, Object>>>,
    uploads: Mutex<HashMap<String, Upload>>,
    counter: AtomicU64,
    /// Replaced on `clear`: the old file is freed when its last body drops.
    arena: Mutex<Option<Arc<Arena>>>,
}

impl Store {
    fn tag(&self) -> String {
        format!("\"{:032x}\"", self.counter.fetch_add(1, Ordering::Relaxed) + 1)
    }

    pub fn create_bucket(&self, bucket: &str) {
        self.buckets.lock().unwrap().entry(bucket.into()).or_default();
    }

    pub fn has_bucket(&self, bucket: &str) -> bool {
        self.buckets.lock().unwrap().contains_key(bucket)
    }

    /// Drops every object and pending upload; buckets stay.
    pub fn clear(&self) {
        for objects in self.buckets.lock().unwrap().values_mut() {
            objects.clear();
        }
        self.uploads.lock().unwrap().clear();
        *self.arena.lock().unwrap() = None;
    }

    /// A received body, moved to the arena when large.
    pub fn keep(&self, data: Bytes) -> Result<Bytes, Failure> {
        if data.len() < KEEP {
            return Ok(data);
        }
        let len = data.len();
        self.keep_pieces(std::iter::once(data.as_ref()), len)
    }

    fn keep_pieces<'a>(&self, pieces: impl Iterator<Item = &'a [u8]>, len: usize) -> Result<Bytes, Failure> {
        let arena = {
            let mut slot = self.arena.lock().unwrap();
            if slot.is_none() {
                *slot = Some(Arc::new(Arena::new().map_err(|_| Failure::Storage)?));
            }
            slot.clone().unwrap()
        };
        arena.keep(pieces, len).map_err(|_| Failure::Storage)
    }

    pub fn bytes(&self) -> u64 {
        let buckets = self.buckets.lock().unwrap();
        buckets.values().flat_map(|b| b.values()).map(|o| o.data.len() as u64).sum()
    }

    pub fn get(&self, bucket: &str, key: &str) -> Option<Object> {
        self.buckets.lock().unwrap().get(bucket)?.get(key).cloned()
    }

    fn check(current: Option<&Object>, guard: &Guard) -> Result<(), Failure> {
        match (guard, current) {
            (Guard::Any, _) => Ok(()),
            (Guard::Absent, None) => Ok(()),
            (Guard::Match(tag), Some(o)) if &o.etag == tag => Ok(()),
            (Guard::Match(_), None) => Err(Failure::NoSuchKey),
            _ => Err(Failure::Precondition),
        }
    }

    pub fn put(&self, bucket: &str, key: &str, data: Bytes, guard: &Guard) -> Result<Object, Failure> {
        let object = Object { data, etag: self.tag(), modified: SystemTime::now() };
        let mut buckets = self.buckets.lock().unwrap();
        let objects = buckets.entry(bucket.into()).or_default();
        Self::check(objects.get(key), guard)?;
        objects.insert(key.into(), object.clone());
        Ok(object)
    }

    pub fn delete(&self, bucket: &str, key: &str) -> bool {
        let mut buckets = self.buckets.lock().unwrap();
        buckets.get_mut(bucket).and_then(|b| b.remove(key)).is_some()
    }

    /// Keys after `after` with `prefix`, at most `max`; the bool says whether more remain.
    pub fn list(&self, bucket: &str, prefix: &str, after: &str, max: usize) -> (Vec<(String, Object)>, bool) {
        let buckets = self.buckets.lock().unwrap();
        let Some(objects) = buckets.get(bucket) else { return (Vec::new(), false) };
        let start = if after.is_empty() { prefix } else { after };
        let mut out = Vec::new();
        for (k, o) in objects.range(start.to_string()..) {
            if !k.starts_with(prefix) {
                if k.as_str() > prefix {
                    break;
                }
                continue;
            }
            if k.as_str() == after {
                continue;
            }
            if out.len() == max {
                return (out, true);
            }
            out.push((k.clone(), o.clone()));
        }
        (out, false)
    }

    pub fn begin(&self, key: &str) -> String {
        let id = format!("u{:x}", self.counter.fetch_add(1, Ordering::Relaxed) + 1);
        let upload = Upload { key: key.into(), parts: HashMap::new() };
        self.uploads.lock().unwrap().insert(id.clone(), upload);
        id
    }

    pub fn part(&self, id: &str, number: u32, data: Bytes) -> Result<String, Failure> {
        let data = self.keep(data)?;
        let tag = self.tag();
        let mut uploads = self.uploads.lock().unwrap();
        let upload = uploads.get_mut(id).ok_or(Failure::NoSuchUpload)?;
        upload.parts.insert(number, (tag.clone(), data));
        Ok(tag)
    }

    pub fn abort(&self, id: &str) -> bool {
        self.uploads.lock().unwrap().remove(id).is_some()
    }

    pub fn pending_uploads(&self) -> usize {
        self.uploads.lock().unwrap().len()
    }

    /// Concatenates the listed parts in order. Each listed ETag must match its part.
    pub fn complete(
        &self,
        bucket: &str,
        key: &str,
        id: &str,
        parts: &[(u32, String)],
        guard: &Guard,
    ) -> Result<Object, Failure> {
        let upload = self.uploads.lock().unwrap().remove(id).ok_or(Failure::NoSuchUpload)?;
        if upload.key != key || parts.is_empty() {
            return Err(Failure::InvalidPart);
        }
        let mut size = 0;
        for (number, tag) in parts {
            match upload.parts.get(number) {
                Some((t, d)) if t == tag => size += d.len(),
                _ => return Err(Failure::InvalidPart),
            }
        }
        let pieces = parts.iter().map(|(number, _)| upload.parts[number].1.as_ref());
        let data = if size >= KEEP {
            self.keep_pieces(pieces, size)?
        } else {
            let mut data = Vec::with_capacity(size);
            pieces.for_each(|piece| data.extend_from_slice(piece));
            Bytes::from(data)
        };
        drop(upload);
        self.put(bucket, key, data, guard)
    }
}
