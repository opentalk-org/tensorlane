//! Objects this process wrote, kept briefly in memory. A stage on the same
//! node usually reads its parent's output right after the parent seals it:
//! between top-level stages and between loop iterations alike. Serving that
//! read from memory hands the value over without a download, as a hosted
//! worker's column cache does. A hit still passes the extent checksum check
//! of the reader, and the bound keeps the cache disposable.
use bytes::Bytes;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tl_core::Map;

/// Total bytes kept, and the largest object kept.
const RETAINED: usize = 64 << 20;
const OBJECT: usize = 8 << 20;

/// Object key and generation tag.
type Generation = (String, String);

#[derive(Clone, Default)]
pub struct Recent(Arc<Mutex<Objects>>);

#[derive(Default)]
struct Objects {
    data: Map<Generation, Bytes>,
    /// Insertion order: the oldest write is dropped first.
    order: VecDeque<Generation>,
    bytes: usize,
}

impl Recent {
    pub fn insert(&self, key: &str, etag: &str, object: Bytes) {
        if object.len() > OBJECT || etag.is_empty() {
            return;
        }
        let Ok(mut objects) = self.0.lock() else { return };
        let generation = (key.to_owned(), etag.to_owned());
        objects.bytes += object.len();
        if let Some(prior) = objects.data.insert(generation.clone(), object) {
            objects.bytes -= prior.len();
        } else {
            objects.order.push_back(generation);
        }
        while objects.bytes > RETAINED {
            let Some(oldest) = objects.order.pop_front() else { break };
            if let Some(dropped) = objects.data.remove(&oldest) {
                objects.bytes -= dropped.len();
            }
        }
    }

    /// Forget every kept object, so a test measures storage reads.
    pub fn clear(&self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Objects::default();
    }

    /// The bytes `start..end` of one written generation, when still kept.
    pub fn range(&self, key: &str, etag: &str, start: u64, end: u64) -> Option<Bytes> {
        let objects = self.0.lock().ok()?;
        let object = objects.data.get(&(key.to_owned(), etag.to_owned()))?;
        let (start, end) = (usize::try_from(start).ok()?, usize::try_from(end).ok()?);
        (start <= end && end <= object.len()).then(|| object.slice(start..end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_recent_generations_within_the_bound() {
        let recent = Recent::default();
        recent.insert("a", "1", Bytes::from(vec![7u8; 16]));
        assert_eq!(recent.range("a", "1", 2, 6).as_deref(), Some(&[7u8; 4][..]));
        // Another generation of the same key is a different object.
        assert!(recent.range("a", "2", 0, 4).is_none());
        assert!(recent.range("a", "1", 8, 17).is_none());
        // An untagged write cannot be matched to a later read.
        recent.insert("b", "", Bytes::from_static(b"x"));
        assert!(recent.range("b", "", 0, 1).is_none());
        // The oldest writes leave first once the bound is exceeded.
        for i in 0..9 {
            recent.insert(&format!("big{i}"), "1", Bytes::from(vec![0u8; OBJECT]));
        }
        assert!(recent.range("a", "1", 0, 1).is_none());
        assert!(recent.range("big0", "1", 0, 1).is_none());
        assert!(recent.range("big8", "1", 0, 1).is_some());
        assert!(recent.0.lock().unwrap().bytes <= RETAINED);
    }
}
