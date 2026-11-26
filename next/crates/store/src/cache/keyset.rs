//! A set of keys built by appending, read back sorted and deduplicated, in bounded memory:
//! past `cap` keys the buffer is sorted and written to a run file, and reading merges the
//! runs. GC uses it for the blobs kept versions reference and for the blobs it may erase,
//! then walks both in order.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};

use fg_core::{Key, Result};

/// Keys held in memory before a run spills: 2M keys, 64 MB.
pub const KEYSET_CAP: usize = 2 << 20;

pub struct KeySet {
    buf: Vec<Key>,
    cap: usize,
    runs: Vec<File>,
}

impl KeySet {
    pub fn new(cap: usize) -> KeySet {
        KeySet {
            buf: Vec::new(),
            cap: cap.max(1),
            runs: Vec::new(),
        }
    }

    pub fn push(&mut self, k: Key) -> Result<()> {
        self.buf.push(k);
        if self.buf.len() >= self.cap {
            self.spill()?;
        }
        Ok(())
    }

    pub fn extend(&mut self, keys: impl IntoIterator<Item = Key>) -> Result<()> {
        for k in keys {
            self.push(k)?;
        }
        Ok(())
    }

    /// Run files written so far.
    pub fn runs(&self) -> usize {
        self.runs.len()
    }

    fn spill(&mut self) -> Result<()> {
        self.buf.sort_unstable();
        self.buf.dedup();
        let mut f = tempfile::tempfile()?;
        {
            let mut w = BufWriter::new(&mut f);
            for k in &self.buf {
                w.write_all(&k.0)?;
            }
            w.flush()?;
        }
        f.seek(SeekFrom::Start(0))?;
        self.runs.push(f);
        self.buf.clear();
        Ok(())
    }

    /// Every key once, in order.
    pub fn into_sorted(mut self) -> Result<SortedKeys> {
        if self.runs.is_empty() {
            self.buf.sort_unstable();
            self.buf.dedup();
            return Ok(SortedKeys::Memory(self.buf.into_iter()));
        }
        if !self.buf.is_empty() {
            self.spill()?;
        }
        let mut readers: Vec<BufReader<File>> = self.runs.into_iter().map(BufReader::new).collect();
        let mut heap = BinaryHeap::new();
        for (i, r) in readers.iter_mut().enumerate() {
            if let Some(k) = read_key(r)? {
                heap.push(Reverse((k, i)));
            }
        }
        Ok(SortedKeys::Runs {
            readers,
            heap,
            last: None,
        })
    }
}

fn read_key(r: &mut BufReader<File>) -> Result<Option<Key>> {
    let mut b = [0u8; 32];
    match r.read_exact(&mut b) {
        Ok(()) => Ok(Some(Key(b))),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub enum SortedKeys {
    Memory(std::vec::IntoIter<Key>),
    Runs {
        readers: Vec<BufReader<File>>,
        heap: BinaryHeap<Reverse<(Key, usize)>>,
        last: Option<Key>,
    },
}

impl SortedKeys {
    pub fn next_key(&mut self) -> Result<Option<Key>> {
        match self {
            SortedKeys::Memory(it) => Ok(it.next()),
            SortedKeys::Runs {
                readers,
                heap,
                last,
            } => loop {
                let Some(Reverse((k, i))) = heap.pop() else {
                    return Ok(None);
                };
                if let Some(n) = read_key(&mut readers[i])? {
                    heap.push(Reverse((n, i)));
                }
                if *last != Some(k) {
                    *last = Some(k);
                    return Ok(Some(k));
                }
            },
        }
    }
}

/// Keys of `candidates` that `kept` does not hold, in order: one merge of two sorted walks.
pub fn missing_from(candidates: KeySet, kept: KeySet) -> Result<Vec<Key>> {
    let (mut c, mut k) = (candidates.into_sorted()?, kept.into_sorted()?);
    let mut out = Vec::new();
    let mut next_kept = k.next_key()?;
    while let Some(x) = c.next_key()? {
        while next_kept.is_some_and(|y| y < x) {
            next_kept = k.next_key()?;
        }
        if next_kept != Some(x) {
            out.push(x);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> Key {
        let mut b = [0u8; 32];
        b[..4].copy_from_slice(&i.to_be_bytes());
        b[31] = (i % 7) as u8;
        Key(b)
    }

    #[test]
    fn runs_merge_sorted_and_deduplicated() {
        let mut s = KeySet::new(100);
        for i in (0..1000u32).rev().chain(0..500) {
            s.push(key(i)).unwrap();
        }
        assert!(s.runs() >= 10, "spilled");
        let mut sorted = s.into_sorted().unwrap();
        let mut got = Vec::new();
        while let Some(k) = sorted.next_key().unwrap() {
            got.push(k);
        }
        assert_eq!(got, (0..1000).map(key).collect::<Vec<_>>());
    }

    #[test]
    fn missing_keys_are_found_by_merging() {
        let (mut c, mut k) = (KeySet::new(16), KeySet::new(16));
        c.extend((0..100).map(key)).unwrap();
        k.extend((0..100).filter(|i| i % 3 != 0).map(key)).unwrap();
        let gone = missing_from(c, k).unwrap();
        assert_eq!(
            gone,
            (0..100).filter(|i| i % 3 == 0).map(key).collect::<Vec<_>>()
        );
    }
}
