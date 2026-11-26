use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A BLAKE3-256 key: op keys, cell keys, call keys, blob hashes.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key(pub [u8; 32]);

impl Key {
    pub fn of(bytes: &[u8]) -> Key {
        Key(*blake3::hash(bytes).as_bytes())
    }

    /// The `key_base` of a call of op `op_key`, with `rest` its arguments and call site, as
    /// the client builds it (`python/fieldgraph/graph/ops.py`).
    pub fn call_base(op_key: &Key, rest: &str) -> Key {
        Key::of(format!("call|{}|{rest}", op_key.to_hex()).as_bytes())
    }

    pub fn to_hex(&self) -> String {
        blake3::Hash::from_bytes(self.0).to_hex().to_string()
    }

    /// Whether `s` is this key's hex form, without allocating.
    pub fn hex_eq(&self, s: &str) -> bool {
        blake3::Hash::from_bytes(self.0).to_hex().as_str() == s
    }

    pub fn from_hex(s: &str) -> Option<Key> {
        blake3::Hash::from_hex(s).ok().map(|h| Key(*h.as_bytes()))
    }
}

/// A key as the internal columns (`__fg_*`) of tables and op caches store it: its first 16
/// bytes. Two of 10^9 cells of one op share one with probability n²/2^129, below 10^-20.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct StoredKey(pub [u8; 16]);

impl From<Key> for StoredKey {
    fn from(k: Key) -> StoredKey {
        let mut b = [0u8; 16];
        b.copy_from_slice(&k.0[..16]);
        StoredKey(b)
    }
}

impl StoredKey {
    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Key({})", &self.to_hex()[..12])
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for Key {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Key, D::Error> {
        let s = String::deserialize(d)?;
        Key::from_hex(&s).ok_or_else(|| serde::de::Error::custom(format!("bad key {s:?}")))
    }
}

/// Incremental hasher with length-prefixed fields, so concatenations cannot collide.
pub struct Hasher(blake3::Hasher);

impl Default for Hasher {
    fn default() -> Self {
        Hasher(blake3::Hasher::new())
    }
}

impl Hasher {
    pub fn new(domain: &str) -> Hasher {
        let mut h = Hasher::default();
        h.field(domain.as_bytes());
        h
    }

    pub fn field(&mut self, bytes: &[u8]) -> &mut Self {
        self.0.update(&(bytes.len() as u64).to_le_bytes());
        self.0.update(bytes);
        self
    }

    pub fn raw(&mut self, bytes: &[u8]) -> &mut Self {
        self.0.update(bytes);
        self
    }

    pub fn finish(&self) -> Key {
        Key(*self.0.finalize().as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trip() {
        let k = Key::of(b"x");
        assert_eq!(Key::from_hex(&k.to_hex()), Some(k));
    }

    #[test]
    fn fields_are_length_prefixed() {
        let a = Hasher::new("t").field(b"ab").field(b"c").finish();
        let b = Hasher::new("t").field(b"a").field(b"bc").finish();
        assert_ne!(a, b);
    }

    #[test]
    fn stored_key_is_the_first_16_bytes() {
        let k = Key::of(b"x");
        assert_eq!(StoredKey::from(k).0[..], k.0[..16]);
        assert_eq!(StoredKey::from(k).to_hex(), k.to_hex()[..32]);
    }
}
