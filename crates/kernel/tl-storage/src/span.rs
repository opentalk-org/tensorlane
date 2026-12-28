//! One verified byte range of an immutable object, the unit of every read and cache entry.
use tl_core::{Result, invalid, raw_hash, runtime};
use tl_objects::check_key;
use tl_types::{Extent, OriginId, RawHash};

/// What the bytes must hash to: a full BLAKE3, or its low 64 bits from a `PagePtr`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Expected {
    Full(RawHash),
    Low(u64),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Span {
    pub origin: OriginId,
    pub key: String,
    pub offset: u64,
    pub len: usize,
    pub expected: Expected,
}

impl Span {
    pub fn new(extent: &Extent) -> Result<Self> {
        if extent.offset.checked_add(extent.len).is_none() {
            return Err(invalid(format!("{}: extent overflows", extent.key)));
        }
        Ok(Self {
            origin: extent.origin,
            key: extent.key.clone(),
            offset: extent.offset,
            len: usize::try_from(extent.len).map_err(runtime)?,
            expected: Expected::Full(extent.hash),
        })
    }

    /// The same range in the form that peers understand, which needs the full hash.
    pub fn extent(&self) -> Option<Extent> {
        let Expected::Full(hash) = self.expected else { return None };
        let Self { origin, ref key, offset, len, .. } = *self;
        Some(Extent { origin, key: key.clone(), offset, len: len as u64, hash })
    }

    pub fn end(&self) -> u64 {
        self.offset + self.len as u64
    }

    /// Low 64 bits of the expected hash.
    pub fn tag(&self) -> u64 {
        match self.expected {
            Expected::Full(hash) => low64(&hash),
            Expected::Low(low) => low,
        }
    }

    /// The hash of `data`, or `None` if these are not the expected bytes.
    pub fn verify(&self, data: &[u8]) -> Option<RawHash> {
        let hash = raw_hash(data);
        let same = match self.expected {
            Expected::Full(expected) => hash == expected,
            Expected::Low(low) => low64(&hash) == low,
        };
        (same && data.len() == self.len).then_some(hash)
    }
}

pub(crate) fn low64(hash: &RawHash) -> u64 {
    u64::from_le_bytes([hash[0], hash[1], hash[2], hash[3], hash[4], hash[5], hash[6], hash[7]])
}

/// Accept one path component, so that no scope or store lies inside another one's prefix.
pub(crate) fn check_name(what: &str, name: &str) -> Result<()> {
    if name.contains('/') || check_key(name).is_err() {
        return Err(invalid(format!("invalid {what} {name:?}")));
    }
    Ok(())
}
