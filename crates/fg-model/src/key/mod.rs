//! The 16-byte key of ops, cells, `_id` hashes and row stamps: the first 16 bytes of BLAKE3 over
//! the domain tag and then each part, each framed as a u32 LE length and its bytes. Text form:
//! 32 lowercase hex digits.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

pub const WIDTH: usize = 16;

#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize,
)]
#[serde(into = "String", try_from = "String")]
pub struct Key(pub [u8; WIDTH]);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Domain {
    Op,
    Cell,
    /// `_id` of user-keyed tables.
    Id,
    /// Row stamps `__fg_h`.
    Stamp,
}

impl Domain {
    pub fn tag(self) -> &'static [u8] {
        match self {
            Domain::Op => b"fg-op",
            Domain::Cell => b"fg-cell",
            Domain::Id => b"fg-id",
            Domain::Stamp => b"fg-stamp",
        }
    }
}

fn framing(domain: Domain, parts: &[&[u8]]) -> Vec<u8> {
    let mut out = vec![];
    for part in [domain.tag()].iter().chain(parts) {
        out.extend(
            u32::try_from(part.len())
                .expect("part under 4 GiB")
                .to_le_bytes(),
        );
        out.extend(*part);
    }
    out
}

impl Key {
    pub fn derive(domain: Domain, parts: &[&[u8]]) -> Key {
        Key(blake3::hash(&framing(domain, parts)).as_bytes()[..WIDTH]
            .try_into()
            .unwrap())
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl FromStr for Key {
    type Err = Error;
    fn from_str(s: &str) -> Result<Key> {
        let hex = |b: u8| match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            _ => None,
        };
        let bad = || Error::Invalid(format!("not a key: {s:?}"));
        let digits: [u8; 2 * WIDTH] = s.as_bytes().try_into().map_err(|_| bad())?;
        let mut key = [0; WIDTH];
        for (k, d) in key.iter_mut().zip(digits.chunks(2)) {
            *k = hex(d[0]).ok_or_else(bad)? << 4 | hex(d[1]).ok_or_else(bad)?;
        }
        Ok(Key(key))
    }
}

impl From<Key> for String {
    fn from(k: Key) -> String {
        k.to_string()
    }
}

impl TryFrom<String> for Key {
    type Error = Error;
    fn try_from(s: String) -> Result<Key> {
        s.parse()
    }
}

#[cfg(test)]
mod tests;
