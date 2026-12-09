//! Ids, keys and positions.
//!
//! - Ids. Text forms: `job-<n>`, `g<n>`, fragments `f<n>`, cell runs `c<n>`, blob packs
//!   `p<n>`, with `n` in decimal without leading zeros; ids order by number.
//! - Keys of ops, cells, `_id` hashes and row stamps: the first 16 bytes of BLAKE3 over the domain
//!   tag and then each part, each framed as a u32 LE length and its bytes. Text form: 32 lowercase
//!   hex digits.
//! - Row columns of user tables (`row_column`) and the `Msg::Ids` body (`ids_schema`).
//! - `_pos` values and ranges. `_pos` is stored as Arrow `list<int64>`; in memory, batches of
//!   positions sort by their `arrow-row` form, which is never persisted. −∞ is `i64::MIN`.

use crate::{Error, Result};
use arrow_array::{Array, Int64Array, ListArray, cast::AsArray, types::Int64Type};
use arrow_buffer::OffsetBuffer;
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr, sync::Arc};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize)]
pub struct TableId(pub u64);

/// A file id from a generation's id block; one id space for fragments, cell runs and packs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize)]
pub struct FileId(pub u64);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct JobId(pub u64);

/// A lease generation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize)]
pub struct GenId(pub u64);

/// The object name of a file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FileName {
    Fragment(FileId),
    Cells(FileId),
    Pack(FileId),
}

/// A row address: Lance's `fragment << 32 | offset`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct RowAddr(u64);

impl RowAddr {
    /// Panics when `file` does not fit Lance's 32-bit fragment id.
    pub fn new(file: FileId, offset: u32) -> RowAddr {
        let file = u32::try_from(file.0).expect("fragment id over u32");
        RowAddr(u64::from(file) << 32 | u64::from(offset))
    }
    pub fn file(self) -> FileId {
        FileId(self.0 >> 32)
    }
    pub fn offset(self) -> u32 {
        self.0 as u32
    }
}

impl From<RowAddr> for u64 {
    fn from(a: RowAddr) -> u64 {
        a.0
    }
}

/// A decimal without sign or leading zeros, so each id has one text form.
fn number(s: &str) -> Option<u64> {
    let n: u64 = s.parse().ok()?;
    (n.to_string() == s).then_some(n)
}

fn bad(s: &str) -> Error {
    Error::Invalid(format!("not an id: {s:?}"))
}

/// Serde through the text form.
macro_rules! text_serde {
    ($t:ident) => {
        impl From<$t> for String {
            fn from(id: $t) -> String {
                id.to_string()
            }
        }
        impl TryFrom<String> for $t {
            type Error = Error;
            fn try_from(s: String) -> Result<$t> {
                s.parse()
            }
        }
    };
}

macro_rules! text_id {
    ($t:ident, $prefix:literal) => {
        impl fmt::Display for $t {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, concat!($prefix, "{}"), self.0)
            }
        }
        impl FromStr for $t {
            type Err = Error;
            fn from_str(s: &str) -> Result<$t> {
                s.strip_prefix($prefix).and_then(number).map($t).ok_or_else(|| bad(s))
            }
        }
        text_serde!($t);
    };
}
text_id!(JobId, "job-");
text_id!(GenId, "g");

impl fmt::Display for FileName {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let (kind, id) = match self {
            FileName::Fragment(id) => ('f', id),
            FileName::Cells(id) => ('c', id),
            FileName::Pack(id) => ('p', id),
        };
        write!(f, "{kind}{}", id.0)
    }
}

impl FromStr for FileName {
    type Err = Error;
    fn from_str(s: &str) -> Result<FileName> {
        let (kind, n) = s.split_at_checked(1).ok_or_else(|| bad(s))?;
        let id = FileId(number(n).ok_or_else(|| bad(s))?);
        match kind {
            "f" => Ok(FileName::Fragment(id)),
            "c" => Ok(FileName::Cells(id)),
            "p" => Ok(FileName::Pack(id)),
            _ => Err(bad(s)),
        }
    }
}

pub const WIDTH: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct Key(pub [u8; WIDTH]);

impl PartialOrd for Key {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Key {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        u128::from_be_bytes(self.0).cmp(&u128::from_be_bytes(other.0))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Domain {
    Op,
    Cell,
    /// `_id` of user-keyed tables.
    Id,
    /// Row stamps `__fg_h`.
    Stamp,
    /// Chain link keys and state digests.
    Link,
    /// Input digests of chain links.
    Input,
    /// `index=` value keys.
    Index,
    /// Recipe keys: an op key under its call-site constants.
    Recipe,
    /// Value-edge content-addressed group hash.
    Group,
    /// Value-edge supergroup hash (256 groups).
    Supergroup,
    /// Value-edge transformation edge hash.
    Edge,
    /// Value-edge composed WHERE mask hash.
    Mask,
}

impl Domain {
    /// The tags in variant order.
    pub fn tag(self) -> &'static [u8] {
        let tags: [&[u8]; 12] = [
            b"fg-op",
            b"fg-cell",
            b"fg-id",
            b"fg-stamp",
            b"fg-link",
            b"fg-input",
            b"fg-index",
            b"fg-recipe",
            b"fg-group",
            b"fg-supergroup",
            b"fg-edge",
            b"fg-mask",
        ];
        tags[self as usize]
    }
}

impl Key {
    /// The hash of the domain's tag and then each part, each as a u32 LE length and its bytes.
    #[inline]
    pub fn derive(domain: Domain, parts: &[&[u8]]) -> Key {
        let tag = domain.tag();
        let mut len = 4 + tag.len();
        for p in parts {
            len += 4 + p.len();
        }
        let mut stack = std::mem::MaybeUninit::<[u8; 256]>::uninit();
        let mut heap = Vec::new();
        let buf: &mut [u8] = if len <= 256 {
            // SAFETY: every byte in `0..len` is initialized below before `blake3::hash` reads it.
            unsafe { std::slice::from_raw_parts_mut(stack.as_mut_ptr().cast::<u8>(), len) }
        } else {
            heap.resize(len, 0);
            &mut heap[..]
        };
        let mut n = 4 + tag.len();
        buf[..4].copy_from_slice(&(tag.len() as u32).to_le_bytes());
        buf[4..n].copy_from_slice(tag);
        for part in parts {
            let l = u32::try_from(part.len()).expect("part under 4 GiB");
            buf[n..n + 4].copy_from_slice(&l.to_le_bytes());
            buf[n + 4..n + 4 + part.len()].copy_from_slice(part);
            n += 4 + part.len();
        }
        Key(blake3::hash(buf).as_bytes()[..WIDTH].try_into().unwrap())
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

/// 32 lowercase hex digits only, so each key has one text form.
impl FromStr for Key {
    type Err = Error;
    fn from_str(s: &str) -> Result<Key> {
        let hex = s.len() == 2 * WIDTH && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        let byte = |i: usize| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).expect("hex digits");
        hex.then(|| Key(std::array::from_fn(byte))).ok_or_else(|| Error::Invalid(format!("not a key: {s:?}")))
    }
}
text_serde!(Key);

pub const NEG_INF: i64 = i64::MIN;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Pos(pub Vec<i64>);

impl Pos {
    pub fn child(&self, i: i64) -> Pos {
        Pos([&self.0[..], &[i]].concat())
    }

    /// The first position after every position below `self`; `None` past the last.
    pub fn successor(&self) -> Option<Pos> {
        let mut p = self.0.clone();
        while p.pop_if(|x| *x == i64::MAX).is_some() {}
        *p.last_mut()? += 1;
        Some(Pos(p))
    }
}

/// The positions `lo <= q < hi`; no `hi` means no upper bound.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct PosRange {
    pub lo: Pos,
    pub hi: Option<Pos>,
}

impl PosRange {
    /// `P++*`: every position below `p`, not `p` itself.
    pub fn children(p: Pos) -> PosRange {
        PosRange::tail(p, NEG_INF)
    }
    /// `P++[n..)`.
    pub fn tail(p: Pos, n: i64) -> PosRange {
        PosRange { lo: p.child(n), hi: p.successor() }
    }
    /// `[block, >k]`: `prefix ++ [i]` for every `i > k`, and the positions below them.
    pub fn after(prefix: Pos, k: i64) -> PosRange {
        PosRange::tail(prefix, k.checked_add(1).expect("k below i64::MAX"))
    }
    pub fn contains(&self, q: &Pos) -> bool {
        self.lo <= *q && self.hi.as_ref().is_none_or(|hi| q < hi)
    }
    /// The positions below `at` and the rest.
    pub fn split(self, at: &Pos) -> (PosRange, PosRange) {
        let below_hi = match &self.hi {
            Some(hi) if hi < at => hi.clone(),
            _ => at.clone(),
        };
        let below = PosRange { lo: self.lo.clone(), hi: Some(below_hi) };
        let above = PosRange { lo: self.lo.max(at.clone()), hi: self.hi };
        (below, above)
    }
}

/// The Arrow type of `_pos`.
pub fn pos_type() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true)))
}

impl Pos {
    pub fn to_arrow(positions: &[Pos]) -> ListArray {
        let offsets = OffsetBuffer::from_lengths(positions.iter().map(|p| p.0.len()));
        let values = Int64Array::from_iter_values(positions.iter().flat_map(|p| p.0.clone()));
        let item = Arc::new(Field::new_list_field(DataType::Int64, true));
        ListArray::new(item, offsets, Arc::new(values), None)
    }

    pub fn from_arrow(list: &ListArray) -> Result<Vec<Pos>> {
        if list.null_count() > 0 || list.values().null_count() > 0 {
            return Err(Error::Corrupt("_pos with nulls".into()));
        }
        let values = list.values().as_primitive::<Int64Type>().values();
        let offsets = list.value_offsets().windows(2);
        Ok(offsets.map(|w| Pos(values[w[0] as usize..w[1] as usize].to_vec())).collect())
    }

    /// Sort keys of a `_pos` column whose byte order is `Pos` order; memory only.
    pub fn rows(list: &ListArray) -> Result<Rows> {
        let converter = RowConverter::new(vec![SortField::new(pos_type())])?;
        Ok(converter.convert_columns(&[Arc::new(list.clone())])?)
    }
}

/// Row columns of user tables, typed once; `_rowaddr` (u64) and `__fg_weight` (i8) are never stored.
pub fn row_column(name: &str) -> Option<DataType> {
    let utf8 = DataType::Utf8;
    Some(match name {
        "_id" | "_job" | "_parent" | "_call" | "_source" | "__fg_type" => utf8,
        "_pos" => pos_type(),
        "__fg_h" => DataType::FixedSizeBinary(WIDTH as i32),
        "_cursor" => {
            let fields = [("table", utf8), ("version", DataType::UInt64), ("pass", DataType::UInt32)];
            let fields = fields.into_iter().chain([("offset", DataType::UInt64)]);
            DataType::Struct(fields.map(|(n, t)| Field::new(n, t, false)).collect())
        }
        "_rowaddr" => DataType::UInt64,
        "__fg_weight" => DataType::Int8,
        _ => return None,
    })
}

/// The body of `Msg::Ids`: a part's `_id` hashes, sorted by `id`.
pub fn ids_schema() -> Schema {
    let pos = Field::new("pos", pos_type(), false);
    let id = Field::new("id", DataType::FixedSizeBinary(WIDTH as i32), false);
    let row = Field::new("row", DataType::UInt32, false);
    Schema::new(vec![id, pos, Field::new("file", DataType::UInt64, false), row])
}

#[cfg(test)]
#[path = "tests/ids.rs"]
mod tests;
