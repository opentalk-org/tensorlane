//! The two file formats nodes write besides Lance fragments.
//!
//! **Cell runs**: the computed cells of one column on one fragment, tagged `(column, op_key)`. A
//! run is one Arrow batch `[__fg_key: fixed_size_binary(16), <column>, __fg_failed: bool]`, one
//! row per entry; the schema metadata `fg.cellrun` holds `{fragment, op_key, recipe, column, ranges}`
//! as JSON, `ranges` being the row offsets as `[start, end)` pairs. A failed entry's value is null.
//!
//! **Key-map runs**: sorted unique 16-byte keys with fixed-width payloads. Hand-written because a
//! prober must reach any key with two small range reads and no index load, which no Arrow or Lance
//! layout gives. Layout: pages of `PAGE / (16 + width)` entries (key, then payload,
//! little-endian), each page padded to `PAGE` bytes except the last; then the Bloom filter in
//! 32-byte blocks; then the footer: the first key of each page, and the trailer: count u64, pages
//! u32, Bloom blocks u32, payload width u32, magic `FGKM`. A prober holding the footer reads one
//! Bloom block and one page.

use crate::ids::{FileId, Key, WIDTH};
use crate::{Error, Result};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, ops::Range, sync::Arc};

pub const KEY_COLUMN: &str = "__fg_key";
pub const FAILED_COLUMN: &str = "__fg_failed";
pub const CELLRUN_META: &str = "fg.cellrun";

#[derive(Clone, Debug)]
pub struct CellRun {
    pub fragment: FileId,
    pub column: String,
    pub op_key: Key,
    pub recipe: Key,
    /// Row offsets in the fragment, strictly increasing.
    pub offsets: Vec<u32>,
    /// The cell key of each entry.
    pub keys: Vec<Key>,
    /// The offsets, a subset of `offsets`, whose call failed.
    pub failed: Vec<u32>,
    pub values: ArrayRef,
    /// The value field's metadata: the codec tag a client decodes the values by.
    pub value_meta: HashMap<String, String>,
}

impl PartialEq for CellRun {
    fn eq(&self, o: &CellRun) -> bool {
        let tag = |r: &CellRun| (r.fragment, r.column.clone(), r.op_key, r.recipe);
        let entries = |r: &CellRun| (r.offsets.clone(), r.keys.clone(), r.failed.clone());
        let values = |r: &CellRun| (r.values.to_data(), r.value_meta.clone());
        tag(self) == tag(o) && entries(self) == entries(o) && values(self) == values(o)
    }
}

/// The schema metadata of a cell run.
#[derive(Serialize, Deserialize)]
struct Meta {
    fragment: FileId,
    op_key: Key,
    recipe: Key,
    column: String,
    ranges: Vec<(u32, u32)>,
}

impl CellRun {
    /// `offsets` as maximal ranges.
    pub fn ranges(&self) -> Vec<Range<u32>> {
        let mut out: Vec<Range<u32>> = vec![];
        for &o in &self.offsets {
            match out.last_mut() {
                Some(r) if r.end == o => r.end += 1,
                _ => out.push(o..o + 1),
            }
        }
        out
    }

    pub fn to_batch(&self) -> Result<RecordBatch> {
        let (n, column) = (self.offsets.len(), &self.column);
        let increasing = |v: &[u32]| v.is_sorted_by(|a, b| a < b);
        let subset = self.failed.iter().all(|o| self.offsets.binary_search(o).is_ok());
        if !(increasing(&self.offsets) && increasing(&self.failed) && subset) {
            return Err(Error::Invalid(format!("cell run {column}: offsets out of order")));
        }
        if self.keys.len() != n || self.values.len() != n {
            let (keys, values) = (self.keys.len(), self.values.len());
            let counts = format!("{n} offsets, {keys} keys, {values} values");
            return Err(Error::Invalid(format!("cell run {column}: {counts}")));
        }
        let ranges = self.ranges().into_iter().map(|r| (r.start, r.end)).collect();
        let (fragment, op_key, recipe) = (self.fragment, self.op_key, self.recipe);
        let meta = Meta { fragment, op_key, recipe, column: column.clone(), ranges };
        let meta = serde_json::to_string(&meta).expect("cell run metadata serializes");
        let schema = Schema::new(vec![
            Field::new(KEY_COLUMN, DataType::FixedSizeBinary(WIDTH as i32), false),
            Field::new(column, self.values.data_type().clone(), true).with_metadata(self.value_meta.clone()),
            Field::new(FAILED_COLUMN, DataType::Boolean, false),
        ])
        .with_metadata(HashMap::from([(CELLRUN_META.into(), meta)]));
        let keys = FixedSizeBinaryArray::try_from_iter(self.keys.iter().map(|k| k.0))?;
        let failed = self.offsets.iter().map(|o| self.failed.binary_search(o).is_ok());
        let failed = BooleanArray::from(failed.collect::<Vec<_>>());
        let columns = vec![Arc::new(keys) as ArrayRef, self.values.clone(), Arc::new(failed)];
        Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
    }

    pub fn from_batch(batch: &RecordBatch) -> Result<CellRun> {
        let schema = batch.schema();
        let corrupt = |why: &str| Error::Corrupt(format!("cell run: {why}"));
        let meta = schema.metadata().get(CELLRUN_META).ok_or_else(|| corrupt("no metadata"))?;
        let meta: Meta = serde_json::from_str(meta).map_err(|e| corrupt(&e.to_string()))?;
        let offsets: Vec<u32> = meta.ranges.iter().flat_map(|&(lo, hi)| lo..hi).collect();
        let names = schema.fields().iter().map(|f| f.name().as_str());
        let names_ok = names.eq([KEY_COLUMN, meta.column.as_str(), FAILED_COLUMN]);
        let (keys, failed) = match (names_ok, batch.num_rows() == offsets.len()) {
            (true, true) => (batch.column(0), batch.column(2)),
            _ => return Err(corrupt("batch does not match its metadata")),
        };
        let keys = keys.as_fixed_size_binary_opt().filter(|k| k.value_length() == WIDTH as i32);
        let (Some(keys), Some(failed)) = (keys, failed.as_boolean_opt()) else {
            return Err(corrupt("column types"));
        };
        let keys = keys.iter().map(|k| k.map(|k| Key(k.try_into().unwrap())));
        let keys = keys.collect::<Option<_>>().ok_or_else(|| corrupt("null key"))?;
        let failed = offsets.iter().zip(failed).filter(|(_, f)| *f == Some(true));
        let failed = failed.map(|(&o, _)| o).collect();
        let (fragment, column, op_key, recipe) = (meta.fragment, meta.column, meta.op_key, meta.recipe);
        let (values, value_meta) = (batch.column(1).clone(), schema.field(1).metadata().clone());
        Ok(CellRun { fragment, column, op_key, recipe, offsets, keys, failed, values, value_meta })
    }
}

/// Row columns of user tables, typed once; `_rowaddr` (u64) and `__fg_weight` (i8) are never stored.
pub fn row_column(name: &str) -> Option<DataType> {
    let utf8 = DataType::Utf8;
    Some(match name {
        "_id" | "_job" | "_parent" | "_call" | "_source" | "__fg_type" => utf8,
        "_pos" => crate::ids::pos_type(),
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
    let pos = Field::new("pos", crate::ids::pos_type(), false);
    let id = Field::new("id", DataType::FixedSizeBinary(WIDTH as i32), false);
    let (file, row) =
        (Field::new("file", DataType::UInt64, false), Field::new("row", DataType::UInt32, false));
    Schema::new(vec![id, pos, file, row])
}

/// A blob column's `at` (O-D3): pack id u32 LE ‖ offset u48 LE ‖ length u48 LE.
pub fn blob_at(span: Span) -> [u8; 16] {
    let (pack, off, len) =
        ((span.pack.0 as u32).to_le_bytes(), span.off.to_le_bytes(), span.len.to_le_bytes());
    [&pack[..], &off[..6], &len[..6]].concat().try_into().unwrap()
}

pub fn blob_span(at: &[u8; 16]) -> Span {
    let n = |r: Range<usize>| at[r].iter().rev().fold(0u64, |n, &b| n << 8 | u64::from(b));
    Span { pack: FileId(n(0..4)), off: n(4..10), len: n(10..16) }
}

pub const PAGE: usize = 16 * 1024;
pub const TRAILER: usize = 24;
const BLOCK: usize = 32;
const MAGIC: &[u8; 4] = b"FGKM";

pub trait Payload: Copy {
    const WIDTH: usize;
    fn put(self, out: &mut Vec<u8>);
    fn get(b: &[u8]) -> Self;
}

/// `_id` of user-keyed tables, `index=` entries and join spill runs: a row of a file.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Row {
    pub file: FileId,
    pub row: u32,
}

/// Cell cache: `n` rows of `file` from `row`.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct Loc {
    pub file: FileId,
    pub row: u32,
    pub n: u32,
}

/// Blob hash: a byte range of a pack.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Span {
    pub pack: FileId,
    pub off: u64,
    pub len: u64,
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

impl Payload for Row {
    const WIDTH: usize = 12;
    fn put(self, out: &mut Vec<u8>) {
        out.extend([&self.file.0.to_le_bytes()[..], &self.row.to_le_bytes()].concat());
    }
    fn get(b: &[u8]) -> Row {
        Row { file: FileId(u64_at(b, 0)), row: u32_at(b, 8) }
    }
}

impl Payload for Loc {
    const WIDTH: usize = 16;
    fn put(self, out: &mut Vec<u8>) {
        out.extend([&self.file.0.to_le_bytes()[..], &self.row.to_le_bytes(), &self.n.to_le_bytes()].concat());
    }
    fn get(b: &[u8]) -> Loc {
        Loc { file: FileId(u64_at(b, 0)), row: u32_at(b, 8), n: u32_at(b, 12) }
    }
}

impl Payload for Span {
    const WIDTH: usize = 24;
    fn put(self, out: &mut Vec<u8>) {
        out.extend([self.pack.0, self.off, self.len].map(u64::to_le_bytes).concat());
    }
    fn get(b: &[u8]) -> Span {
        Span { pack: FileId(u64_at(b, 0)), off: u64_at(b, 8), len: u64_at(b, 16) }
    }
}

/// splitmix64's finalizer.
fn mix(x: u64) -> u64 {
    let z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The Bloom block of `key` among `blocks`, and the 8 bits (one per byte) it sets there. Keys
/// are remixed because `index=` keys start with an order-preserving prefix.
fn bloom_bits(key: &Key, blocks: u32) -> (usize, [u8; 8]) {
    let h = mix(u64_at(&key.0, 0) ^ mix(u64_at(&key.0, 8)));
    (((h as u128 * blocks as u128) >> 64) as usize, mix(h).to_le_bytes())
}

/// Encodes a sorted run whole.
pub fn encode<P: Payload>(entries: &[(Key, P)]) -> Result<Vec<u8>> {
    let mut e = Encoder::new::<P>(entries.len() as u64);
    let pages = entries.iter().map(|&(key, payload)| e.push(key, payload));
    let mut out = pages.collect::<Result<Vec<_>>>()?.concat();
    out.extend(e.finish());
    Ok(out)
}

/// Encodes a run streaming: `push` returns each full page once the next one starts, padded;
/// `finish` returns the last page and the rest. The Bloom filter is sized for `most` entries.
pub struct Encoder {
    entry: usize,
    last: Option<Key>,
    count: u64,
    page: Vec<u8>,
    fences: Vec<u8>,
    blocks: u32,
    bloom: Vec<u8>,
}

impl Encoder {
    pub fn new<P: Payload>(most: u64) -> Encoder {
        let blocks = (most as usize * 10).div_ceil(BLOCK * 8).max(1) as u32;
        let bloom = vec![0u8; blocks as usize * BLOCK];
        let (entry, page, fences) = (WIDTH + P::WIDTH, vec![], vec![]);
        Encoder { entry, last: None, count: 0, page, fences, blocks, bloom }
    }

    pub fn push<P: Payload>(&mut self, key: Key, payload: P) -> Result<Vec<u8>> {
        if self.last.replace(key).is_some_and(|last| last >= key) {
            return Err(Error::Invalid("key-map run: keys not sorted and unique".into()));
        }
        let mut done = vec![];
        if self.count.is_multiple_of((PAGE / self.entry) as u64) {
            if self.count > 0 {
                done = std::mem::take(&mut self.page);
                done.resize(PAGE, 0);
            }
            self.fences.extend(key.0);
        }
        self.count += 1;
        self.page.extend(key.0);
        payload.put(&mut self.page);
        let (block, bits) = bloom_bits(&key, self.blocks);
        for bit in bits {
            self.bloom[block * BLOCK + bit as usize / 8] |= 1 << (bit % 8);
        }
        Ok(done)
    }

    pub fn finish(self) -> Vec<u8> {
        let pages = (self.fences.len() / WIDTH) as u32;
        let trailer = [pages, self.blocks, (self.entry - WIDTH) as u32].map(u32::to_le_bytes);
        let count = self.count.to_le_bytes();
        [self.page, self.bloom, self.fences, count.to_vec(), trailer.concat(), MAGIC.to_vec()].concat()
    }
}

pub fn decode_page<P: Payload>(page: &[u8]) -> Result<Vec<(Key, P)>> {
    if !page.len().is_multiple_of(WIDTH + P::WIDTH) {
        return Err(Error::Corrupt(format!("key-map page of {} bytes", page.len())));
    }
    let entry = |e: &[u8]| (Key(e[..WIDTH].try_into().unwrap()), P::get(&e[WIDTH..]));
    Ok(page.chunks(WIDTH + P::WIDTH).map(entry).collect())
}

/// The payload of `key` in a page: a binary search over its fixed-width sorted entries.
pub fn find_in_page<P: Payload>(page: &[u8], key: &Key) -> Result<Option<P>> {
    let width = WIDTH + P::WIDTH;
    if !page.len().is_multiple_of(width) {
        return Err(Error::Corrupt(format!("key-map page of {} bytes", page.len())));
    }
    let (mut lo, mut hi) = (0, page.len() / width);
    while lo < hi {
        let mid = (lo + hi) / 2;
        let e = &page[mid * width..(mid + 1) * width];
        match e[..WIDTH].cmp(&key.0[..]) {
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
            std::cmp::Ordering::Equal => return Ok(Some(P::get(&e[WIDTH..]))),
        }
    }
    Ok(None)
}

/// Whether the Bloom block may hold `key`.
pub fn bloom_has(block: &[u8], key: &Key) -> bool {
    let (_, bits) = bloom_bits(key, 1);
    bits.iter().all(|&bit| block[bit as usize / 8] >> (bit % 8) & 1 == 1)
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Footer {
    pub count: u64,
    /// The first key of each page.
    pub fences: Vec<Key>,
    pub bloom_blocks: u32,
    entry: usize,
}

impl Footer {
    /// The footer length, from bytes that end with the trailer.
    pub fn len(end: &[u8]) -> Result<usize> {
        let trailer = end.get(end.len().saturating_sub(TRAILER)..).filter(|t| t.len() == TRAILER);
        match trailer {
            Some(t) if &t[20..] == MAGIC => Ok(u32_at(t, 8) as usize * WIDTH + TRAILER),
            _ => Err(Error::Corrupt("key-map run: no trailer".into())),
        }
    }

    /// Decodes the footer at the end of `end`.
    pub fn decode<P: Payload>(end: &[u8]) -> Result<Footer> {
        let len = Footer::len(end)?;
        let short = || Error::Corrupt(format!("key-map footer: needs {len} bytes"));
        let footer = &end[end.len().checked_sub(len).ok_or_else(short)?..];
        let (t, width) = (&footer[footer.len() - TRAILER..], P::WIDTH);
        if u32_at(t, 16) as usize != width {
            let found = u32_at(t, 16);
            return Err(Error::Corrupt(format!("key-map payload width {found}, not {width}")));
        }
        let fences = footer[..footer.len() - TRAILER].chunks(WIDTH);
        let fences = fences.map(|k| Key(k.try_into().unwrap())).collect();
        let (count, bloom_blocks) = (u64_at(t, 0), u32_at(t, 12));
        Ok(Footer { count, fences, bloom_blocks, entry: WIDTH + P::WIDTH })
    }

    /// The byte range of page `i`.
    pub fn page(&self, i: usize) -> Range<u64> {
        let per_page = (PAGE / self.entry) as u64;
        let n = per_page.min(self.count - i as u64 * per_page);
        let start = (i * PAGE) as u64;
        start..start + n * self.entry as u64
    }

    /// Every range a probe may read: each page and each Bloom block.
    pub fn ranges(&self) -> impl Iterator<Item = Range<u64>> + '_ {
        let bloom = self.fences.len().checked_sub(1).map_or(0, |last| self.page(last).end);
        let block = move |b: u64| bloom + b * BLOCK as u64..bloom + (b + 1) * BLOCK as u64;
        (0..self.fences.len()).map(|i| self.page(i)).chain((0..self.bloom_blocks as u64).map(block))
    }

    /// The byte range of the Bloom block for `key`.
    pub fn bloom_block(&self, key: &Key) -> Range<u64> {
        let bloom = self.fences.len().checked_sub(1).map_or(0, |last| self.page(last).end);
        let start = bloom + (bloom_bits(key, self.bloom_blocks).0 * BLOCK) as u64;
        start..start + BLOCK as u64
    }
}

#[cfg(test)]
#[path = "tests/formats.rs"]
mod tests;
