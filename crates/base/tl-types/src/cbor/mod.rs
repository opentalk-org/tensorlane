//! Deterministic RFC 8949 CBOR for commits, ref bodies, peer requests and manifest entries: shortest heads,
//! map keys in bytewise order, `u8` sequences as byte strings and `u128` as bignums. The compact form drops
//! field names.
mod de;
mod ser;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tl_core::{Result, runtime};

const UINT: u8 = 0;
const NEGATIVE: u8 = 1;
const BYTES: u8 = 2;
const TEXT: u8 = 3;
const ARRAY: u8 = 4;
const MAP: u8 = 5;
const TAG: u8 = 6;
const FALSE: u8 = 0xf4;
const TRUE: u8 = 0xf5;
const NULL: u8 = 0xf6;
/// Holds the place of a skipped field in a compact struct.
const UNDEFINED: u8 = 0xf7;
const FLOAT: u8 = 0xfb;
/// Tag of an unsigned bignum.
const BIGNUM: u64 = 2;

#[derive(Debug)]
struct Failure(String);

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Failure {}
impl serde::ser::Error for Failure {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}
impl serde::de::Error for Failure {
    fn custom<T: std::fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

/// Encode a commit, a ref body or a peer request. Equal values have equal bytes.
pub fn encode_cbor(value: &impl Serialize) -> Result<Vec<u8>> {
    ser::encode(value, false).map_err(|e| runtime(format!("CBOR encoding: {e}")))
}

/// Decode what `encode_cbor` wrote, and nothing after it.
pub fn decode_cbor<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    de::decode(data).map_err(|e| runtime(format!("malformed CBOR: {e}")))
}

/// Encode a manifest entry with structs as arrays and variants as numbers.
pub fn encode_cbor_compact(value: &impl Serialize) -> Result<Vec<u8>> {
    ser::encode(value, true).map_err(|e| runtime(format!("compact CBOR encoding: {e}")))
}

pub fn decode_cbor_compact<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    de::decode(data).map_err(|e| runtime(format!("malformed compact CBOR: {e}")))
}

fn head(out: &mut Vec<u8>, major: u8, value: u64) {
    let bytes = value.to_be_bytes();
    let (info, width) = match value {
        0..=23 => (value as u8, 0),
        24..=0xff => (24, 1),
        0x100..=0xffff => (25, 2),
        0x1_0000..=0xffff_ffff => (26, 4),
        _ => (27, 8),
    };
    out.push(major << 5 | info);
    out.extend_from_slice(&bytes[8 - width..]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Commit, Extent, InboxEntry, OverlaySlice, PagePtr, PeerInfo, ReadSet, TableRoot, TargetKey,
        VisibilityMask,
    };
    use serde::Deserialize;
    use tl_core::Map;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Mixed {
        zebra: i64,
        a: Option<f64>,
        big: u128,
        text: String,
        masks: Vec<VisibilityMask>,
        slices: Vec<OverlaySlice>,
        pairs: Map<(u8, u64), [u8; 3]>,
        flag: bool,
    }

    fn mixed() -> Mixed {
        let slice = OverlaySlice {
            base_block: 1,
            start_row: 2,
            len: 3,
            rows: Default::default(),
            replacement: None,
            columns: Vec::new(),
        };
        let extent = Extent { origin: 9, key: "k".into(), offset: 1, len: 2, hash: [7; 32] };
        Mixed {
            zebra: i64::MIN,
            a: Some(-0.0),
            big: u128::MAX - 1,
            text: "ż".into(),
            masks: vec![
                VisibilityMask::Dense,
                VisibilityMask::Bitmap(vec![255; 300]),
                VisibilityMask::Sparse(vec![1, 65_535]),
                VisibilityMask::Bitmap(Vec::new()),
            ],
            slices: vec![
                slice.clone(),
                OverlaySlice { replacement: Some(extent), columns: vec![u64::MAX, 0], ..slice },
            ],
            pairs: [((1, 300), [1, 2, 3]), ((0, 5), [0; 3])].into(),
            flag: true,
        }
    }

    #[test]
    fn values_round_trip_in_both_forms() {
        let value = mixed();
        let (named, compact) = (encode_cbor(&value).unwrap(), encode_cbor_compact(&value).unwrap());
        assert_eq!(decode_cbor::<Mixed>(&named).unwrap(), value);
        assert_eq!(decode_cbor_compact::<Mixed>(&compact).unwrap(), value);
        assert!(
            compact.len() < named.len()
                && decode_cbor::<Mixed>(&named).unwrap().a.unwrap().is_sign_negative()
        );
        for end in 0..named.len() {
            assert!(decode_cbor::<Mixed>(&named[..end]).is_err(), "truncated at {end}");
        }
        assert!(decode_cbor::<Mixed>(&[&named[..], &[0]].concat()).is_err());
    }

    #[test]
    fn commits_encode_canonically() {
        let root = TableRoot {
            row_tree_root: Some(PagePtr { mpk_id: u128::MAX, ..PagePtr::default() }),
            col_tree_roots: [(300, PagePtr::default()), (2, PagePtr::default())].into(),
            inline_manifest: Some(vec![200; 40]),
            rows: 5,
            ..TableRoot::default()
        };
        let key = |node: &str| TargetKey { node: tl_graph::LineageId(node.into()), port: None };
        let commit =
            Commit { tables: [(key("bb"), root.clone()), (key("a"), root)].into(), ..Commit::default() };
        let data = encode_cbor(&commit).unwrap();
        assert_eq!(decode_cbor::<Commit>(&data).unwrap(), commit);
        assert_eq!(encode_cbor(&decode_cbor::<Commit>(&data).unwrap()).unwrap(), data);
        // Shorter keys sort first: {"rows": 1, "col_tree_roots": ..} would be the declared order.
        let small = encode_cbor(&TableRoot { rows: 1, ..TableRoot::default() }).unwrap();
        assert_eq!(small, b"\xa1\x64rows\x01");
        let manifest = encode_cbor(&vec![200_u8; 40]).unwrap();
        assert_eq!(manifest[..2], [0x58, 40]);
        assert_eq!(encode_cbor(&(1_u64 << 32)).unwrap(), [0x1b, 0, 0, 0, 1, 0, 0, 0, 0]);
        assert_eq!(encode_cbor(&(1_u128 << 64)).unwrap()[..3], [0xc2, 0x49, 1]);
    }

    #[test]
    fn empty_and_wrapped_bytes_keep_their_kind() {
        let empty = VisibilityMask::Bitmap(Vec::new());
        assert_eq!(encode_cbor_compact(&empty).unwrap(), [0xa1, 1, 0x40], "a byte string of length 0");
        let root = TableRoot { inline_manifest: Some(Vec::new()), ..TableRoot::default() };
        let data = encode_cbor(&root).unwrap();
        assert!(data.ends_with(b"\x40"));
        assert_eq!(decode_cbor::<TableRoot>(&data).unwrap(), root);

        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Byte(u8);
        let wrapped = (vec![Some(1_u8), Some(2)], vec![Byte(3), Byte(4)]);
        let data = encode_cbor(&wrapped).unwrap();
        assert_eq!(data, [0x82, 0x82, 1, 2, 0x82, 3, 4], "arrays, as their items are not plain `u8`");
        assert_eq!(decode_cbor::<(Vec<Option<u8>>, Vec<Byte>)>(&data).unwrap(), wrapped);
    }

    #[test]
    fn skipped_fields_take_their_defaults_in_both_forms() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        enum Shape {
            Record {
                #[serde(default, skip_serializing_if = "Vec::is_empty")]
                many: Vec<u64>,
                #[serde(default, skip_serializing_if = "Option::is_none")]
                one: Option<u64>,
                last: u64,
            },
        }
        for (many, one) in [(vec![], None), (vec![5], None), (vec![], Some(6))] {
            let shape = Shape::Record { many, one, last: 7 };
            assert_eq!(decode_cbor_compact::<Shape>(&encode_cbor_compact(&shape).unwrap()).unwrap(), shape);
            assert_eq!(decode_cbor::<Shape>(&encode_cbor(&shape).unwrap()).unwrap(), shape);
        }
    }

    #[test]
    fn a_byte_before_other_items_is_reencoded() {
        // No derived type mixes `u8` with other items, but tuples do.
        let mixed = (1_u8, 200_u8, 300_u64);
        let data = encode_cbor(&mixed).unwrap();
        assert_eq!(data, [0x83, 1, 0x18, 200, 0x19, 1, 44]);
        assert_eq!(decode_cbor::<(u8, u8, u64)>(&data).unwrap(), mixed);
    }

    #[test]
    fn a_map_with_unread_entries_is_an_error() {
        #[derive(Debug)]
        struct First;
        impl<'de> Deserialize<'de> for First {
            fn deserialize<D: serde::Deserializer<'de>>(
                deserializer: D,
            ) -> std::result::Result<Self, D::Error> {
                struct Visit;
                impl<'de> serde::de::Visitor<'de> for Visit {
                    type Value = First;
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("a map")
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> std::result::Result<First, A::Error> {
                        map.next_entry::<u8, u8>().map(|_| First)
                    }
                }
                deserializer.deserialize_map(Visit)
            }
        }
        assert!(decode_cbor::<First>(&[0xa1, 1, 2]).is_ok());
        let error = decode_cbor::<First>(&[0xa2, 1, 2, 3, 4]).unwrap_err();
        assert!(error.to_string().contains("map is too long"), "{error}");
    }

    #[test]
    fn peer_requests_and_results_round_trip() {
        let entry = InboxEntry {
            branch: "exp/ż".into(),
            peer_id: "peer-a".into(),
            seq: u64::MAX,
            run_id: "run".into(),
            commit: "c".into(),
            read_set: ReadSet { inputs: [(TargetKey::default(), "h".into())].into(), ..ReadSet::default() },
        };
        let data = encode_cbor(&entry).unwrap();
        assert_eq!(decode_cbor::<InboxEntry>(&data).unwrap(), entry);
        assert!((0..data.len()).all(|end| decode_cbor::<InboxEntry>(&data[..end]).is_err()));

        let extent = Extent { origin: 1, key: "k".into(), offset: 2, len: 3, hash: [7; 32] };
        let info = PeerInfo { vram_bytes: Some(1 << 40), labels: vec!["gpu".into()], ..PeerInfo::default() };
        let both = (Ok::<_, tl_core::Error>(extent), info, -5_i64, true, 1.5_f64);
        let data = encode_cbor(&both).unwrap();
        assert_eq!(decode_cbor::<(Result<Extent>, PeerInfo, i64, bool, f64)>(&data), Ok(both));
    }

    #[test]
    fn deep_nesting_is_an_error_and_no_overflow() {
        assert!(decode_cbor::<u128>(&vec![0xc2; 1_000_000]).is_err(), "nested bignum tags");
        assert!(
            decode_cbor::<tl_graph::TypeSpec>(&[0xa1, 0x64, b'L', b'i', b's', b't'].repeat(100_000)).is_err()
        );
    }
}
