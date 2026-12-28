//! Deterministic RFC 8949 encoding of `RefEnvelope`: a map of `gen`, `body` and `updated_ms` in bytewise
//! key order with shortest-form lengths. Decoding accepts exactly what encoding produces.
use bytes::Bytes;
use tl_core::{Result, runtime};
use tl_types::RefEnvelope;

const UINT: u8 = 0;
const BYTES: u8 = 2;
const TEXT: u8 = 3;
const MAP: u8 = 5;
const NULL: u8 = 0xf6;

pub(crate) fn encode(envelope: &RefEnvelope<Bytes>) -> Bytes {
    let mut out = Vec::with_capacity(envelope.body.as_ref().map_or(0, Bytes::len) + 48);
    head(&mut out, MAP, 3);
    text(&mut out, "gen");
    head(&mut out, UINT, envelope.generation);
    text(&mut out, "body");
    match &envelope.body {
        Some(body) => {
            head(&mut out, BYTES, body.len() as u64);
            out.extend_from_slice(body);
        }
        None => out.push(NULL),
    }
    text(&mut out, "updated_ms");
    head(&mut out, UINT, envelope.updated_ms);
    out.into()
}

/// The body shares `data` instead of copying it.
pub(crate) fn decode(mut data: Bytes) -> Result<RefEnvelope<Bytes>> {
    if take_head(&mut data, MAP)? != 3 {
        return Err(malformed());
    }
    expect(&mut data, "gen")?;
    let generation = take_head(&mut data, UINT)?;
    expect(&mut data, "body")?;
    let body = if data.first() == Some(&NULL) {
        take(&mut data, 1)?;
        None
    } else {
        let len = take_head(&mut data, BYTES)?;
        Some(take(&mut data, len)?)
    };
    expect(&mut data, "updated_ms")?;
    let updated_ms = take_head(&mut data, UINT)?;
    if data.is_empty() { Ok(RefEnvelope { generation, body, updated_ms }) } else { Err(malformed()) }
}

fn malformed() -> tl_core::Error {
    runtime("malformed ref envelope")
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

fn text(out: &mut Vec<u8>, value: &str) {
    head(out, TEXT, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

fn take(data: &mut Bytes, len: u64) -> Result<Bytes> {
    let len = usize::try_from(len).ok().filter(|len| *len <= data.len()).ok_or_else(malformed)?;
    Ok(data.split_to(len))
}

fn take_head(data: &mut Bytes, major: u8) -> Result<u64> {
    let first = take(data, 1)?[0];
    let (info, shortest) = (first & 31, [24, 0x100, 0x1_0000, 0x1_0000_0000]);
    if first >> 5 != major || info > 27 {
        return Err(malformed());
    }
    let Some(size) = info.checked_sub(24) else { return Ok(u64::from(info)) };
    let value = take(data, 1 << size)?.iter().fold(0, |value, byte| value << 8 | u64::from(*byte));
    if value < shortest[usize::from(size)] { Err(malformed()) } else { Ok(value) }
}

fn expect(data: &mut Bytes, key: &str) -> Result<()> {
    let len = take_head(data, TEXT)?;
    if take(data, len)? == key.as_bytes() { Ok(()) } else { Err(malformed()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_canonical_bytes() {
        let envelope = RefEnvelope { generation: 1, updated_ms: 1000, body: Some(Bytes::from_static(b"hi")) };
        let hex = "a36367656e0164626f64794268696a757064617465645f6d731903e8";
        assert_eq!(hex::encode(encode(&envelope)), hex);
        let tombstone = RefEnvelope { generation: 24, updated_ms: 0, body: None };
        let hex = "a36367656e181864626f6479f66a757064617465645f6d7300";
        assert_eq!(hex::encode(encode(&tombstone)), hex);
    }

    #[test]
    fn round_trips_every_integer_width_and_body() {
        let edges = [0, 23, 24, 255, 256, 65_535, 65_536, u64::from(u32::MAX), 1 << 32, u64::MAX];
        for value in edges {
            for body in [None, Some(0), Some(23), Some(24), Some(300), Some(70_000)] {
                let body = body.map(|len| Bytes::from(vec![0xf6; len]));
                let envelope = RefEnvelope { generation: value, updated_ms: value, body };
                assert_eq!(decode(encode(&envelope)).unwrap(), envelope);
            }
        }
    }

    #[test]
    fn rejects_everything_else() {
        let valid =
            encode(&RefEnvelope { generation: 5, updated_ms: 7, body: Some(Bytes::from_static(b"x")) });
        for end in 0..valid.len() {
            assert!(decode(valid.slice(..end)).is_err());
        }
        assert!(decode([&valid[..], &[0]].concat().into()).is_err());
        // Overlong generation, wrong key order, a huge length and an indefinite one.
        for hex in [
            "a36367656e180564626f6479f66a757064617465645f6d7300",
            "a364626f6479f66367656e016a757064617465645f6d7300",
            "a36367656e0164626f64795bffffffffffffffff",
            "a36367656e0164626f64795f",
            "bf",
        ] {
            assert!(decode(hex::decode(hex).unwrap().into()).is_err(), "{hex}");
        }
    }
}
