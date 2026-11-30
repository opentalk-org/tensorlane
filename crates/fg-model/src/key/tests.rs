use super::*;

#[test]
fn key_layout_is_bit_stable() {
    assert_eq!(WIDTH, 16);
    let tags = [Domain::Op, Domain::Cell, Domain::Id, Domain::Stamp].map(Domain::tag);
    assert_eq!(tags, [&b"fg-op"[..], b"fg-cell", b"fg-id", b"fg-stamp"]);
    // The hashed bytes: the tag and then each part, each as a u32 LE length and its bytes.
    let framed = b"\x07\0\0\0fg-cell\x02\0\0\0ab\0\0\0\0";
    assert_eq!(framing(Domain::Cell, &[b"ab", b""]), framed);
    let key = Key::derive(Domain::Cell, &[b"ab", b""]);
    assert_eq!(key.0, blake3::hash(framed).as_bytes()[..16]);
    let golden = include_str!("testdata/cell_ab.hex").trim();
    assert_eq!(key.to_string(), golden, "computed with Python's blake3");
    let json = serde_json::to_string(&key).unwrap();
    assert_eq!(
        (golden.parse::<Key>().unwrap(), json),
        (key, format!("\"{golden}\""))
    );
    assert_ne!(
        Key::derive(Domain::Id, &[b"ab", b""]),
        key,
        "domains separate"
    );
    assert_ne!(
        Key::derive(Domain::Cell, &[b"a", b"b"]),
        key,
        "parts are framed"
    );
    for bad in [
        "",
        "00",
        &"0".repeat(31),
        &"A".repeat(32),
        &"g".repeat(32),
        &"0".repeat(33),
    ] {
        assert!(bad.parse::<Key>().is_err(), "{bad}");
    }
}
