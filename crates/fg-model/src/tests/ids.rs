use super::*;

fn check<T: FromStr + fmt::Display + PartialEq + fmt::Debug>(id: T, text: &str) {
    assert_eq!((id.to_string(), text.parse::<T>().ok()), (text.into(), Some(id)));
}

#[test]
fn id_formats_round_trip() {
    check(JobId(7), "job-7");
    check(JobId(10), "job-10");
    check(GenId(4), "g4");
    check(FileName::Fragment(FileId(16)), "f16");
    check(FileName::Cells(FileId(17)), "c17");
    check(FileName::Pack(FileId(18)), "p18");
    for s in "job- job-07 job-+7 job--1 call-x g f x16 f1. c-1".split(' ') {
        let job = s.parse::<JobId>().is_ok();
        let (generation, file) = (s.parse::<GenId>().is_ok(), s.parse::<FileName>().is_ok());
        assert!(!(job || generation || file), "{s}");
    }
    assert!(JobId(9) < JobId(10) && FileId(9) < FileId(10) && GenId(1) < GenId(2));
    let addr = RowAddr::new(FileId(16), 5);
    let parts = (addr.file(), addr.offset(), u64::from(addr));
    assert_eq!(parts, (FileId(16), 5, 16 << 32 | 5));
    assert!(RowAddr::new(FileId(1), 0) > RowAddr::new(FileId(0), u32::MAX));
}

#[test]
fn key_layout_is_bit_stable() {
    assert_eq!(WIDTH, 16);
    let tags = [Domain::Op, Domain::Cell, Domain::Id, Domain::Stamp].map(Domain::tag);
    assert_eq!(tags, [&b"fg-op"[..], b"fg-cell", b"fg-id", b"fg-stamp"]);
    // The hashed bytes: the tag and then each part, each as a u32 LE length and its bytes.
    let framed = b"\x07\0\0\0fg-cell\x02\0\0\0ab\0\0\0\0";
    let key = Key::derive(Domain::Cell, &[b"ab", b""]);
    assert_eq!(key.0, blake3::hash(framed).as_bytes()[..16]);
    let golden = include_str!("testdata/cell_ab.hex").trim();
    assert_eq!(key.to_string(), golden, "computed with Python's blake3");
    let json = serde_json::to_string(&key).unwrap();
    assert_eq!((golden.parse::<Key>().unwrap(), json), (key, format!("\"{golden}\"")));
    let (big, framed) = ([7u8; 300], b"\x05\0\0\0fg-id\x01\0\0\0a\x2c\x01\0\0"); // past derive's buffer
    assert_eq!(
        Key::derive(Domain::Id, &[b"a", &big]).0,
        blake3::hash(&[&framed[..], &big].concat()).as_bytes()[..16]
    );
    assert_ne!(Key::derive(Domain::Id, &[b"ab", b""]), key, "domains separate");
    assert_ne!(Key::derive(Domain::Cell, &[b"a", b"b"]), key, "parts are framed");
    for bad in ["", "00", &"0".repeat(31), &"A".repeat(32), &"g".repeat(32), &"0".repeat(33)] {
        assert!(bad.parse::<Key>().is_err(), "{bad}");
    }
}

/// `"1,i"` is `[1, −∞]`, `M` is `i64::MAX`, and `"."` is `[]`.
fn p(s: &str) -> Pos {
    let x = |e: &str| e.parse().unwrap_or(if e == "M" { i64::MAX } else { NEG_INF });
    Pos(s.split(',').filter(|e| *e != ".").map(x).collect())
}

fn ps(s: &str) -> Vec<Pos> {
    s.split(' ').map(p).collect()
}

#[test]
fn pos_rows_order_lexicographically() {
    let sorted = ps(". i -5,3 -1 0 0,i 0,-1 0,0 0,0,7 0,1 2 M");
    let list = Pos::to_arrow(&sorted);
    assert_eq!(list.data_type(), &pos_type());
    assert!(matches!(pos_type(), DataType::List(f) if f.is_nullable()), "items are nullable, as specified");
    let rows = Pos::rows(&list).unwrap();
    for (i, w) in sorted.windows(2).enumerate() {
        assert!(w[0] < w[1] && rows.row(i) < rows.row(i + 1), "{w:?}");
    }
    assert_eq!(Pos::from_arrow(&list).unwrap(), sorted);
    let nulls = ListArray::new_null(Arc::new(Field::new_list_field(DataType::Int64, true)), 1);
    assert!(Pos::from_arrow(&nulls).is_err());
}

#[test]
fn pos_ranges_contain_and_split() {
    let all = ps("1 1,i 1,0 1,2 1,2,5 1,3 1,M,9 2 2,0");
    let cases = [
        (PosRange::children(p("1")), "1,i 1,0 1,2 1,2,5 1,3 1,M,9"), // P++*
        (PosRange::tail(p("1"), 2), "1,2 1,2,5 1,3 1,M,9"),          // P++[n..)
        (PosRange::after(p("1"), 2), "1,3 1,M,9"),                   // [block, >k]
        (PosRange::children(p("2")), "2,0"),                         // rank prefix
        (PosRange::children(p("1,M")), "1,M,9"),
    ];
    let at = p("1,2,5");
    for (range, inside) in cases {
        let (lo, hi) = range.clone().split(&at);
        for q in &all {
            let want = ps(inside).contains(q);
            assert_eq!(range.contains(q), want, "{range:?} {q:?}");
            let split = (lo.contains(q), hi.contains(q));
            assert_eq!(split, (want && *q < at, want && *q >= at), "{q:?}");
        }
    }
}
