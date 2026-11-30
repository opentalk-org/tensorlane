use super::*;

/// `"1,i"` is `[1, −∞]`, `M` is `i64::MAX`, and `"."` is `[]`.
fn p(s: &str) -> Pos {
    let x = |e: &str| {
        e.parse()
            .unwrap_or(if e == "M" { i64::MAX } else { NEG_INF })
    };
    Pos(s.split(',').filter(|e| *e != ".").map(x).collect())
}

fn ps(s: &str) -> Vec<Pos> {
    s.split(' ').map(p).collect()
}

#[test]
fn pos_encoding_orders_lexicographically() {
    let sorted = ps(". i -5,3 -1 0 0,i 0,-1 0,0 0,0,7 0,1 2 M");
    let bytes = [0x80, 0, 0, 0, 0, 0, 1, 2];
    assert_eq!(p("258").encode(), bytes, "sign-flipped big-endian");
    for w in sorted.windows(2) {
        assert!(w[0] < w[1] && w[0].encode() < w[1].encode(), "{w:?}");
    }
    for q in &sorted {
        assert_eq!(&Pos::decode(&q.encode()).unwrap(), q);
    }
    assert!(Pos::decode(&[1, 2, 3]).is_err());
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
