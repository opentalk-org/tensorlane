use super::*;

/// A writer kind and its positions for one input row.
type Rule<'a> = (&'a str, &'a dyn Fn(&Pos) -> Vec<Pos>);

fn p(v: &[i64]) -> Pos {
    Pos(v.to_vec())
}

#[test]
fn pos_rules_by_writer_kind() {
    let input = [p(&[0]), p(&[1, 0]), p(&[1, 1]), p(&[3])];
    let by = |q: &Pos| Yields::new(bucket(Some(q), 2)).take(2);
    #[rustfmt::skip]
    let kinds: [Rule; 6] = [
        ("1→N", &|q| Yields::new(q.clone()).take(3)),
        ("arm", &|q| (0..3).map(|k| q.child(k)).collect()),
        ("copy", &|q| vec![copy(0, q)]),
        ("rank 1", &|q| vec![copy(1, q)]),
        ("by=", &by),
        ("[block, i]", &|q| Yields::new(p(&[5 + q.0.iter().sum::<i64>()])).take(2)),
    ];
    for (kind, f) in kinds {
        let out: Vec<Pos> = input.iter().flat_map(f).collect();
        let increasing = out.windows(2).all(|w| w[0] < w[1]);
        assert!(
            increasing,
            "{kind}: collides or inverts input order: {out:?}"
        );
    }
    assert!(
        copy(0, &input[3]) < copy(1, &input[0]),
        "ranks never interleave"
    );
    let before = Yields::new(bucket(None, 2)).take(1);
    assert_eq!(before, [p(&[NEG_INF, 2, 0])]);
    assert!(
        before[0] < by(&input[0])[0],
        "yields before the first read sort first"
    );
}

#[test]
fn positions_ignore_read_timing_and_batches() {
    let batched = |sizes: &[usize]| {
        let mut y = Yields::new(p(&[7, 1]));
        sizes.iter().flat_map(|&n| y.take(n)).collect::<Vec<_>>()
    };
    let whole = batched(&[5]);
    assert_eq!(whole, Vec::from_iter((0..5).map(|i| p(&[7, 1, i]))));
    for sizes in [&[3, 2][..], &[1, 1, 1, 1, 1], &[0, 5, 0]] {
        assert_eq!(batched(sizes), whole, "{sizes:?}");
    }
    let parents = [p(&[0]), p(&[2]), p(&[9])];
    let calls = |order: [usize; 3]| {
        let calls = order.map(|i| Yields::new(parents[i].clone()).take(2));
        let mut out = calls.concat();
        out.sort();
        out
    };
    assert_eq!(
        calls([0, 1, 2]),
        calls([2, 0, 1]),
        "arrival order never enters"
    );
}

#[test]
fn writer_voids_are_rank_prefixes() {
    let void = writer_void(1);
    assert_eq!(void, PosRange::children(p(&[1])));
    for q in [p(&[0]), p(&[4, 2]), p(&[i64::MAX]), p(&[NEG_INF])] {
        assert!(void.contains(&copy(1, &q)), "{q:?}");
        assert!(
            !void.contains(&copy(0, &q)) && !void.contains(&copy(2, &q)),
            "{q:?}"
        );
    }
}
