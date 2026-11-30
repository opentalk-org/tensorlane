use super::*;

fn p(x: &[i64]) -> Pos {
    Pos(x.to_vec())
}

#[test]
fn restart_voids_by_kind() {
    let bucket = |after: Option<&[i64]>| Void::Bucket { bucket: 2, after: after.map(p) };
    type Case<'a> = (&'a str, Void, &'a [&'a [i64]], &'a [&'a [i64]]);
    let cases: [Case; 6] = [
        ("after link 3", Void::Range(from_link(5, 4)), &[&[5, 4, 0], &[5, 9]], &[&[5, 3, 9], &[6, 0]]),
        ("returned at link 3", Void::Range(returned(5, 3)), &[&[5, 4, 0]], &[&[5, 3, 0], &[5, 2, 1]]),
        ("From(0)", Void::Range(from_link(5, 0)), &[&[5, 0, 0], &[5, 7, 2]], &[&[4, 9, 9], &[6, 0, 0]]),
        (
            "parent n=2 < c",
            Void::Range(children(&p(&[8, 1]), 2)),
            &[&[8, 1, 2], &[8, 1, 7, 0]],
            &[&[8, 1, 1], &[8, 2]],
        ),
        (
            "by= bucket 2",
            bucket(Some(&[10])),
            &[&[11, 2, 0], &[10, 5, 2, 1]],
            &[&[10, 2, 0], &[11, 3, 0], &[9, 2, 4]],
        ),
        ("by= from scratch", bucket(None), &[&[i64::MIN, 2, 0], &[0, 2, 0]], &[&[0, 1, 0]]),
    ];
    for (case, void, inside, outside) in cases {
        assert!(inside.iter().all(|x| void.contains(&p(x))), "{case}: inside");
        assert!(outside.iter().all(|x| !void.contains(&p(x))), "{case}: outside");
    }
    assert_eq!(from_link(5, 4), PosRange::after(p(&[5]), 3));
}

#[test]
fn voids_resolve_to_addresses() {
    let at = |f, o| RowAddr::new(FileId(f), o);
    let rows = [
        (p(&[5, 0, 0]), at(1, 0)),
        (p(&[5, 4, 0]), at(1, 3)),
        (p(&[5, 4, 1]), at(2, 0)),
        (p(&[5, 5, 0]), at(1, 1)),
    ];
    let voids = [Void::Range(from_link(5, 4))];
    assert_eq!(resolve(&voids, rows), [(FileId(1), vec![1, 3]), (FileId(2), vec![0])]);
}
