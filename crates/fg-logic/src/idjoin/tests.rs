use super::*;
use arrow_schema::Field;

/// Sides as `(job, [(id byte, position)])`.
type Case<'a> = (&'a [(JobId, &'a [(u8, i64)])], Vec<Verdict>);

fn p(i: i64) -> Pos {
    Pos(vec![i])
}

fn ids(v: &[(u8, i64)]) -> Vec<(Key, Pos)> {
    v.iter().map(|&(k, i)| (Key([k; 16]), p(i))).collect()
}

#[test]
fn id_merge_join_outcomes() {
    let (a, b, up) = (JobId(1), JobId(2), Verdict::Upsert { old: p(0) });
    #[rustfmt::skip]
    let dup = |first, second| Verdict::Fail(Fail::Duplicate { id: Key([1; 16]), first, second });
    #[rustfmt::skip]
    let cases: [Case; 5] = [
        (&[(a, &[(1, 0), (1, 1), (2, 2)])], vec![Verdict::Drop(p(1))]), // within a part
        (&[(a, &[(1, 0)]), (a, &[(1, 5)])], vec![dup(p(0), p(5))]),     // same job, two parts
        (&[(b, &[(1, 0)]), (a, &[(1, 5)])], vec![up.clone()]),           // another job's id
        (&[(b, &[(1, 0)]), (a, &[(1, 5)]), (a, &[(1, 7)])], vec![up, dup(p(5), p(7))]),
        (&[(b, &[(1, 0), (3, 1)]), (a, &[(2, 5)])], vec![]),
    ];
    for (sides, want) in cases {
        let owned: Vec<_> = sides.iter().map(|(j, v)| (*j, ids(v))).collect();
        let sides = Vec::from_iter(owned.iter().map(|(job, ids)| Side { job: *job, ids }));
        assert_eq!(join(&sides), want, "{owned:?}");
    }
    let field = |(n, t)| Field::new(n, t, true);
    let schema = |t| Schema::new(Vec::from([("_id", DataType::Utf8), ("x", t)].map(field)));
    let [int, text, null] = [DataType::Int64, DataType::Utf8, DataType::Null].map(schema);
    let widened = types(&[(&int, p(0)), (&null, p(1)), (&int, p(2))]);
    assert_eq!(widened, None, "Null widens");
    let (first, second) = ((DataType::Int64, p(0)), (DataType::Utf8, p(3)));
    let conflict = types(&[(&null, p(9)), (&int, p(0)), (&text, p(3))]);
    #[rustfmt::skip]
    assert_eq!(conflict, Some(Fail::Type { column: "x".into(), first, second }));
}

#[test]
fn emit_dedupe_and_commit_share_one_compare() {
    let part = ids(&[(1, 0), (1, 1), (1, 2), (2, 3), (4, 4), (4, 5), (9, 6)]);
    let coordinator = |ids: &[(Key, Pos)]| join(&[Side { job: JobId(1), ids }]);
    let dropped = [1, 2, 5].map(|i| Verdict::Drop(p(i)));
    assert_eq!(coordinator(&part), dropped);
    let mut node = part.clone();
    dedupe(&mut node);
    assert_eq!(node, ids(&[(1, 0), (2, 3), (4, 4), (9, 6)]));
    assert_eq!(coordinator(&node), []);
}
