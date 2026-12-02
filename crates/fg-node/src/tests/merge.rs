use super::*;

fn span(first: i64, last: i64) -> Option<(Pos, Pos)> {
    Some((Pos(vec![first, 0]), Pos(vec![last, 0])))
}

#[test]
fn fragments_go_in_position_order_and_gate_only_when_their_ranges_are_disjoint() {
    // Concurrent appends commit out of block order: [81..88] lands after [135] and [136].
    let commits = [(FileId(1), span(135, 135)), (FileId(2), span(136, 136)), (FileId(3), span(81, 88))];
    assert_eq!(in_pos_order(&commits), (vec![FileId(3), FileId(1), FileId(2)], true));
    // An update re-inserts a row at an old position: the ranges overlap, so the read merges.
    assert!(!in_pos_order(&[(FileId(1), span(1, 6)), (FileId(2), span(3, 3))]).1);
    // A fragment with no recorded range cannot be placed: the read merges.
    assert!(!in_pos_order(&[(FileId(1), None), (FileId(2), span(1, 1))]).1);
}
