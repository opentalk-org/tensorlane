use super::*;
use arrow_array::Int64Array;
use fg_model::ids::FileId;
use std::sync::Arc;

/// A writer kind and its positions for one input row.
type Rule<'a> = (&'a str, &'a dyn Fn(&Pos) -> Vec<Pos>);

fn pos(v: &[i64]) -> Pos {
    Pos(v.to_vec())
}

#[test]
fn pos_rules_by_writer_kind() {
    let input = [pos(&[0]), pos(&[1, 0]), pos(&[1, 1]), pos(&[3])];
    let by = |q: &Pos| Yields::new(bucket(Some(q), 2)).take(2);
    #[rustfmt::skip]
    let kinds: [Rule; 6] = [
        ("1→N", &|q| Yields::new(q.clone()).take(3)),
        ("arm", &|q| (0..3).map(|k| q.child(k)).collect()),
        ("copy", &|q| vec![copy(0, q)]),
        ("rank 1", &|q| vec![copy(1, q)]),
        ("by=", &by),
        ("[block, i]", &|q| Yields::new(pos(&[5 + q.0.iter().sum::<i64>()])).take(2)),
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
    assert_eq!(before, [pos(&[NEG_INF, 2, 0])]);
    assert!(
        before[0] < by(&input[0])[0],
        "yields before the first read sort first"
    );
}

#[test]
fn positions_ignore_read_timing_and_batches() {
    let batched = |sizes: &[usize]| {
        let mut y = Yields::new(pos(&[7, 1]));
        sizes.iter().flat_map(|&n| y.take(n)).collect::<Vec<_>>()
    };
    let whole = batched(&[5]);
    assert_eq!(whole, Vec::from_iter((0..5).map(|i| pos(&[7, 1, i]))));
    for sizes in [&[3, 2][..], &[1, 1, 1, 1, 1], &[0, 5, 0]] {
        assert_eq!(batched(sizes), whole, "{sizes:?}");
    }
    let parents = [pos(&[0]), pos(&[2]), pos(&[9])];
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
    assert_eq!(void, PosRange::children(pos(&[1])));
    for q in [pos(&[0]), pos(&[4, 2]), pos(&[i64::MAX]), pos(&[NEG_INF])] {
        assert!(void.contains(&copy(1, &q)), "{q:?}");
        assert!(
            !void.contains(&copy(0, &q)) && !void.contains(&copy(2, &q)),
            "{q:?}"
        );
    }
}

fn p(s: &str) -> Pos {
    Pos(s.split(',').map(|x| x.parse().unwrap()).collect())
}

/// Spills into memory, counting runs.
#[derive(Default)]
struct Mem(usize);
impl Spill<u32> for Mem {
    type Run = Vec<(Pos, u32)>;
    fn spill(&mut self, rows: Self::Run) -> Self::Run {
        self.0 += 1;
        rows
    }
    #[rustfmt::skip]
    fn load(&mut self, run: Self::Run) -> Self::Run { run }
}

fn drain(m: &mut Merge<u32, Mem>, out: &mut Vec<Pos>) {
    out.extend(std::iter::from_fn(|| m.pop()).map(|r| r.0));
}

#[test]
fn k_way_merge_orders_by_pos() {
    let producers = [["0", "2,0", "2,1", "4"], ["1", "1,0", "3", "5,9"]].map(|v| v.map(p));
    let mut stored: Vec<Pos> = producers.concat();
    stored.sort();
    for schedule in ["00001111", "11110000", "01010101", "10011001", "00110011"] {
        let mut m = Merge::new(2, 100, Mem::default());
        let (mut next, mut out) = ([0, 0], vec![]);
        for c in schedule.bytes().map(|c| (c - b'0') as usize) {
            m.push(c, producers[c][next[c]].clone(), 0);
            next[c] += 1;
            drain(&mut m, &mut out);
        }
        (0..2).for_each(|c| m.mark(c, &Mark::End));
        drain(&mut m, &mut out);
        assert_eq!(out, stored, "{schedule}");
    }
    let sources = [[(1, 'a'), (3, 'b')], [(1, 'c'), (2, 'd')]].map(IntoIterator::into_iter);
    let merged: Vec<_> = kway(sources.into()).collect();
    assert_eq!(merged, [(1, 0, 'a'), (1, 1, 'c'), (2, 1, 'd'), (3, 0, 'b')]);
}

#[test]
fn advanced_marks_release_idle_producers() {
    let (mut m, mut out) = (Merge::new(2, 100, Mem::default()), vec![]);
    m.push(1, p("1"), 0);
    m.push(1, p("2"), 0);
    assert!(m.pop().is_none(), "producer 0 may still emit below [1]");
    m.mark(0, &Mark::Advanced(p("1")));
    drain(&mut m, &mut out);
    assert_eq!(out, [p("1")], "[2] waits: producer 0 may emit [1,5]");
    m.mark(0, &Mark::Settled(7));
    assert!(m.pop().is_none(), "Settled releases nothing");
    m.push(0, p("1,5"), 0);
    m.mark(0, &Mark::Advanced(p("3")));
    m.push(1, p("4"), 0);
    drain(&mut m, &mut out);
    (0..2).for_each(|c| m.mark(c, &Mark::End));
    drain(&mut m, &mut out);
    assert_eq!(out, ["1", "1,5", "2", "4"].map(p), "the stored order");
}

#[test]
fn reorder_buffer_spills_and_returns_in_order() {
    let mut m = Merge::new(2, 4, Mem::default());
    for i in 0..20 {
        m.push(1, Pos(vec![i]), i as u32);
        assert!(m.held() <= 4, "{}", m.held());
    }
    assert!(m.pop().is_none());
    assert!(m.spill().0 >= 4, "{}", m.spill().0);
    (0..2).for_each(|c| m.mark(c, &Mark::End));
    assert!(std::iter::from_fn(|| m.pop()).map(|r| r.1).eq(0..20));
    assert_eq!(m.held(), 0);
}

#[test]
fn overlay_newest_run_per_offset() {
    let (a, kept, other) = (Key([1; 16]), Key([2; 16]), Key([3; 16]));
    let run = |op_key, offsets: &[u32], failed: &[u32]| CellRun {
        fragment: FileId(9),
        column: "y".into(),
        op_key,
        offsets: offsets.to_vec(),
        keys: vec![Key::default(); offsets.len()],
        failed: failed.to_vec(),
        values: Arc::new(Int64Array::from(vec![0; offsets.len()])),
    };
    let runs = [
        run(a, &[0, 1, 2, 3], &[]),
        run(other, &[1, 4], &[]), // masked: not in the key set
        run(a, &[1, 2], &[]),
        run(kept, &[2, 5], &[]),
        run(a, &[3], &[3]), // a failed retry is the newest at 3
        run(a, &[], &[]),
        run(other, &[0], &[]),
        run(a, &[6], &[]),
    ];
    let runs: Vec<&CellRun> = runs.iter().collect();
    #[rustfmt::skip]
    let want = [(0, 0, 0), (1, 2, 0), (2, 3, 0), (3, 4, 0), (5, 3, 1), (6, 7, 0)];
    assert_eq!(overlay(&runs, &[a, kept]), want);
    assert_eq!(overlay(&runs, &[]), []);
}
