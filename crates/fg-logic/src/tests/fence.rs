use super::*;
use Producer::*;

fn dep(consumer: u64, producer: u64, file: u64, kind: Producer) -> Dep {
    Dep { consumer: GenId(consumer), producer: GenId(producer), file: FileId(file), kind }
}

fn gens(ids: &[u64]) -> BTreeSet<GenId> {
    ids.iter().map(|&g| GenId(g)).collect()
}

/// Gen 1's frontier holds file 10; every other file of a fenced gen is beyond its frontier.
fn within(_: GenId, file: FileId) -> bool {
    file == FileId(10)
}

#[test]
fn fence_cascades_only_through_block_producers() {
    let cases: [(Dep, &[u64]); 4] = [
        (dep(2, 1, 11, Block), &[1, 2]),
        (dep(2, 1, 10, Block), &[1]),
        (dep(2, 1, 11, Readdressable), &[1]),
        (dep(2, 3, 11, Block), &[1]),
    ];
    for (d, want) in cases {
        assert_eq!(cascade(&[GenId(1)], &[d], &[], within), gens(want), "{d:?}");
    }
}

#[test]
fn cascade_is_the_least_fixed_point() {
    let deps = [
        dep(3, 2, 21, Block),
        dep(2, 1, 11, Block),
        dep(4, 3, 31, Readdressable),
        dep(5, 3, 10, Block),
        dep(1, 3, 32, Block),
        dep(7, 6, 61, Block),
    ];
    assert_eq!(cascade(&[GenId(1)], &deps, &[], within), gens(&[1, 2, 3]));
    let group = vec![gens(&[3, 8, 9]).into_iter().collect()];
    assert_eq!(cascade(&[GenId(1)], &deps, &group, within), gens(&[1, 2, 3, 8, 9]));
    assert_eq!(
        cascade(&[GenId(9)], &deps, &group, within),
        gens(&[1, 2, 3, 8, 9]),
        "a member fences its group"
    );
    assert_eq!(cascade(&[], &deps, &group, within), gens(&[]));
}
