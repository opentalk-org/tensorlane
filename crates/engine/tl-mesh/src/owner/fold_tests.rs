use super::*;

fn receipt(partition: u32, attempt: u32, parents: &[(u64, u64, bool)]) -> ((u32, u32), PackReceipt) {
    let mut start = 0;
    let parent_offsets: Vec<_> = parents
        .iter()
        .map(|&(parent_row, child_len, completed)| {
            start += child_len;
            ParentOffset { parent_row, child_start: start - child_len, child_len, completed }
        })
        .collect();
    let receipt = PackReceipt {
        run_id: "run".into(),
        stage: "split".into(),
        partition,
        attempt,
        pack_id: PackIdOf(partition, attempt).into(),
        scope: "main".into(),
        extents: Vec::new(),
        rows: if parents.is_empty() { 10 } else { start },
        parent_offsets,
        union_routes: Map::new(),
        durable: true,
        blocks: Vec::new(),
        details: Default::default(),
    };
    ((partition, attempt), receipt)
}

struct PackIdOf(u32, u32);

impl From<PackIdOf> for tl_types::PackId {
    fn from(PackIdOf(partition, attempt): PackIdOf) -> Self {
        tl_types::PackId::from(partition * 100 + attempt)
    }
}

fn stage(partitions: u32) -> Map<u32, Expected> {
    let expected = Expected { unit_key: UnitKey("key".into()), durable: true, ..Expected::default() };
    (0..partitions).map(|partition| (partition, expected.clone())).collect()
}

fn ports(names: &[&str]) -> Ports {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// Rows of one port for each parent of a receipt.
type Routed<'a> = (&'a str, &'a [u64]);

/// Turn a receipt with the parents `(row, completed)` into one of several ports.
fn routed(mut receipt: ((u32, u32), PackReceipt), ports: &[Routed<'_>]) -> ((u32, u32), PackReceipt) {
    let parents = std::mem::take(&mut receipt.1.parent_offsets);
    let mut total = 0;
    for &(port, lens) in ports {
        let mut output = PortOutput { rows: lens.iter().sum(), ..PortOutput::default() };
        let mut child_start = 0;
        for (parent, &child_len) in parents.iter().zip(lens) {
            output.routes.parent_offsets.push(ParentOffset { child_start, child_len, ..*parent });
            child_start += child_len;
        }
        total += output.rows;
        receipt.1.union_routes.insert(port.to_owned(), output);
    }
    receipt.1.rows = total;
    receipt
}

/// The same with the port of every row, in the order of emission.
fn ordered(receipt: ((u32, u32), PackReceipt), parents: &[&str]) -> ((u32, u32), PackReceipt) {
    let count = |port: char| -> Vec<u64> {
        parents.iter().map(|rows| rows.chars().filter(|row| *row == port).count() as u64).collect()
    };
    let (a, b) = (count('a'), count('b'));
    let mut receipt = routed(receipt, &[("a", &a), ("b", &b)]);
    for (start, port) in (0..).zip(parents.concat().chars()) {
        let runs = &mut receipt.1.union_routes.get_mut(&port.to_string()).unwrap().routes.runs;
        match runs.last_mut() {
            Some(last) if last.start + last.len == start => last.len += 1,
            _ => runs.push(RouteRun { start, len: 1 }),
        }
    }
    receipt
}

/// The port of every row of a completion, in order.
fn order(completion: &Completion) -> String {
    let mut runs: Vec<_> = completion
        .union_routes
        .iter()
        .flat_map(|(port, routes)| routes.runs.iter().map(move |run| (run.start, run.len, port)))
        .collect();
    runs.sort_unstable();
    runs.iter().map(|(_, len, port)| port.repeat(*len as usize)).collect()
}

fn port_ranges(completion: &Completion, port: &str) -> Vec<(u64, u64, u64, bool)> {
    let range = |p: &ParentOffset| (p.parent_row, p.child_start, p.child_len, p.completed);
    completion.union_routes[port].parent_offsets.iter().map(range).collect()
}

fn rows(completion: &Completion) -> Vec<u64> {
    completion.ports.iter().map(|port| port.rows).collect()
}

fn ranges(completion: &Completion) -> Vec<(u64, u64, u64, bool)> {
    let range = |p: &ParentOffset| (p.parent_row, p.child_start, p.child_len, p.completed);
    completion.parent_offsets.iter().map(range).collect()
}

#[test]
fn rows_are_numbered_across_partitions_whatever_arrives_first() {
    let receipts =
        [receipt(1, 0, &[(2, 4, true)]), receipt(0, 0, &[(0, 3, true), (1, 0, true)])].into_iter().collect();
    let sealed = fold(&stage(2), &Ports::new(), &receipts);
    assert_eq!(ranges(&sealed[0]), [(0, 0, 3, true), (1, 3, 0, true), (2, 3, 4, true)]);
    assert!(sealed.len() == 1 && sealed[0].is_complete());
    assert_eq!((sealed[0].ports[0].port.as_str(), sealed[0].ports[0].rows), (VALUE, 7));
}

#[test]
fn a_retry_of_failed_parents_completes_the_first_attempt() {
    let first = receipt(0, 0, &[(0, 3, true), (1, 2, false)]);
    let partial = fold(&stage(1), &Ports::new(), &[first.clone()].into_iter().collect());
    assert!(!partial[0].is_complete());
    assert_eq!((partial[0].scopes, partial[0].completed, partial[0].ports[0].rows), (2, 1, 3));

    let mut retried = stage(1);
    retried.values_mut().for_each(|expected| expected.parents = [0, 1].into());
    let both = fold(&retried, &Ports::new(), &[first, receipt(0, 1, &[(1, 5, true)])].into_iter().collect());
    assert_eq!(ranges(&both[0]), [(0, 0, 3, true), (1, 3, 5, true)]);
    assert!(both[0].is_complete());
}

#[test]
fn repeated_attempts_count_once() {
    let receipts = [receipt(0, 0, &[]), receipt(0, 1, &[])].into_iter().collect();
    let sealed = fold(&stage(1), &Ports::new(), &receipts);
    assert_eq!((sealed[0].scopes, sealed[0].completed, sealed[0].ports[0].rows), (1, 1, 10));
}

#[test]
fn missing_parts_are_never_complete() {
    assert!(
        !fold(&stage(2), &Ports::new(), &[receipt(0, 0, &[])].into_iter().collect())[0].is_complete(),
        "partition"
    );

    let (key, mut streamed) = receipt(0, 0, &[]);
    streamed.durable = false;
    let receipts = [(key, streamed)].into_iter().collect();
    assert!(!fold(&stage(1), &Ports::new(), &receipts)[0].is_complete(), "not in the store");
    let mut temporary = stage(1);
    temporary.values_mut().for_each(|expected| expected.durable = false);
    assert!(fold(&temporary, &Ports::new(), &receipts)[0].is_complete());

    let mut asked = stage(1);
    asked.values_mut().for_each(|expected| expected.parents = [1, 2].into());
    let sealed = fold(&asked, &Ports::new(), &[receipt(0, 0, &[(1, 1, true)])].into_iter().collect());
    assert_eq!((sealed[0].scopes, sealed[0].completed), (2, 1), "parent");

    let both = routed(receipt(0, 0, &[]), &[("a", &[1]), ("b", &[0])]);
    let one = routed(receipt(1, 0, &[]), &[("a", &[2])]);
    let sealed = fold(&stage(2), &ports(&["a", "b"]), &[both, one].into_iter().collect());
    assert!(!sealed[0].is_complete(), "port");
    assert_eq!(rows(&sealed[0]), [3, 0]);
}

#[test]
fn a_port_that_every_partition_omits_is_missed() {
    let partitions = [0, 1].map(|partition| routed(receipt(partition, 0, &[]), &[("a", &[10])]));
    let sealed = fold(&stage(2), &ports(&["a", "b"]), &partitions.into_iter().collect());
    assert_eq!((sealed[0].scopes, sealed[0].completed), (2, 0));
    assert_eq!(rows(&sealed[0]), [20, 0]);
}

#[test]
fn a_parent_is_not_finished_without_all_of_its_ports() {
    // The first attempt lost a port. The second finished the other parent with both.
    let mut asked = stage(1);
    asked.values_mut().for_each(|expected| expected.parents = [0, 1].into());
    let first = routed(receipt(0, 0, &[(0, 3, true), (1, 0, false)]), &[("a", &[3, 0])]);
    let second = routed(receipt(0, 1, &[(1, 5, true)]), &[("a", &[4]), ("b", &[1])]);
    let sealed = fold(&asked, &ports(&["a", "b"]), &[first, second].into_iter().collect());
    assert_eq!(port_ranges(&sealed[0], "a"), [(0, 0, 0, false), (1, 0, 4, true)]);
    assert_eq!(port_ranges(&sealed[0], "b"), [(0, 0, 0, false), (1, 0, 1, true)]);
}

#[test]
fn routes_of_overlapping_attempts_count_once() {
    let mut asked = stage(1);
    asked.values_mut().for_each(|expected| expected.parents = [0, 1, 2].into());
    // Both attempts finished parent 1, and the later one counts.
    let first = ordered(receipt(0, 0, &[(0, 3, true), (1, 2, true), (2, 0, false)]), &["aba", "ab", ""]);
    let second = ordered(receipt(0, 1, &[(1, 2, true), (2, 4, true)]), &["ba", "bbab"]);
    let sealed = fold(&asked, &ports(&["a", "b"]), &[first, second].into_iter().collect());
    assert!(sealed[0].is_complete());
    assert_eq!(order(&sealed[0]), ["aba", "ba", "bbab"].concat());
    assert_eq!(port_ranges(&sealed[0], "a"), [(0, 0, 2, true), (1, 2, 1, true), (2, 3, 1, true)]);
    assert_eq!(port_ranges(&sealed[0], "b"), [(0, 0, 1, true), (1, 1, 1, true), (2, 2, 3, true)]);
}

#[test]
fn rows_of_failed_parents_are_not_routed() {
    let mut asked = stage(1);
    asked.values_mut().for_each(|expected| expected.parents = [0, 1].into());
    // The failed parent left two rows behind, on both ports.
    let first = ordered(receipt(0, 0, &[(0, 3, true), (1, 2, false)]), &["aab", "ab"]);
    let second = ordered(receipt(0, 1, &[(1, 5, true)]), &["aabaa"]);
    let sealed = fold(&asked, &ports(&["a", "b"]), &[first, second].into_iter().collect()).remove(0);
    assert!(sealed.is_complete());
    assert_eq!((order(&sealed), rows(&sealed)), ("aabaabaa".into(), vec![6, 2]));
}

#[test]
fn a_union_keeps_its_order_over_partitions() {
    let folded = |first: &str| {
        let parts = [ordered(receipt(0, 0, &[]), &[first]), ordered(receipt(1, 0, &[]), &["ba"])];
        fold(&stage(2), &ports(&["a", "b"]), &parts.into_iter().collect()).remove(0)
    };
    let (alternating, grouped) = (folded("aba"), folded("aab"));
    assert_eq!((order(&alternating), order(&grouped)), ("ababa".into(), "aabba".into()));
    assert_eq!(rows(&alternating), rows(&grouped));
    assert_ne!(alternating, grouped);
}

#[test]
fn legs_of_a_tuple_have_ranges_of_their_own() {
    let part = routed(receipt(0, 0, &[(4, 0, true), (7, 0, true)]), &[("a", &[1, 1]), ("b", &[2, 0])]);
    check(&part.1).unwrap();
    let sealed = fold(&stage(1), &ports(&["a", "b"]), &[part].into_iter().collect());
    assert!(sealed[0].is_complete() && sealed[0].parent_offsets.is_empty());
    assert_eq!(port_ranges(&sealed[0], "a"), [(4, 0, 1, true), (7, 1, 1, true)]);
    assert_eq!(port_ranges(&sealed[0], "b"), [(4, 0, 2, true), (7, 2, 0, true)]);
    assert_eq!((sealed[0].scopes, order(&sealed[0])), (2, String::new()));
}

#[test]
fn contradicting_receipts_are_refused() {
    let good = ordered(receipt(0, 0, &[(0, 0, true), (1, 0, true)]), &["aba", "b"]).1;
    check(&good).unwrap();
    let broken = |change: fn(&mut PackReceipt)| {
        let mut receipt = good.clone();
        change(&mut receipt);
        check(&receipt).is_err()
    };
    assert!(broken(|r| r.rows = 5), "total");
    assert!(broken(|r| r.union_routes.get_mut("a").unwrap().rows = u64::MAX), "overflow");
    assert!(broken(|r| r.union_routes.get_mut("a").unwrap().routes.runs[1].start = 1), "overlap");
    assert!(broken(|r| r.union_routes.get_mut("a").unwrap().routes.runs[1].len = u64::MAX), "long run");
    assert!(broken(|r| r.union_routes.get_mut("b").unwrap().routes.runs.truncate(1)), "missing run");
    assert!(broken(|r| r.union_routes.get_mut("b").unwrap().routes.parent_offsets[0].parent_row = 9));
    assert!(broken(|r| r.union_routes.get_mut("a").unwrap().routes.parent_offsets[0].child_len = 1));
    assert!(broken(|r| r.parent_offsets = r.union_routes["a"].routes.parent_offsets.clone()), "both forms");

    let mut single = receipt(0, 0, &[(3, 1, true), (4, 1, true)]).1;
    check(&single).unwrap();
    single.parent_offsets[1].parent_row = 3;
    assert!(check(&single).is_err(), "repeated parent");
}

#[test]
fn every_unit_key_numbers_its_own_rows() {
    let mut two = stage(3);
    two.get_mut(&1).unwrap().unit_key = UnitKey("other".into());
    let parts = [(0, 3), (1, 4), (2, 5)].map(|(at, len)| receipt(at, 0, &[(u64::from(at), len, true)]));
    let sealed = fold(&two, &Ports::new(), &parts.into_iter().collect());
    assert_eq!(ranges(&sealed[0]), [(0, 0, 3, true), (2, 3, 5, true)]);
    assert_eq!(ranges(&sealed[1]), [(1, 0, 4, true)]);
}
