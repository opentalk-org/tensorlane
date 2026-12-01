use super::*;
use crate::leases::VERSION;
use fg_model::ids::FileId;

#[test]
fn a_count_reserves_each_process_and_spreads_over_nodes() {
    let w = |count: u32| {
        let json = serde_json::json!({"name": "w", "ops": [], "env": null, "cpu": 2.0, "gpu": 0.0,
            "memory": "1GB", "count": count, "hosts": []});
        serde_json::from_value::<WorkerDef>(json).unwrap()
    };
    let node = |cpu: f64| Offer { cpu, gpu: 0.0, memory: 8 << 30, labels: vec![], version: VERSION.into() };
    // `count` processes are reserved: two of cpu 2 need 4.
    assert!(fits(&node(4.0), &[w(2)], Procs::Count, VERSION));
    assert!(!fits(&node(3.0), &[w(2)], Procs::Count, VERSION), "count × cpu, not cpu once");
    assert!(fits(&node(2.0), &[w(8)], Procs::One, VERSION), "a rank lease is one process");
    // A count no node holds spreads over the fitting nodes, fewest leases first.
    let offers = [(node(2.0), 1), (node(4.0), 0), (node(1.0), 0)];
    assert_eq!(shares(&offers, &[w(3)], VERSION), [(1, 2), (0, 1)]);
    assert_eq!(shares(&offers, &[w(9)], VERSION), [(1, 2), (0, 1)], "capped at what the nodes hold");
    assert_eq!(shares(&[(node(1.0), 0)], &[w(2)], VERSION), [], "no node holds one: it waits");
    // Fragments go to the shares in proportion, at least one each; too few fragments: one part.
    let r = |n: u64| Region { fragments: Some((0..n).map(FileId).collect()), ..Default::default() };
    let len =
        |parts: Vec<Region>| parts.iter().map(|p| p.fragments.as_ref().unwrap().len()).collect::<Vec<_>>();
    assert_eq!(len(cut(&r(5), &[2, 1])), [3, 2]);
    assert_eq!(len(cut(&r(3), &[1, 1, 1])), [1, 1, 1]);
    assert_eq!(len(cut(&r(1), &[2, 1])), [1]);
    assert_eq!(cut(&Region::default(), &[2, 1]), [Region::default()], "unpartitioned: one part");
}
