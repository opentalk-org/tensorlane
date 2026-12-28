//! Issued grants write only the plain grants, and no message restores a
//! capability its owner kept.
use crate::remote::*;

/// Every serialized field, set to a value it must keep on the wire.
fn wire() -> QueryGrants {
    let slices = r#"{"columns":{"0":[0,["a","b"]]},"order":[[[0,3,1],[1,0,2]]]}"#;
    let block = GrantBlock {
        ranges: Map::from([(0, (1, 5))]),
        fixed: true,
        start: 7,
        rows: 2,
        width: 1,
        namespace: tl_graph::LineageId("n".into()),
        positions: Some(vec![7, 9]),
        ids: Some(vec![[1; 16], [2; 16]]),
        omitted: true,
        columns: Map::from([(0, Vec::new())]),
        slices: tl_pack::deserialize_overlay(&mut serde_json::Deserializer::from_str(slices)).unwrap(),
    };
    let plain =
        GrantBlock { positions: None, ids: None, omitted: false, slices: Map::new(), ..block.clone() };
    let mut reads = QueryGrants::new(Map::from([("root".into(), vec![block, plain])]));
    reads.media = true;
    reads.windows = Map::from([("w".into(), "url".into())]);
    reads.range = Some((1, 3));
    reads.shuffle = Some(("root".into(), 0));
    reads.metadata = Map::from([("catalog/x".into(), (0, 9))]);
    reads.budget = Some(InspectionBudget::new(Some(2..4)));
    reads.pages = Map::from([("root".into(), 5..8)]);
    reads
}

/// The bytes one struct holding both halves wrote before the split.
const WIRE: &str = concat!(
    r#"{"media":true,"blocks":{"root":[{"start":7,"rows":2,"width":1,"namespace":"n","positions":[7,9],"#,
    r#""ids":[[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1],[2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2]],"omitted":true,"#,
    r#""columns":{"0":[]},"slices":{"columns":{"0":[0,["a","b"]]},"order":[[[0,3,1],[1,0,2]]]}},"#,
    r#"{"start":7,"rows":2,"width":1,"namespace":"n","positions":null,"ids":null,"columns":{"0":[]}}]},"#,
    r#""windows":{"w":"url"},"range":[1,3],"shuffle":["root",0],"metadata":{"catalog/x":[0,9]},"#,
    r#""budget":{"blocks":{"start":2,"end":4}},"pages":{"root":{"start":5,"end":8}}}"#,
);

#[test]
fn issued_grants_encode_only_the_plain_grants() {
    assert_eq!(serde_json::to_string(&wire()).unwrap(), WIRE);
    let issued = IssuedGrants {
        reads: wire(),
        approved: Set::from(["secret-approved".into()]),
        pulling: true,
        partition_root: Some("root".into()),
        keys: Map::from([("root".into(), 0)]),
        aligned: vec!["root".into()],
    };
    assert_eq!(serde_json::to_string(&issued).unwrap(), WIRE);
    let received: QueryGrants = serde_json::from_str(WIRE).unwrap();
    assert_eq!(serde_json::to_string(&received).unwrap(), WIRE);
}

#[test]
fn a_message_cannot_carry_owner_capabilities() {
    let forged = WIRE.replacen(
        '{',
        r#"{"approved":["secret"],"pulling":true,"partition_root":"root","keys":{"root":0},"#,
        1,
    );
    let forged = forged.replacen('{', r#"{"aligned":["root"],"observed":[[1]],"pack":1,"pager":1,"#, 1);
    let mut issued: IssuedGrants = serde_json::from_str(&forged).unwrap();
    assert!(issued.approved.is_empty() && !issued.pulling);
    assert!(issued.partition_root.is_none() && issued.keys.is_empty() && issued.aligned.is_empty());
    assert!(!issued.enable_media(), "media needs a column this owner approved");
    issued.reads.pages.clear();
    assert!(issued.partitions(8).is_none());
    // The plain grant has no field for them, so its own encoding drops them.
    let received: QueryGrants = serde_json::from_str(&forged).unwrap();
    assert_eq!(serde_json::to_string(&received).unwrap(), WIRE);
}
