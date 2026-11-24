use super::*;

#[test]
fn records_round_trip() {
    let r = Record {
        def: "d".into(),
        inputs: [("t".to_string(), 3)].into_iter().collect(),
        written: Some(4),
    };
    let back: Record = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
    assert_eq!(back.inputs["t"], 3);
}
